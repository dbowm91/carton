//! Node WebSocket register + operator node list.

use std::sync::Arc;
use std::time::Duration;

use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_core::InstanceId;
use carton_node_protocol::{
    encode_message, parse_message, InstanceStatusReport, NodeMessage, RegisterNode,
};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_store::InstanceRecord;
use carton_store::{InMemoryStore, SharedStore};
use carton_wire::{InstanceResponse, InstanceStatus};
use futures_util::{SinkExt, StreamExt};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::connect_async;

fn test_state() -> (TempDir, ControllerState) {
    let dir = TempDir::new().expect("tempdir");
    let object_store = Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    let state = ControllerState::new(
        Arc::new(InMemoryStore::default()) as SharedStore,
        object_store as SharedObjectStorage,
        Arc::new(ProviderRegistry::new()),
        "operator-key".into(),
        "binder-key".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    (dir, state)
}

async fn serve(app: axum::Router) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (addr, server)
}

async fn enroll(client: &reqwest::Client, base: &str, host_id: &str) -> String {
    let resp = client
        .post(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .json(&serde_json::json!({ "host_id": host_id }))
        .send()
        .await
        .expect("enroll");
    assert!(resp.status().is_success(), "enroll {}", resp.status());
    let body: carton_wire::EnrollNodeResponse = resp.json().await.expect("json");
    assert_eq!(body.host_id, host_id);
    body.token
}

#[tokio::test]
async fn node_registers_over_websocket_and_appears_in_list() {
    let (_dir, state) = test_state();
    let app = build_router(state);
    let (addr, server) = serve(app).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let token = enroll(&client, &base, "origin-test").await;

    let ws_url = format!("ws://{addr}/v1/node/connect");
    let (ws, _) = connect_async(&ws_url).await.expect("connect ws");
    let (mut write, mut read) = ws.split();

    let register = NodeMessage::Register(RegisterNode {
        host_id: "origin-test".into(),
        token,
        kvm: false,
        vcpu_free: 4,
        mem_mb_free: 8192,
        instances_running: 0,
    });
    write
        .send(tokio_tungstenite::tungstenite::Message::Text(
            encode_message(&register).unwrap().into(),
        ))
        .await
        .expect("send register");

    let ack_text = tokio::time::timeout(Duration::from_secs(5), read.next())
        .await
        .expect("timeout")
        .expect("stream")
        .expect("ack ok");
    let ack = match ack_text {
        tokio_tungstenite::tungstenite::Message::Text(t) => parse_message(&t).expect("parse ack"),
        _ => panic!("expected text ack"),
    };
    assert!(matches!(
        ack,
        NodeMessage::RegisterAck {
            ok: true,
            error: None
        }
    ));

    let resp = client
        .get(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .send()
        .await
        .expect("http list");
    assert!(resp.status().is_success());
    let nodes: Vec<carton_wire::NodeStatusResponse> = resp.json().await.expect("json");
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].host_id, "origin-test");
    assert!(nodes[0].connected);

    server.abort();
}

#[tokio::test]
async fn websocket_applies_instance_status_report() {
    let (_dir, state) = test_state();
    let store = state.store.clone();
    let app = build_router(state);
    let (addr, server) = serve(app).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let token = enroll(&client, &base, "worker-a").await;
    let id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: id.clone(),
            tenant: "t1".into(),
            node_id: Some("worker-a".into()),
            status: InstanceStatus::Starting,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: None,
        }))
        .await
        .unwrap();
    let report = NodeMessage::InstanceStatusReport(InstanceStatusReport {
        report_id: "r1".into(),
        instance_id: id.as_str().to_string(),
        status: "ready".into(),
        endpoints: vec![],
        provider_job_id: Some("job".into()),
        message: None,
        failure: None,
        report_kind: None,
    });
    let ws_url = format!("ws://{addr}/v1/node/connect");
    let (ws, _) = connect_async(&ws_url).await.unwrap();
    let (mut write, mut read) = ws.split();
    let register = NodeMessage::Register(RegisterNode {
        host_id: "worker-a".into(),
        token,
        kvm: false,
        vcpu_free: 4,
        mem_mb_free: 8192,
        instances_running: 0,
    });
    write
        .send(tokio_tungstenite::tungstenite::Message::Text(
            encode_message(&register).unwrap().into(),
        ))
        .await
        .unwrap();
    let ack_text = tokio::time::timeout(Duration::from_secs(5), read.next())
        .await
        .expect("timeout")
        .expect("stream")
        .expect("ok");
    let ack = match ack_text {
        tokio_tungstenite::tungstenite::Message::Text(t) => parse_message(&t).unwrap(),
        _ => panic!("expected ack"),
    };
    assert!(matches!(
        ack,
        NodeMessage::RegisterAck {
            ok: true,
            error: None
        }
    ));
    write
        .send(tokio_tungstenite::tungstenite::Message::Text(
            encode_message(&report).unwrap().into(),
        ))
        .await
        .unwrap();
    for _ in 0..100 {
        if store.get_instance(&id).await.unwrap().status == InstanceStatus::Ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        store.get_instance(&id).await.unwrap().status,
        InstanceStatus::Ready
    );
    let reply = tokio::time::timeout(Duration::from_secs(5), read.next())
        .await
        .expect("reply timeout")
        .expect("stream")
        .expect("ok");
    match reply {
        tokio_tungstenite::tungstenite::Message::Text(t) => assert!(matches!(
            parse_message(&t).unwrap(),
            NodeMessage::InstanceStatusReportAck { .. }
        )),
        _ => panic!("expected report ack"),
    }
    server.abort();
}

async fn register_ws(addr: &std::net::SocketAddr, host_id: &str, token: &str) -> bool {
    let ws_url = format!("ws://{addr}/v1/node/connect");
    let (ws, _) = connect_async(&ws_url).await.expect("connect ws");
    let (mut write, mut read) = ws.split();
    let register = NodeMessage::Register(RegisterNode {
        host_id: host_id.into(),
        token: token.into(),
        kvm: false,
        vcpu_free: 4,
        mem_mb_free: 8192,
        instances_running: 0,
    });
    write
        .send(tokio_tungstenite::tungstenite::Message::Text(
            encode_message(&register).unwrap().into(),
        ))
        .await
        .expect("send");
    let ack_text = match tokio::time::timeout(Duration::from_secs(5), read.next()).await {
        Ok(Some(Ok(msg))) => msg,
        _ => return false,
    };
    match ack_text {
        tokio_tungstenite::tungstenite::Message::Text(t) => matches!(
            parse_message(&t).expect("parse"),
            NodeMessage::RegisterAck {
                ok: true,
                error: None
            }
        ),
        _ => false,
    }
}

#[tokio::test]
async fn unknown_host_and_bad_token_rejected() {
    let (_dir, state) = test_state();
    let app = build_router(state);
    let (addr, server) = serve(app).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let token = enroll(&client, &base, "known").await;

    assert!(!register_ws(&addr, "not-enrolled", &token).await);
    assert!(!register_ws(&addr, "known", "wrong-token").await);

    server.abort();
}

#[tokio::test]
async fn reconnect_replaces_stale_session() {
    let (_dir, state) = test_state();
    let app = build_router(state);
    let (addr, server) = serve(app).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let token = enroll(&client, &base, "worker-a").await;
    let ws_url = format!("ws://{addr}/v1/node/connect");

    let (ws1, _) = connect_async(&ws_url).await.unwrap();
    drop(ws1);
    tokio::time::sleep(Duration::from_millis(30)).await;

    let (ws2, _) = connect_async(&ws_url).await.unwrap();
    let (mut write, mut read) = ws2.split();
    let register = NodeMessage::Register(RegisterNode {
        host_id: "worker-a".into(),
        token: token.clone(),
        kvm: false,
        vcpu_free: 4,
        mem_mb_free: 8192,
        instances_running: 0,
    });
    write
        .send(tokio_tungstenite::tungstenite::Message::Text(
            encode_message(&register).unwrap().into(),
        ))
        .await
        .unwrap();
    let ack = read.next().await.unwrap().unwrap();
    let text = match ack {
        tokio_tungstenite::tungstenite::Message::Text(t) => t,
        _ => panic!(),
    };
    assert!(matches!(
        parse_message(&text).unwrap(),
        NodeMessage::RegisterAck {
            ok: true,
            error: None
        }
    ));

    let resp = client
        .get(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .send()
        .await
        .unwrap();
    let nodes: Vec<carton_wire::NodeStatusResponse> = resp.json().await.unwrap();
    assert!(nodes[0].connected);

    drop((write, read));
    server.abort();
}

#[tokio::test]
async fn blob_download_accepts_node_token() {
    use axum::http::StatusCode;

    let (_dir, state) = test_state();
    let app = build_router(state);
    let (addr, server) = serve(app).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let token = enroll(&client, &base, "blob-node").await;

    let resp = client
        .get(format!("{base}/v1/artifacts/not-a-valid-id/blob"))
        .header("authorization", format!("Bearer {token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp = client
        .get(format!("{base}/v1/artifacts/not-a-valid-id/blob"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    server.abort();
}

//! Controller dispatches StartInstance to a connected node; status reports finalize create.

use std::sync::Arc;
use std::time::Duration;

use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_node_protocol::{encode_message, parse_message, NodeMessage, RegisterNode};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, SharedStore};
use futures_util::{SinkExt, StreamExt};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::connect_async;

fn test_state(store: SharedStore) -> (TempDir, ControllerState) {
    let dir = TempDir::new().expect("tempdir");
    let object_store = Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let state = ControllerState::new(
        store,
        object_store as SharedObjectStorage,
        Arc::new(registry),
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

#[tokio::test]
async fn create_dispatches_start_and_report_marks_ready() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let (_dir, state) = test_state(store.clone());

    let client = reqwest::Client::new();
    let app = build_router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    let base = format!("http://{addr}");

    let enroll = client
        .post(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .json(&serde_json::json!({ "host_id": "worker-a" }))
        .send()
        .await
        .expect("enroll");
    let token: carton_wire::EnrollNodeResponse = enroll.json().await.expect("json");

    let ws_url = format!("ws://{addr}/v1/node/connect");
    let (ws, _) = connect_async(&ws_url).await.expect("ws");
    let (mut write, mut read) = ws.split();

    let register = NodeMessage::Register(RegisterNode {
        host_id: "worker-a".into(),
        token: token.token,
        kvm: false,
        vcpu_free: 8,
        mem_mb_free: 8192,
        instances_running: 0,
    });
    write
        .send(tokio_tungstenite::tungstenite::Message::Text(
            encode_message(&register).unwrap().into(),
        ))
        .await
        .expect("register");

    let _ack = tokio::time::timeout(Duration::from_secs(5), read.next())
        .await
        .expect("ack")
        .expect("ack stream")
        .expect("ack ok");

    tokio::spawn(async move {
        while let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t))) = read.next().await {
            if let Ok(NodeMessage::StartInstance(cmd)) = parse_message(&t) {
                let report =
                    NodeMessage::InstanceStatusReport(carton_node_protocol::InstanceStatusReport {
                        instance_id: cmd.instance_id.clone(),
                        status: "ready".into(),
                        endpoints: vec![],
                        provider_job_id: Some("job-test".into()),
                        message: None,
                    });
                write
                    .send(tokio_tungstenite::tungstenite::Message::Text(
                        encode_message(&report).unwrap().into(),
                    ))
                    .await
                    .expect("report");
            }
        }
    });

    let create = client
        .post(format!("{base}/v1/instances"))
        .header("authorization", "Bearer operator-key")
        .json(&serde_json::json!({
            "name": "vm",
            "tenant": "t1",
            "artifact_id": "art",
            "provider": { "type": "process-local" },
            "resources": { "vcpu": 1, "memory_mb": 512 }
        }))
        .send()
        .await
        .expect("create");
    assert!(create.status().is_success());
    let body: serde_json::Value = create.json().await.expect("json");
    assert_eq!(body["status"], "starting");

    let instance_id = body["id"].as_str().unwrap();
    let mut ready = false;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let get = client
            .get(format!("{base}/v1/instances/{instance_id}"))
            .header("authorization", "Bearer operator-key")
            .send()
            .await
            .expect("get");
        let got: serde_json::Value = get.json().await.expect("json");
        if got["status"] == "ready" {
            ready = true;
            break;
        }
    }
    assert!(
        ready,
        "expected instance to become ready after status report"
    );

    server.abort();
}

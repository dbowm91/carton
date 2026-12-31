//! Node WebSocket register + operator node list.

use std::sync::Arc;
use std::time::Duration;

use carton_config::RuntimeSection;
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_node_protocol::{encode_message, parse_message, NodeMessage, RegisterNode};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_store::{InMemoryStore, SharedStore};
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
        RuntimeSection::default(),
    );
    (dir, state)
}

#[tokio::test]
async fn node_registers_over_websocket_and_appears_in_list() {
    let (_dir, state) = test_state();
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });

    let ws_url = format!("ws://{addr}/v1/node/connect");
    let (ws, _) = connect_async(&ws_url).await.expect("connect ws");
    let (mut write, mut read) = ws.split();

    let register = NodeMessage::Register(RegisterNode {
        host_id: "origin-test".into(),
        token: "node-secret".into(),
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

    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/v1/nodes"))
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

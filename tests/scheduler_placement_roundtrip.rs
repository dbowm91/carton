//! Scheduler placement + tenant admission via HTTP create.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::node::lifecycle::on_command_ack;
use carton_controller_api::{build_router, ControllerState, HubOutbound, SharedObjectStorage};
use carton_node_protocol::{parse_message, CommandAck, NodeMessage};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, InstanceRecord, InstanceWriteGuard, NodeRecord, SharedStore};
use carton_wire::InstanceStatus;
use chrono::Utc;
use http_body_util::BodyExt;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tower::ServiceExt;

async fn ack_dispatched_node_command(
    state: &ControllerState,
    host: &str,
    rx: &mut mpsc::Receiver<HubOutbound>,
) {
    while let Some(HubOutbound::Text(t)) = rx.recv().await {
        if let Ok(NodeMessage::StopInstance { command_id, .. })
        | Ok(NodeMessage::DeleteInstance { command_id, .. }) = parse_message(&t)
        {
            on_command_ack(
                state,
                host,
                &CommandAck {
                    command_id,
                    ok: true,
                    error: None,
                },
            )
            .await
            .expect("ack apply");
            return;
        }
    }
    panic!("no stop/delete command on node hub");
}

fn test_state(store: SharedStore, max_per_tenant: u32) -> (TempDir, ControllerState) {
    let dir = TempDir::new().expect("tempdir");
    let object_store = Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let state = ControllerState::new(
        store,
        object_store as SharedObjectStorage,
        Arc::new(registry),
        "test-key".into(),
        "binder-key".into(),
        true,
        true,
        max_per_tenant,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    (dir, state)
}

#[tokio::test]
async fn create_places_on_connected_schedulable_node() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    store
        .upsert_node(NodeRecord {
            host_id: "worker-1".into(),
            kvm: true,
            vcpu_free: 8,
            mem_mb_free: 16_384,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");
    let (_dir, state) = test_state(store.clone(), 20);
    let (tx, _rx) = tokio::sync::mpsc::channel::<HubOutbound>(4);
    state.nodes.register("worker-1".into(), tx).await;

    let app = build_router(state);
    let body = serde_json::json!({
        "name": "demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "resources": { "vcpu": 2, "memory_mb": 512 }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(json["node_id"], "worker-1");
    assert_eq!(json["status"], "starting");
}

#[tokio::test]
async fn tenant_limit_returns_forbidden() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let (_dir, state) = test_state(store, 1);
    let app = build_router(state.clone());

    for name in ["first", "second"] {
        let payload = serde_json::json!({
            "name": name,
            "tenant": "limited",
            "artifact_id": "art_x",
            "provider": { "type": "process-local" }
        });
        let req = Request::builder()
            .method("POST")
            .uri("/v1/instances")
            .header("authorization", "Bearer test-key")
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        if name == "first" {
            assert_eq!(resp.status(), StatusCode::OK);
        } else {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        }
    }
}

#[tokio::test]
async fn concurrent_create_reserves_capacity_once() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    store
        .upsert_node(NodeRecord {
            host_id: "solo".into(),
            kvm: true,
            vcpu_free: 4,
            mem_mb_free: 2048,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");
    let (_dir, state) = test_state(store.clone(), 10);
    let (tx, _rx) = tokio::sync::mpsc::channel::<HubOutbound>(4);
    state.nodes.register("solo".into(), tx).await;

    let app = build_router(state);
    let payload = serde_json::json!({
        "name": "race",
        "tenant": "t",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "resources": { "vcpu": 4, "memory_mb": 2048 }
    });
    let body_json = payload.to_string();
    let (a, b) = tokio::join!(
        post_instance(app.clone(), body_json.clone()),
        post_instance(app, body_json)
    );
    let ok_count = usize::from(a == StatusCode::OK) + usize::from(b == StatusCode::OK);
    let reject_count = usize::from(a == StatusCode::SERVICE_UNAVAILABLE)
        + usize::from(b == StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(ok_count, 1);
    assert_eq!(reject_count, 1);

    let node = store.get_node("solo").await.expect("node");
    assert_eq!(node.vcpu_reserved, 4);
    assert_eq!(node.mem_mb_reserved, 2048);
}

#[tokio::test]
async fn create_delete_releases_node_capacity() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    store
        .upsert_node(NodeRecord {
            host_id: "worker-1".into(),
            kvm: true,
            vcpu_free: 8,
            mem_mb_free: 8192,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");
    let (_dir, state) = test_state(store.clone(), 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<HubOutbound>(4);
    state.nodes.register("worker-1".into(), tx).await;

    let app = build_router(state.clone());
    let body = serde_json::json!({
        "name": "demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "resources": { "vcpu": 2, "memory_mb": 1024 }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = json["id"].as_str().unwrap();
    assert_eq!(json["status"], "starting");

    let node = store.get_node("worker-1").await.unwrap();
    assert_eq!(node.vcpu_reserved, 2);

    let inst_id = carton_core::InstanceId::parse(id).unwrap();
    let mut ready = store.get_instance(&inst_id).await.unwrap().response;
    ready.status = InstanceStatus::Ready;
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(ready),
            None,
        )
        .await
        .unwrap();

    let del = Request::builder()
        .method("DELETE")
        .uri(format!("/v1/instances/{id}"))
        .header("authorization", "Bearer test-key")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(del).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    ack_dispatched_node_command(&state, "worker-1", &mut rx).await;

    let node = store.get_node("worker-1").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);
}

#[tokio::test]
async fn create_stop_releases_node_capacity() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    store
        .upsert_node(NodeRecord {
            host_id: "worker-1".into(),
            kvm: true,
            vcpu_free: 8,
            mem_mb_free: 8192,
            vcpu_reserved: 0,
            mem_mb_reserved: 0,
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");
    let (_dir, state) = test_state(store.clone(), 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<HubOutbound>(4);
    state.nodes.register("worker-1".into(), tx).await;

    let app = build_router(state.clone());
    let body = serde_json::json!({
        "name": "demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "resources": { "vcpu": 2, "memory_mb": 1024 }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = json["id"].as_str().unwrap();

    let inst_id = carton_core::InstanceId::parse(id).unwrap();
    let mut ready = store.get_instance(&inst_id).await.unwrap().response;
    ready.status = InstanceStatus::Ready;
    store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(ready),
            None,
        )
        .await
        .unwrap();

    let stop = Request::builder()
        .method("POST")
        .uri(format!("/v1/instances/{id}/stop"))
        .header("authorization", "Bearer test-key")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(stop).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    ack_dispatched_node_command(&state, "worker-1", &mut rx).await;

    let node = store.get_node("worker-1").await.unwrap();
    assert_eq!(node.vcpu_reserved, 0);
    assert_eq!(node.mem_mb_reserved, 0);
}

#[tokio::test]
async fn concurrent_tenant_limit_allows_at_most_one() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let (_dir, state) = test_state(store, 1);
    let app = build_router(state);

    let payload = serde_json::json!({
        "name": "race",
        "tenant": "limited",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" }
    });
    let body = payload.to_string();
    let statuses = tokio::join!(
        post_instance(app.clone(), body.clone()),
        post_instance(app.clone(), body.clone()),
        post_instance(app.clone(), body.clone()),
        post_instance(app, body),
    );
    let ok = [statuses.0, statuses.1, statuses.2, statuses.3]
        .iter()
        .filter(|s| **s == StatusCode::OK)
        .count();
    let forbidden = [statuses.0, statuses.1, statuses.2, statuses.3]
        .iter()
        .filter(|s| **s == StatusCode::FORBIDDEN)
        .count();
    assert_eq!(ok, 1);
    assert_eq!(forbidden, 3);
}

async fn post_instance(app: axum::Router, body: String) -> StatusCode {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    app.oneshot(req).await.unwrap().status()
}

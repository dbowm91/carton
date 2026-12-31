//! Scheduler placement + tenant admission via HTTP create.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, NodeRecord, SharedStore};
use chrono::Utc;
use http_body_util::BodyExt;
use tempfile::TempDir;
use tower::ServiceExt;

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
            instances_running: 0,
            schedulable: true,
            last_seen: Utc::now(),
            token_hash: None,
        })
        .await
        .expect("upsert node");
    let (_dir, state) = test_state(store.clone(), 20);
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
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

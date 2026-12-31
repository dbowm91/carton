use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_config::RuntimeSection;
use carton_controller_api::{build_router, ControllerState};
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, SharedStore};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use tower::ServiceExt;

fn test_state() -> ControllerState {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    ControllerState::new(
        Arc::new(InMemoryStore::default()) as SharedStore,
        Arc::new(registry),
        "test-key".into(),
        "binder-key".into(),
        true,
        true,
        RuntimeSection::default(),
    )
}

#[tokio::test]
async fn create_instance_with_process_local_provider() {
    let app = build_router(test_state());
    let body = serde_json::json!({
        "name": "demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "demo-site" }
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
    assert_eq!(json["status"], "ready");
    assert_eq!(json["live"], false);
    assert!(!json["endpoints"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn auth_required() {
    let app = build_router(test_state());
    let req = Request::builder()
        .method("GET")
        .uri("/v1/artifacts/art_missing")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn sse_emits_instance_ready_on_process_local_create() {
    let app = build_router(test_state());
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<String>();

    let app_events = app.clone();
    let events_task = tokio::spawn(async move {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/events")
            .header("authorization", "Bearer test-key")
            .body(Body::empty())
            .unwrap();
        let resp = app_events.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let mut stream = resp.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("event: instance.ready") {
                let _ = ready_tx.send(text.to_string());
                return;
            }
        }
        panic!("SSE stream ended without instance.ready");
    });

    tokio::time::sleep(Duration::from_millis(20)).await;

    let body = serde_json::json!({
        "name": "sse-demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "sse-site", "env": "test" }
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

    let sse_chunk = tokio::time::timeout(Duration::from_secs(2), ready_rx)
        .await
        .expect("timed out waiting for instance.ready")
        .expect("SSE task dropped sender");

    assert!(sse_chunk.contains("synvoid.site_id"));
    assert!(sse_chunk.contains("endpoints"));
    events_task.abort();
}

#[tokio::test]
async fn tenant_cannot_patch_live() {
    let app = build_router(test_state());
    let create_body = serde_json::json!({
        "name": "live-gate",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(create_body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = json["id"].as_str().unwrap();

    let patch = serde_json::json!({ "live": true });
    let req = Request::builder()
        .method("PATCH")
        .uri(format!("/v1/instances/{id}"))
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(patch.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let patch = serde_json::json!({ "live": true });
    let req = Request::builder()
        .method("PATCH")
        .uri(format!("/v1/instances/{id}"))
        .header("authorization", "Bearer binder-key")
        .header("content-type", "application/json")
        .body(Body::from(patch.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(json["live"], true);
}

#[tokio::test]
async fn config_example_parses() {
    let bytes = std::fs::read("config/controller.example.toml").unwrap();
    carton_config::load_controller_toml(&bytes).expect("example config valid");
    tokio::time::sleep(Duration::from_millis(1)).await;
}

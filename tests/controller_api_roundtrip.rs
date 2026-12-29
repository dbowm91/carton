use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_controller_api::{build_router, ControllerState};
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::InMemoryStore;
use http_body_util::BodyExt;
use tower::ServiceExt;

fn test_state() -> ControllerState {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    ControllerState::new(
        Arc::new(InMemoryStore::default()),
        Arc::new(registry),
        "test-key".into(),
        true,
        true,
    )
}

#[tokio::test]
async fn create_instance_with_process_local_provider() {
    let app = build_router(test_state());
    let body = serde_json::json!({
        "name": "demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" }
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
async fn config_example_parses() {
    let bytes = std::fs::read("config/controller.example.toml").unwrap();
    carton_config::load_controller_toml(&bytes).expect("example config valid");
    tokio::time::sleep(Duration::from_millis(1)).await;
}

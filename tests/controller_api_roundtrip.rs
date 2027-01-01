use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, SharedStore};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use tempfile::TempDir;
use tower::ServiceExt;

fn test_object_store() -> (TempDir, SharedObjectStorage) {
    let dir = TempDir::new().expect("tempdir");
    let store = Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    (dir, store)
}

fn test_state() -> (TempDir, ControllerState) {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let (dir, object_store) = test_object_store();
    let state = ControllerState::new(
        Arc::new(InMemoryStore::default()) as SharedStore,
        object_store,
        Arc::new(registry),
        "test-key".into(),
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
async fn create_instance_with_process_local_provider() {
    let (_dir, state) = test_state();
    let app = build_router(state);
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
    let (_dir, state) = test_state();
    let app = build_router(state);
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
    let (_dir, state) = test_state();
    let app = build_router(state);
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
    let (_dir, state) = test_state();
    let app = build_router(state);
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

fn state_without_process_local() -> (TempDir, ControllerState) {
    let (dir, object_store) = test_object_store();
    let state = ControllerState::new(
        Arc::new(InMemoryStore::default()) as SharedStore,
        object_store,
        Arc::new(ProviderRegistry::new()),
        "test-key".into(),
        "binder-key".into(),
        false,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    (dir, state)
}

#[tokio::test]
async fn stop_then_delete_emits_instance_deleted_sse() {
    let (_dir, state) = test_state();
    let app = build_router(state);
    let (deleted_tx, deleted_rx) = tokio::sync::oneshot::channel::<String>();

    let app_events = app.clone();
    let events_task = tokio::spawn(async move {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/events")
            .header("authorization", "Bearer test-key")
            .body(Body::empty())
            .unwrap();
        let resp = app_events.oneshot(req).await.unwrap();
        let mut stream = resp.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("event: instance.deleted") {
                let _ = deleted_tx.send(text.to_string());
                return;
            }
        }
        panic!("SSE ended without instance.deleted");
    });

    tokio::time::sleep(Duration::from_millis(20)).await;

    let create_body = serde_json::json!({
        "name": "del-demo",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "del-site" }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-key")
        .header("content-type", "application/json")
        .body(Body::from(create_body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = json["id"].as_str().unwrap();

    let req = Request::builder()
        .method("POST")
        .uri(format!("/v1/instances/{id}/stop"))
        .header("authorization", "Bearer test-key")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/v1/instances/{id}"))
        .header("authorization", "Bearer test-key")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let chunk = tokio::time::timeout(Duration::from_secs(2), deleted_rx)
        .await
        .expect("timeout waiting for instance.deleted")
        .expect("sse task dropped sender");
    assert!(chunk.contains("del-site"));
    events_task.abort();
}

#[tokio::test]
async fn sse_reconnect_honors_last_event_id_without_gap() {
    let (_dir, state) = test_state();
    let app = build_router(state);
    let (first_id_tx, first_id_rx) = tokio::sync::oneshot::channel::<String>();

    let app_capture = app.clone();
    let capture_task = tokio::spawn(async move {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/events")
            .header("authorization", "Bearer test-key")
            .body(Body::empty())
            .unwrap();
        let resp = app_capture.oneshot(req).await.unwrap();
        let mut stream = resp.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            let text = String::from_utf8_lossy(&chunk);
            for line in text.lines() {
                if let Some(id) = line.strip_prefix("id: ") {
                    let _ = first_id_tx.send(id.trim().to_string());
                    return;
                }
            }
        }
        panic!("SSE stream ended without an event id");
    });

    tokio::time::sleep(Duration::from_millis(20)).await;

    let body = serde_json::json!({
        "name": "ev1",
        "tenant": "agent-1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "sse-a" }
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

    let first_id = tokio::time::timeout(Duration::from_secs(2), first_id_rx)
        .await
        .expect("timed out waiting for first SSE id")
        .expect("capture task dropped sender");
    capture_task.abort();

    let body = serde_json::json!({
        "name": "ev2",
        "tenant": "agent-1",
        "artifact_id": "art_y",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "sse-b" }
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

    let (reconnect_tx, reconnect_rx) = tokio::sync::oneshot::channel::<String>();
    let app_reconnect = app.clone();
    let reconnect_task = tokio::spawn(async move {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/events")
            .header("authorization", "Bearer test-key")
            .header("last-event-id", first_id)
            .body(Body::empty())
            .unwrap();
        let resp = app_reconnect.oneshot(req).await.unwrap();
        let mut stream = resp.into_body().into_data_stream();
        let mut seen = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            seen.push_str(&String::from_utf8_lossy(&chunk));
            if seen.contains("sse-b") {
                let _ = reconnect_tx.send(seen);
                return;
            }
        }
        panic!("SSE reconnect ended before second instance event");
    });

    let text = tokio::time::timeout(Duration::from_secs(2), reconnect_rx)
        .await
        .expect("timed out waiting for reconnect SSE")
        .expect("reconnect task dropped sender");
    reconnect_task.abort();
    assert!(text.contains("instance.ready"));
    assert!(text.contains("sse-b"));
    assert!(!text.contains("sse-a"));
}

#[tokio::test]
async fn create_fails_closed_when_process_local_disallowed() {
    let (_dir, state) = state_without_process_local();
    let app = build_router(state);
    let body = serde_json::json!({
        "name": "fail-demo",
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
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn unowned_workload_admission_is_refused_and_legacy_records_remain_accessible() {
    use carton_core::{RunId, SessionId};
    use carton_store::{RunRecord, SessionRecord};
    use carton_wire::{RunResponse, RunStatus, SessionResponse, SessionStatus};

    let (_dir, state) = test_state();
    let store = state.store.clone();
    let run = RunId::new_random();
    let session = SessionId::new_random();
    store
        .insert_run(RunRecord(RunResponse {
            id: run.clone(),
            status: RunStatus::Pending,
            endpoints: vec![],
            exit_code: None,
        }))
        .await
        .unwrap();
    store
        .insert_session(SessionRecord(SessionResponse {
            id: session.clone(),
            status: SessionStatus::Pending,
            live: false,
            endpoints: vec![],
            labels: Default::default(),
        }))
        .await
        .unwrap();
    let app = build_router(state);
    for (path, body) in [
        (
            "/v1/runs",
            serde_json::json!({"artifact_id":"art_fixture", "handler":"http", "timeout_seconds":1, "provider":{"type":"process-local"}}),
        ),
        (
            "/v1/sessions",
            serde_json::json!({"tenant":"fixture", "repo_url":"https://example.invalid/unused", "idle_timeout_seconds":1, "max_duration_seconds":2, "provider":{"type":"process-local"}}),
        ),
    ] {
        for (token, provider, expected) in [
            ("wrong-key", "process-local", StatusCode::UNAUTHORIZED),
            ("binder-key", "process-local", StatusCode::UNAUTHORIZED),
            ("test-key", "unknown-provider", StatusCode::FORBIDDEN),
            ("test-key", "process-local", StatusCode::NOT_IMPLEMENTED),
            ("test-key", "local-firecracker", StatusCode::NOT_IMPLEMENTED),
        ] {
            let mut body = body.clone();
            body["provider"]["type"] = provider.into();
            let req = Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), expected);
            assert!(resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty());
        }
    }
    assert!(store.list_instances().await.unwrap().is_empty());
    assert!(store.list_events_after(None, 10).await.unwrap().is_empty());
    for path in [format!("/v1/runs/{run}"), format!("/v1/sessions/{session}")] {
        let req = Request::builder()
            .uri(path)
            .header("authorization", "Bearer test-key")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["status"], "pending");
        assert_eq!(body["endpoints"], serde_json::json!([]));
    }
    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/v1/sessions/{session}"))
        .header("authorization", "Bearer test-key")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.oneshot(req).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert!(store.get_session(&session).await.is_err());
    assert!(store.get_run(&run).await.is_ok());
}

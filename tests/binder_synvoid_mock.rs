use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_binder::{
    run_sse_once, BinderLoopState, BinderRuntime, CartonControllerClient, SseSessionParams,
};
use carton_config::{BinderConfig, NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_core::InstanceId;
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{EventRetention, InMemoryStore, SharedStore};
use carton_synvoid::http_client_with_request_timeout;
use carton_wire::InstanceStatus;
use http_body_util::BodyExt;
use serde_json::json;
use tempfile::TempDir;
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn test_object_store() -> (TempDir, SharedObjectStorage) {
    let dir = TempDir::new().expect("tempdir");
    let store = Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    (dir, store)
}

fn test_state(store: SharedStore) -> (TempDir, ControllerState) {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let (dir, object_store) = test_object_store();
    let state = ControllerState::new(
        store,
        object_store,
        Arc::new(registry),
        "test-api-key".into(),
        "test-binder-key".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    (dir, state)
}

async fn start_controller(store: SharedStore) -> (String, tokio::task::JoinHandle<()>) {
    let (_dir, state) = test_state(store);
    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (base, server)
}

fn binder_cfg(synvoid_uri: &str, controller_base: &str) -> BinderConfig {
    let mut cfg = BinderConfig::default();
    cfg.synvoid.admin_url = synvoid_uri.to_string();
    cfg.carton.events_url = format!("{controller_base}/v1/events");
    cfg.carton.controller_api_url = Some(controller_base.to_string());
    cfg.behavior.check_upstream_before_live = false;
    cfg
}

async fn wait_live(store: &SharedStore, id: &str) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let instance_id = InstanceId::parse(id).expect("instance id");
        if let Ok(rec) = store.get_instance(&instance_id).await {
            if rec.0.live {
                return true;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

async fn create_instance_on(store: SharedStore, site_id: &str) -> String {
    let (_dir, state) = test_state(store.clone());
    let app = build_router(state);
    let body = json!({
        "name": "x",
        "tenant": "t1",
        "artifact_id": "a",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": site_id },
        "resources": { "vcpu": 1, "memory_mb": 512 },
        "network": { "expose_port": 18080 }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-api-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let created: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    created["id"].as_str().unwrap().to_string()
}

async fn run_sse_bind(
    cfg: BinderConfig,
    runtime: Arc<BinderRuntime>,
    carton: CartonControllerClient,
    timeout: Duration,
    last_event_id: u64,
) {
    let sse_state = Arc::new(tokio::sync::Mutex::new(BinderLoopState::new()));
    sse_state.lock().await.last_event_id = last_event_id;
    let _ = tokio::time::timeout(
        timeout,
        run_sse_once(
            runtime,
            carton,
            sse_state,
            SseSessionParams {
                events_url: cfg.carton.events_url,
                api_key: "test-api-key".into(),
                last_event_id,
            },
        ),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
}

async fn run_binder_sse(
    cfg: BinderConfig,
    api_key: &str,
    state: Arc<tokio::sync::Mutex<BinderLoopState>>,
) {
    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton = CartonControllerClient::new(cfg.controller_base_url(), api_key, "test-binder-key")
        .expect("carton client");
    let last_event_id = state.lock().await.last_event_id;
    let _ = run_sse_once(
        runtime,
        carton,
        state,
        SseSessionParams {
            events_url: cfg.carton.events_url,
            api_key: api_key.to_string(),
            last_event_id,
        },
    )
    .await;
}

#[tokio::test]
async fn binder_sets_live_via_real_sse_loop() {
    let synvoid = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/agent/sites/mock-site"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1..)
        .mount(&synvoid)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "mock-site",
            "data_plane": { "applied": true, "router_epoch": 1 }
        })))
        .expect(1)
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;

    let cfg = binder_cfg(&synvoid.uri(), &controller_base);
    let state = Arc::new(tokio::sync::Mutex::new(BinderLoopState::new()));

    let cfg_bg = cfg.clone();
    let sse_task = tokio::spawn(async move {
        run_binder_sse(cfg_bg, "test-api-key", state).await;
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let (_dir, state) = test_state(store.clone());
    let app = build_router(state);
    let body = json!({
        "name": "binder-mock",
        "tenant": "t1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "mock-site" },
        "resources": { "vcpu": 1, "memory_mb": 512 },
        "network": { "expose_port": 18080 }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-api-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let created: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let id = created["id"].as_str().unwrap();

    assert!(wait_live(&store, id).await, "binder should PATCH live=true");

    sse_task.abort();
    server.abort();
    synvoid.verify().await;
}

#[tokio::test]
async fn binder_fails_closed_when_data_plane_not_applied() {
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/no-apply"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": false, "skipped_reason": "test skip" }
        })))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/apply"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": false, "skipped_reason": "still false" }
        })))
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let cfg = binder_cfg(&synvoid.uri(), &controller_base);
    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let (_dir, state) = test_state(store.clone());
    let app = build_router(state);
    let body = json!({
        "name": "x",
        "tenant": "t1",
        "artifact_id": "a",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "no-apply" }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-api-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let created: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    tokio::time::sleep(Duration::from_millis(100)).await;
    let sse_state = Arc::new(tokio::sync::Mutex::new(BinderLoopState::new()));
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        run_sse_once(
            runtime,
            carton.clone(),
            sse_state.clone(),
            SseSessionParams {
                events_url: cfg.carton.events_url,
                api_key: "test-api-key".into(),
                last_event_id: 0,
            },
        ),
    )
    .await;

    let instance_id = InstanceId::parse(&id).unwrap();
    let rec = store.get_instance(&instance_id).await.unwrap();
    assert!(!rec.0.live);

    server.abort();
}

#[tokio::test]
async fn binder_delete_removes_synvoid_site_and_clears_live() {
    let synvoid = MockServer::start().await;
    Mock::given(method("DELETE"))
        .and(path("/api/agent/sites/del-site"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let cfg = binder_cfg(&synvoid.uri(), &controller_base);
    let runtime =
        Arc::new(BinderRuntime::new(cfg, "synvoid-test-token".into()).expect("binder runtime"));
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let id = InstanceId::new_random();
    store
        .insert_instance(carton_store::InstanceRecord(
            carton_wire::InstanceResponse {
                id: id.clone(),
                tenant: "agent-1".into(),
                node_id: None,
                status: InstanceStatus::Ready,
                live: true,
                endpoints: vec![],
                health: None,
                labels: [("synvoid.site_id".into(), "del-site".into())]
                    .into_iter()
                    .collect(),
                provider_job_id: None,
            },
        ))
        .await
        .unwrap();

    let sse_state = Arc::new(tokio::sync::Mutex::new(BinderLoopState::new()));
    sse_state
        .lock()
        .await
        .site_by_instance
        .insert(id.clone(), "del-site".into());

    let event = carton_events::CartonEvent::InstanceDeleted {
        instance_id: id.clone(),
        labels: [("synvoid.site_id".into(), "del-site".into())]
            .into_iter()
            .collect(),
        at: chrono::Utc::now(),
    };
    runtime
        .handle_carton_event(&carton, &event)
        .await
        .expect("delete bind");

    let rec = store.get_instance(&id).await.unwrap();
    assert!(!rec.0.live);

    server.abort();
    synvoid.verify().await;
}

#[tokio::test]
async fn sse_reconnect_honors_last_event_id() {
    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;

    let (_dir, state) = test_state(store.clone());
    let app = build_router(state);
    let body = json!({
        "name": "x",
        "tenant": "t1",
        "artifact_id": "a",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "replay-site" }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-api-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    app.oneshot(req).await.unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{controller_base}/v1/events"))
        .header("Authorization", "Bearer test-api-key")
        .header("Last-Event-ID", "1")
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());

    use futures_util::StreamExt;
    let mut stream = resp.bytes_stream();
    let mut seen = String::new();
    for _ in 0..4 {
        let chunk = tokio::time::timeout(Duration::from_millis(500), stream.next())
            .await
            .ok()
            .flatten()
            .transpose()
            .ok()
            .flatten();
        if let Some(chunk) = chunk {
            seen.push_str(&String::from_utf8_lossy(&chunk));
        }
    }
    assert!(
        !seen.contains("instance.ready"),
        "replay after id 1 should not include the first ready event"
    );

    server.abort();
}

#[tokio::test]
async fn binder_synvoid_upsert_error_reports_apply_failed() {
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/err-site"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let cfg = binder_cfg(&synvoid.uri(), &controller_base);
    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let (_dir, state) = test_state(store.clone());
    let app = build_router(state);
    let body = json!({
        "name": "x",
        "tenant": "t1",
        "artifact_id": "a",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "err-site" }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-api-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let created: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let id = created["id"].as_str().unwrap();

    let sse_state = Arc::new(tokio::sync::Mutex::new(BinderLoopState::new()));
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        run_sse_once(
            runtime,
            carton,
            sse_state,
            SseSessionParams {
                events_url: cfg.carton.events_url,
                api_key: "test-api-key".into(),
                last_event_id: 0,
            },
        ),
    )
    .await;

    let instance_id = InstanceId::parse(id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
}

#[tokio::test]
async fn fleet_rehash_failure_prevents_live() {
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/rehash-site"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": true }
        })))
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let mut cfg = binder_cfg(&synvoid.uri(), &controller_base);
    cfg.fleet.multi_worker_rehash = true;
    cfg.fleet.fleet_rehash_argv = vec!["/bin/false".into()];

    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let (_dir, state) = test_state(store.clone());
    let app = build_router(state);
    let body = json!({
        "name": "x",
        "tenant": "t1",
        "artifact_id": "a",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "rehash-site" }
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/instances")
        .header("authorization", "Bearer test-api-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let id = serde_json::from_slice::<serde_json::Value>(
        &resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let sse_state = Arc::new(tokio::sync::Mutex::new(BinderLoopState::new()));
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        run_sse_once(
            runtime,
            carton,
            sse_state,
            SseSessionParams {
                events_url: cfg.carton.events_url,
                api_key: "test-api-key".into(),
                last_event_id: 0,
            },
        ),
    )
    .await;

    let instance_id = InstanceId::parse(&id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
}

#[tokio::test]
async fn synvoid_http_timeout_fails_bind_via_sse() {
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/timeout-site"))
        .respond_with(ResponseTemplate::new(404).set_delay(Duration::from_secs(2)))
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let cfg = binder_cfg(&synvoid.uri(), &controller_base);
    let short_http =
        http_client_with_request_timeout(Duration::from_millis(400)).expect("test http client");
    let runtime = Arc::new(BinderRuntime::new_with_synvoid_http(
        cfg.clone(),
        "synvoid-test-token".into(),
        Some(short_http),
    ));
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let id = create_instance_on(store.clone(), "timeout-site").await;
    run_sse_bind(cfg, runtime, carton, Duration::from_secs(3), 1).await;

    let instance_id = InstanceId::parse(&id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
}

#[tokio::test]
async fn rollback_deletes_site_after_upstream_check_fails() {
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/upstream-fail"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": true }
        })))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites/upstream-fail/check-upstream"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "site_id": "upstream-fail",
            "status": "unhealthy",
            "message": "probe failed"
        })))
        .mount(&synvoid)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/agent/sites/upstream-fail"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let mut cfg = binder_cfg(&synvoid.uri(), &controller_base);
    cfg.behavior.check_upstream_before_live = true;

    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let id = create_instance_on(store.clone(), "upstream-fail").await;
    run_sse_bind(cfg, runtime, carton, Duration::from_secs(3), 1).await;

    let instance_id = InstanceId::parse(&id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
    synvoid.verify().await;
}

#[tokio::test]
async fn rollback_restores_prior_config_after_upstream_check_fails() {
    let prior_config = json!({
        "site": {
            "domains": ["restore-site"],
            "upstream": { "default": "http://127.0.0.1:9" }
        },
        "ownership": {}
    });
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/restore-site"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "restore-site",
            "config": prior_config
        })))
        .mount(&synvoid)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/agent/sites/restore-site"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": true }
        })))
        .expect(2..)
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites/restore-site/check-upstream"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "site_id": "restore-site",
            "status": "unhealthy",
            "message": "bad"
        })))
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let mut cfg = binder_cfg(&synvoid.uri(), &controller_base);
    cfg.behavior.check_upstream_before_live = true;

    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let id = create_instance_on(store.clone(), "restore-site").await;
    run_sse_bind(cfg, runtime, carton, Duration::from_secs(3), 1).await;

    let instance_id = InstanceId::parse(&id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
    synvoid.verify().await;
}

#[tokio::test]
async fn rollback_after_live_patch_denied_via_sse() {
    let synvoid = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/agent/sites/patch-fail"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&synvoid)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": true }
        })))
        .mount(&synvoid)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/agent/sites/patch-fail"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&synvoid)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let cfg = binder_cfg(&synvoid.uri(), &controller_base);
    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "wrong-binder-key")
            .expect("carton client");

    let id = create_instance_on(store.clone(), "patch-fail").await;
    run_sse_bind(cfg, runtime, carton, Duration::from_secs(3), 1).await;

    let instance_id = InstanceId::parse(&id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
    synvoid.verify().await;
}

#[tokio::test]
async fn multi_pop_partial_success_rolls_back_successful_pop() {
    let pop_a = MockServer::start().await;
    let pop_b = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/agent/sites/dual-pop"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&pop_a)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data_plane": { "applied": true }
        })))
        .expect(1)
        .mount(&pop_a)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/api/agent/sites/dual-pop"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&pop_a)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/agent/sites/dual-pop"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&pop_b)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(500).set_body_string("pop b down"))
        .expect(1)
        .mount(&pop_b)
        .await;

    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store.clone()).await;
    let mut cfg = binder_cfg(&pop_a.uri(), &controller_base);
    cfg.synvoid.admin_urls = vec![pop_a.uri(), pop_b.uri()];

    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), "synvoid-test-token".into()).expect("binder runtime"),
    );
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key")
            .expect("carton client");

    let id = create_instance_on(store.clone(), "dual-pop").await;
    run_sse_bind(cfg, runtime, carton, Duration::from_secs(3), 1).await;

    let instance_id = InstanceId::parse(&id).unwrap();
    assert!(!store.get_instance(&instance_id).await.unwrap().0.live);
    server.abort();
    pop_a.verify().await;
    pop_b.verify().await;
}

#[tokio::test]
async fn binder_sse_events_require_auth() {
    let store: SharedStore = Arc::new(InMemoryStore::new(EventRetention::default()));
    let (controller_base, server) = start_controller(store).await;
    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{controller_base}/v1/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    server.abort();
}

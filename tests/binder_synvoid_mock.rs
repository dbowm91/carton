use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use carton_binder::{BinderRuntime, CartonControllerClient};
use carton_config::BinderConfig;
use carton_controller_api::{build_router, ControllerState};
use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{EventRetention, InMemoryStore, Store};
use http_body_util::BodyExt;
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn test_state(store: Arc<InMemoryStore>) -> ControllerState {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    ControllerState::new(
        store,
        Arc::new(registry),
        "test-api-key".into(),
        "test-binder-key".into(),
        true,
        true,
    )
}

#[tokio::test]
async fn binder_sets_live_via_synvoid_agent_apply_path() {
    let synvoid = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/api/agent/sites/mock-site"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&synvoid)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/agent/sites"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": "mock-site",
            "data_plane": { "applied": true, "router_epoch": 1 }
        })))
        .expect(1)
        .mount(&synvoid)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/config/reload"))
        .respond_with(ResponseTemplate::new(403))
        .expect(0)
        .mount(&synvoid)
        .await;

    let store = Arc::new(InMemoryStore::new(EventRetention::default()));
    let app = build_router(test_state(store.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let controller_base = format!("http://{addr}");

    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let mut cfg = BinderConfig::default();
    cfg.synvoid.admin_url = synvoid.uri();
    cfg.carton.events_url = format!("{controller_base}/v1/events");
    cfg.carton.controller_api_url = Some(controller_base.clone());
    cfg.behavior.check_upstream_before_live = false;

    let runtime = Arc::new(BinderRuntime::new(cfg, "synvoid-test-token".into()));
    let carton =
        CartonControllerClient::new(controller_base.clone(), "test-api-key", "test-binder-key");

    let runtime_bg = runtime.clone();
    let carton_bg = carton.clone();
    let events_task = tokio::spawn(async move {
        binder_sse_loop(
            format!("{controller_base}/v1/events"),
            "test-api-key",
            runtime_bg,
            carton_bg,
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let app = build_router(test_state(store.clone()));
    let body = serde_json::json!({
        "name": "binder-mock",
        "tenant": "t1",
        "artifact_id": "art_x",
        "provider": { "type": "process-local" },
        "labels": { "synvoid.site_id": "mock-site" }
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
    let id = created["id"].as_str().unwrap().to_string();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut live = false;
    while tokio::time::Instant::now() < deadline {
        let instance_id = InstanceId::parse(&id).expect("instance id");
        let rec = store.get_instance(&instance_id).await;
        if let Ok(rec) = rec {
            if rec.0.live {
                live = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    events_task.abort();
    server.abort();

    assert!(live, "binder should PATCH live=true after SynVoid upsert");
    synvoid.verify().await;
}

async fn binder_sse_loop(
    events_url: String,
    api_key: &str,
    runtime: Arc<BinderRuntime>,
    carton: CartonControllerClient,
) {
    let client = reqwest::Client::new();
    let resp = client
        .get(&events_url)
        .header("Authorization", format!("Bearer {api_key}"))
        .send()
        .await
        .expect("events connect");
    assert!(resp.status().is_success());

    let mut buffer = String::new();
    let mut event_name = String::new();
    let mut data_lines: Vec<String> = Vec::new();
    let mut stream = resp.bytes_stream();
    use futures_util::StreamExt;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("chunk");
        buffer.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(pos) = buffer.find('\n') {
            let line = buffer[..pos].trim_end_matches('\r').to_string();
            buffer.drain(..=pos);
            if line.is_empty() {
                if !data_lines.is_empty() {
                    let data = data_lines.join("\n");
                    if event_name.is_empty() || event_name == "instance.ready" {
                        if let Ok(event) = serde_json::from_str::<CartonEvent>(&data) {
                            if matches!(event, CartonEvent::InstanceReady { .. }) {
                                let _ = runtime.handle_carton_event(&carton, &event).await;
                            }
                        }
                    }
                    data_lines.clear();
                    event_name.clear();
                }
                continue;
            }
            if let Some(name) = line.strip_prefix("event:") {
                event_name = name.trim().to_string();
            } else if let Some(rest) = line.strip_prefix("data:") {
                data_lines.push(rest.trim_start().to_string());
            }
        }
    }
}

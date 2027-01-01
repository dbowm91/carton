//! Real Carton CLI client against the real controller router over TCP.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use carton_cli::{build_openapi_document, CartonApiClient, ClientError};
use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, SharedStore};
use carton_wire::{
    CreateInstanceRequest, CreateSessionRequest, InstanceStatus, ProviderRef, SessionStatus,
};
use tempfile::TempDir;
use tokio::net::TcpListener;

fn test_state() -> (TempDir, ControllerState) {
    let dir = TempDir::new().expect("tempdir");
    let object_store: SharedObjectStorage =
        Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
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

async fn serve(state: ControllerState) -> (String, tokio::task::JoinHandle<()>) {
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (format!("http://{addr}"), server)
}

fn process_local() -> ProviderRef {
    ProviderRef {
        provider_type: "process-local".into(),
        preferences: serde_json::Value::Null,
    }
}

#[tokio::test]
async fn deploy_with_wait_ready_reaches_ready() {
    let (_dir, state) = test_state();
    let (base, server) = serve(state).await;
    let client = CartonApiClient::new(base, "test-key").expect("client");

    let request = CreateInstanceRequest {
        name: "demo".into(),
        tenant: "agent-1".into(),
        artifact_id: "art_x".into(),
        kernel_artifact_id: String::new(),
        resources: Default::default(),
        network: Default::default(),
        env: BTreeMap::new(),
        provider: process_local(),
        labels: BTreeMap::new(),
    };
    let created = client.create_instance(&request).await.expect("create");
    assert_eq!(created.status, InstanceStatus::Ready);
    assert!(!created.id.as_str().is_empty());

    let final_state = client
        .wait_for_instance_terminal(
            created.id.as_str(),
            Duration::from_secs(5),
            Duration::from_millis(25),
        )
        .await
        .expect("wait ready");
    assert_eq!(final_state.status, InstanceStatus::Ready);
    assert_eq!(final_state.id.as_str(), created.id.as_str());

    server.abort();
}

#[tokio::test]
async fn session_start_creates_session() {
    let (_dir, state) = test_state();
    let (base, server) = serve(state).await;
    let client = CartonApiClient::new(base, "test-key").expect("client");

    let request = CreateSessionRequest {
        tenant: "agent-1".into(),
        repo_url: "https://example.com/repo.git".into(),
        base_branch: String::new(),
        resources: Default::default(),
        provider: process_local(),
        labels: BTreeMap::new(),
        idle_timeout_seconds: 900,
        max_duration_seconds: 86_400,
    };
    let session = client
        .create_session(&request)
        .await
        .expect("create session");
    assert!(matches!(session.status, SessionStatus::Pending));
    assert!(!session.id.as_str().is_empty());
    assert!(!session.live);

    server.abort();
}

#[tokio::test]
async fn missing_and_wrong_keys_produce_clear_errors() {
    let (_dir, state) = test_state();
    let (base, server) = serve(state).await;

    let err = CartonApiClient::new(base.clone(), "").expect_err("empty key must fail");
    assert!(matches!(err, ClientError::MissingApiKey), "got {err:?}");
    assert!(err.to_string().contains("CARTON_CONTROLLER_KEY"));

    let client = CartonApiClient::new(base, "wrong-key").expect("client");
    let request = CreateSessionRequest {
        tenant: "agent-1".into(),
        repo_url: "https://example.com/repo.git".into(),
        base_branch: String::new(),
        resources: Default::default(),
        provider: process_local(),
        labels: BTreeMap::new(),
        idle_timeout_seconds: 900,
        max_duration_seconds: 86_400,
    };
    let err = client
        .create_session(&request)
        .await
        .expect_err("wrong key must fail");
    let text = err.to_string();
    assert!(text.contains("401"), "expected status in error: {text}");

    server.abort();
}

#[test]
fn export_openapi_covers_controller_paths() {
    let doc = build_openapi_document().expect("openapi document");
    assert_eq!(doc["openapi"], "3.1.0");
    let paths = doc["paths"].as_object().expect("paths object");
    for required in [
        "/v1/instances",
        "/v1/instances/{id}",
        "/v1/instances/{id}/stop",
        "/v1/sessions",
        "/v1/runs",
        "/v1/artifacts",
        "/health",
    ] {
        assert!(paths.contains_key(required), "missing path {required}");
    }
    let schemas = doc["components"]["schemas"]
        .as_object()
        .expect("component schemas");
    for required in [
        "CreateInstanceRequest",
        "InstanceResponse",
        "CreateSessionRequest",
        "SessionResponse",
        "ProviderRef",
    ] {
        assert!(schemas.contains_key(required), "missing schema {required}");
    }
    // Request bodies must reference the generated wire schemas.
    let create_instance =
        &paths["/v1/instances"]["post"]["requestBody"]["content"]["application/json"]["schema"];
    assert_eq!(
        create_instance["$ref"],
        "#/components/schemas/CreateInstanceRequest"
    );
}

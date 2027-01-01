//! Real node agent fetches artifact metadata and blobs with the node token only.

use std::time::Duration;

use carton_config::{NodeConfig, NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_core::ArtifactId;
use carton_node_agent::{NodeAgent, NodeCommandHandler};
use carton_node_protocol::{NodeMessage, StartInstanceCommand};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_firecracker::FirecrackerProvider;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{ArtifactRecord, InMemoryStore, SharedStore};
use carton_wire::{ArtifactKind, ArtifactResponse};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::net::TcpListener;

fn test_state(store: SharedStore, import_dir: &std::path::Path) -> ControllerState {
    let object_store = Arc::new(FileObjectStorage::open(import_dir).expect("object store"));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let runtime = RuntimeSection {
        artifact_import_dir: import_dir.to_path_buf(),
        artifact_cache_dir: import_dir.join("controller-cache"),
        ..Default::default()
    };
    ControllerState::new(
        store,
        object_store as SharedObjectStorage,
        Arc::new(registry),
        "operator-key".into(),
        "binder-key".into(),
        true,
        true,
        20,
        runtime,
        NodeWsSection::default(),
    )
}

async fn register_controller_blob(
    store: &SharedStore,
    object_store: &dyn carton_object_store::ObjectStorage,
    import_dir: &std::path::Path,
    bytes: &[u8],
    kind: ArtifactKind,
) -> ArtifactResponse {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = format!("sha256:{}", hex::encode(hasher.finalize()));
    let id = ArtifactId::from_sha256_digest(&digest).unwrap();
    let path = import_dir.join(format!("{id}.blob"));
    std::fs::write(&path, bytes).unwrap();
    object_store
        .put_file_verified(&digest, &path)
        .await
        .unwrap();
    let resp = ArtifactResponse {
        id,
        kind,
        digest,
        replication_status: "available".into(),
        source: serde_json::json!({ "controller": true }),
    };
    store
        .insert_artifact(ArtifactRecord(resp.clone()))
        .await
        .unwrap();
    resp
}

#[tokio::test]
async fn node_agent_downloads_artifacts_with_node_token_only() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let import_dir = TempDir::new().unwrap();
    let state = test_state(store.clone(), import_dir.path());
    let object_store = Arc::new(FileObjectStorage::open(import_dir.path()).unwrap());

    let rootfs = register_controller_blob(
        &store,
        object_store.as_ref(),
        import_dir.path(),
        b"fake-rootfs-bytes-for-test",
        ArtifactKind::RootfsSnapshot,
    )
    .await;
    let kernel = register_controller_blob(
        &store,
        object_store.as_ref(),
        import_dir.path(),
        b"fake-kernel-bytes",
        ArtifactKind::GuestKernel,
    )
    .await;

    let client = reqwest::Client::new();
    let app = build_router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let base = format!("http://{addr}");

    let enroll = client
        .post(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .json(&serde_json::json!({ "host_id": "worker-art" }))
        .send()
        .await
        .unwrap();
    let token: carton_wire::EnrollNodeResponse = enroll.json().await.unwrap();

    let bad = client
        .get(format!("{base}/v1/artifacts/{}", rootfs.id))
        .header("authorization", "Bearer not-a-node-token")
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 401);

    let ok_meta = client
        .get(format!("{base}/v1/artifacts/{}", rootfs.id))
        .header("authorization", format!("Bearer {}", token.token))
        .send()
        .await
        .unwrap();
    assert!(ok_meta.status().is_success());

    let blob = client
        .get(format!("{base}/v1/artifacts/{}/blob", rootfs.id))
        .header("authorization", format!("Bearer {}", token.token))
        .send()
        .await
        .unwrap();
    assert!(blob.status().is_success());

    let cache_dir = TempDir::new().unwrap();
    #[allow(clippy::field_reassign_with_default)]
    let node_cfg = {
        let mut cfg = NodeConfig::default();
        cfg.host_id = "worker-art".into();
        cfg.controller.url = base;
        cfg.network.artifact_cache_dir = cache_dir.path().to_string_lossy().into();
        cfg
    };

    let cmd = StartInstanceCommand {
        command_id: "cmd-art".into(),
        instance_id: "inst-art".into(),
        provider_type: "local-firecracker".into(),
        expose_port: 18080,
        artifact_id: rootfs.id.to_string(),
        kernel_artifact_id: kernel.id.to_string(),
        resources: Default::default(),
    };
    carton_node_agent::artifacts::resolve_boot_for_command(&node_cfg, &token.token, &cmd)
        .await
        .expect("node should fetch metadata and blobs with node token");

    assert!(cache_dir.path().read_dir().unwrap().count() >= 2);
}

#[tokio::test]
async fn node_agent_over_websocket_fetches_artifacts_with_node_token_only() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let import_dir = TempDir::new().unwrap();
    let state = test_state(store.clone(), import_dir.path());
    let object_store = Arc::new(FileObjectStorage::open(import_dir.path()).unwrap());

    let rootfs = register_controller_blob(
        &store,
        object_store.as_ref(),
        import_dir.path(),
        b"fake-rootfs-bytes-for-ws-test",
        ArtifactKind::RootfsSnapshot,
    )
    .await;
    let kernel = register_controller_blob(
        &store,
        object_store.as_ref(),
        import_dir.path(),
        b"fake-kernel-bytes-ws",
        ArtifactKind::GuestKernel,
    )
    .await;

    let client = reqwest::Client::new();
    let app = build_router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let base = format!("http://{addr}");

    let enroll = client
        .post(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .json(&serde_json::json!({ "host_id": "worker-ws-art" }))
        .send()
        .await
        .unwrap();
    let token: carton_wire::EnrollNodeResponse = enroll.json().await.unwrap();

    let cache_dir = TempDir::new().unwrap();
    #[allow(clippy::field_reassign_with_default)]
    let node_cfg = {
        let mut cfg = NodeConfig::default();
        cfg.host_id = "worker-ws-art".into();
        cfg.controller.url = base.clone();
        cfg.network.artifact_cache_dir = cache_dir.path().to_string_lossy().into();
        cfg
    };
    std::env::set_var(&node_cfg.controller.node_token_env, &token.token);

    let mut node_registry = ProviderRegistry::new();
    let node_fc_runtime = RuntimeSection {
        artifact_import_dir: import_dir.path().to_path_buf(),
        artifact_cache_dir: cache_dir.path().join("fc-state"),
        ..Default::default()
    };
    node_registry.register(Arc::new(
        FirecrackerProvider::try_new(node_fc_runtime).expect("firecracker provider"),
    ));
    let agent = NodeAgent::new(node_cfg, Arc::new(node_registry));
    let handler: Arc<dyn NodeCommandHandler> = Arc::new(agent.clone());
    let _agent_task = agent.spawn_connect_loop(token.token.clone(), handler);

    for _ in 0..100 {
        if state.nodes.is_connected("worker-ws-art").await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(state.nodes.is_connected("worker-ws-art").await);

    let start = StartInstanceCommand {
        command_id: "cmd-ws-art".into(),
        instance_id: "inst-ws-art".into(),
        provider_type: "local-firecracker".into(),
        expose_port: 18080,
        artifact_id: rootfs.id.to_string(),
        kernel_artifact_id: kernel.id.to_string(),
        resources: Default::default(),
    };
    state
        .nodes
        .send("worker-ws-art", &NodeMessage::StartInstance(start))
        .await
        .expect("dispatch start over node websocket");

    for _ in 0..100 {
        if cache_dir.path().read_dir().unwrap().count() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        cache_dir.path().read_dir().unwrap().count() >= 2,
        "node agent should cache artifact blobs after start over websocket"
    );
}

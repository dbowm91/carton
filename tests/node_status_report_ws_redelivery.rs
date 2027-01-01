//! Node agent resends pending status reports over a real WebSocket after reconnect.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use carton_config::{NodeConfig, NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_core::InstanceId;
use carton_node_agent::ws_client::{connect_once, ws_connect_url};
use carton_node_agent::{NodeAgent, NodeCommandHandler};
use carton_node_protocol::{InstanceStatusReport, NodeMessage};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, InstanceRecord, SharedStore};
use carton_wire::{InstanceResponse, InstanceStatus};
use tempfile::TempDir;
use tokio::net::TcpListener;

fn test_state(store: SharedStore) -> (TempDir, ControllerState) {
    let dir = TempDir::new().expect("tempdir");
    let object_store = Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let state = ControllerState::new(
        store,
        object_store as SharedObjectStorage,
        Arc::new(registry),
        "operator-key".into(),
        "binder-key".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    (dir, state)
}

struct IgnoreStatusAcks {
    inner: Arc<NodeAgent>,
}

#[async_trait]
impl NodeCommandHandler for IgnoreStatusAcks {
    fn heartbeat_snapshot(&self, cfg: &NodeConfig) -> carton_node_protocol::NodeHeartbeat {
        self.inner.heartbeat_snapshot(cfg)
    }

    async fn handle_controller_message(&self, msg: NodeMessage) -> Vec<NodeMessage> {
        self.inner.handle_controller_message(msg).await
    }

    async fn poll_exit_reports(&self) -> Vec<NodeMessage> {
        self.inner.poll_exit_reports().await
    }

    async fn on_status_report_acked(&self, _report_id: &str) {}

    async fn pending_outbound_reports(&self) -> Vec<NodeMessage> {
        self.inner.pending_outbound_reports().await
    }
}

async fn wait_instance_ready(store: &SharedStore, instance_id: &InstanceId) {
    for _ in 0..100 {
        if store.get_instance(instance_id).await.unwrap().status == InstanceStatus::Ready {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for ready; status {:?}",
        store.get_instance(instance_id).await.unwrap().status
    );
}

#[tokio::test]
async fn status_report_redelivered_over_websocket_after_drop_before_ack() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let (_dir, state) = test_state(store.clone());

    let app = build_router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    let base = format!("http://{addr}");

    let client = reqwest::Client::new();
    let enroll = client
        .post(format!("{base}/v1/nodes"))
        .header("authorization", "Bearer operator-key")
        .json(&serde_json::json!({ "host_id": "worker-redeliver" }))
        .send()
        .await
        .expect("enroll");
    let token: carton_wire::EnrollNodeResponse = enroll.json().await.expect("json");

    #[allow(clippy::field_reassign_with_default)]
    let node_cfg = {
        let mut cfg = NodeConfig::default();
        cfg.host_id = "worker-redeliver".into();
        cfg.controller.url = base.clone();
        cfg
    };
    std::env::set_var(&node_cfg.controller.node_token_env, &token.token);

    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let providers = Arc::new(registry);
    let agent = Arc::new(NodeAgent::new(node_cfg.clone(), providers.clone()));
    let instance_id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: instance_id.clone(),
            tenant: "t1".into(),
            node_id: Some("worker-redeliver".into()),
            status: InstanceStatus::Starting,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: None,
        }))
        .await
        .expect("insert");

    let observe: Arc<dyn NodeCommandHandler> = agent.clone();
    agent
        .handle_controller_message(NodeMessage::StartInstance(
            carton_node_protocol::StartInstanceCommand {
                command_id: "cmd-redeliver".into(),
                instance_id: instance_id.as_str().to_string(),
                provider_type: "process-local".into(),
                expose_port: 18080,
                artifact_id: String::new(),
                kernel_artifact_id: String::new(),
                resources: Default::default(),
            },
        ))
        .await;

    let pending = observe.pending_outbound_reports().await;
    assert_eq!(pending.len(), 1, "start should queue a status report");
    let report_id = match &pending[0] {
        NodeMessage::InstanceStatusReport(InstanceStatusReport {
            report_id, status, ..
        }) => {
            assert_eq!(status, "ready");
            report_id.clone()
        }
        other => panic!("expected status report, got {other:?}"),
    };

    let flush_cfg = node_cfg.clone();
    let flush_token = token.token.clone();
    let url = ws_connect_url(&flush_cfg).expect("ws url");
    let ignore: Arc<dyn NodeCommandHandler> = Arc::new(IgnoreStatusAcks {
        inner: agent.clone(),
    });
    let flush = tokio::spawn(async move {
        connect_once(&flush_cfg, &flush_token, &url, providers.clone(), ignore).await
    });

    wait_instance_ready(&store, &instance_id).await;
    flush.abort();
    assert_eq!(
        observe.pending_outbound_reports().await.len(),
        1,
        "first websocket delivery applies on the controller but the node drops the ack"
    );

    let reconnect_cfg = node_cfg.clone();
    let reconnect_token = token.token.clone();
    let reconnect_url = ws_connect_url(&reconnect_cfg).expect("ws url");
    let reconnect_providers = Arc::new(ProviderRegistry::new());
    let reconnect_handler: Arc<dyn NodeCommandHandler> = agent.clone();
    let reconnect = tokio::spawn(async move {
        connect_once(
            &reconnect_cfg,
            &reconnect_token,
            &reconnect_url,
            reconnect_providers,
            reconnect_handler,
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        while !observe.pending_outbound_reports().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pending should clear after reconnect delivers the same report_id and receives ack");

    reconnect.abort();
    match &pending[0] {
        NodeMessage::InstanceStatusReport(InstanceStatusReport { report_id: rid, .. }) => {
            assert_eq!(rid, &report_id)
        }
        _ => panic!("expected report"),
    }
    assert!(
        observe.pending_outbound_reports().await.is_empty(),
        "report_id {report_id} cleared only after InstanceStatusReportAck on reconnect"
    );
}

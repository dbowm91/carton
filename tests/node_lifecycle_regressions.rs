//! Regression tests for David review blockers on node lifecycle.

use std::sync::Arc;

use carton_config::NodeConfig;
use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::node::lifecycle::apply_instance_status_report;
use carton_controller_api::{ControllerState, SharedObjectStorage};
use carton_core::InstanceId;
use carton_node_agent::{NodeAgent, NodeCommandHandler};
use carton_node_protocol::InstanceStatusReport;
use carton_node_protocol::{CommandAck, NodeMessage};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, InstanceRecord, SharedStore};
use carton_wire::{InstanceResponse, InstanceStatus};
use tempfile::TempDir;

#[tokio::test]
async fn status_report_marks_starting_ready() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let dir = TempDir::new().unwrap();
    let state = ControllerState::new(
        store.clone(),
        Arc::new(FileObjectStorage::open(dir.path()).unwrap()) as SharedObjectStorage,
        Arc::new(ProviderRegistry::new()),
        "k".into(),
        "b".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    let id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: id.clone(),
            tenant: "t".into(),
            node_id: Some("worker-a".into()),
            status: InstanceStatus::Starting,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: None,
        }))
        .await
        .unwrap();
    apply_instance_status_report(
        &state,
        "worker-a",
        &InstanceStatusReport {
            instance_id: id.as_str().to_string(),
            status: "ready".into(),
            endpoints: vec![],
            provider_job_id: Some("job".into()),
            message: None,
        },
    )
    .await
    .unwrap();
    let rec = store.get_instance(&id).await.unwrap();
    assert_eq!(rec.status, InstanceStatus::Ready);
}

#[tokio::test]
async fn status_report_ready_rejected_after_failed() {
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let dir = TempDir::new().unwrap();
    let state = ControllerState::new(
        store.clone(),
        Arc::new(FileObjectStorage::open(dir.path()).unwrap()) as SharedObjectStorage,
        Arc::new(ProviderRegistry::new()),
        "k".into(),
        "b".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    let id = InstanceId::new_random();
    store
        .insert_instance(InstanceRecord::new(InstanceResponse {
            id: id.clone(),
            tenant: "t".into(),
            node_id: Some("worker-a".into()),
            status: InstanceStatus::Failed,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: None,
        }))
        .await
        .unwrap();
    let err = apply_instance_status_report(
        &state,
        "worker-a",
        &InstanceStatusReport {
            instance_id: id.as_str().to_string(),
            status: "ready".into(),
            endpoints: vec![],
            provider_job_id: None,
            message: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("without a new placement"));
}

#[tokio::test]
async fn stop_unknown_instance_fails_ack() {
    let cfg = NodeConfig::default();
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let agent = NodeAgent::new(cfg, Arc::new(registry));
    let replies = agent
        .handle_controller_message(NodeMessage::StopInstance {
            instance_id: "missing-inst".into(),
            command_id: "cmd-1".into(),
        })
        .await;
    assert_eq!(replies.len(), 1);
    match &replies[0] {
        NodeMessage::CommandAck(CommandAck { ok: false, .. }) => {}
        other => panic!("expected failed ack, got {other:?}"),
    }
}

#[tokio::test]
async fn duplicate_start_second_job_errors() {
    let cfg = NodeConfig::default();
    std::env::set_var(&cfg.controller.node_token_env, "unused");
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let agent = NodeAgent::new(cfg, Arc::new(registry));
    let start = carton_node_protocol::StartInstanceCommand {
        command_id: "c1".into(),
        instance_id: "i1".into(),
        provider_type: "process-local".into(),
        expose_port: 18080,
        artifact_id: "art".into(),
        kernel_artifact_id: String::new(),
        resources: Default::default(),
    };
    let replies = agent
        .handle_controller_message(NodeMessage::StartInstance(start.clone()))
        .await;
    assert!(replies
        .iter()
        .any(|m| matches!(m, NodeMessage::CommandAck(CommandAck { ok: true, .. }))));
    let again = agent
        .handle_controller_message(NodeMessage::StartInstance(
            carton_node_protocol::StartInstanceCommand {
                command_id: "c2".into(),
                ..start
            },
        ))
        .await;
    assert!(again
        .iter()
        .any(|m| matches!(m, NodeMessage::CommandAck(CommandAck { ok: false, .. }))));
}

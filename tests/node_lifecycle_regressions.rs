//! Regression tests for David review blockers on node lifecycle.

use std::sync::Arc;

use carton_config::NodeConfig;
use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::node::lifecycle::{
    apply_instance_status_report, instance_lifecycle_mutex,
};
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
            report_id: String::new(),
            instance_id: id.as_str().to_string(),
            status: "ready".into(),
            endpoints: vec![],
            provider_job_id: Some("job".into()),
            message: None,
            failure: None,
            report_kind: None,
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
            report_id: String::new(),
            instance_id: id.as_str().to_string(),
            status: "ready".into(),
            endpoints: vec![],
            provider_job_id: None,
            message: None,
            failure: None,
            report_kind: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("without a new placement"));
}

#[tokio::test]
async fn stop_unknown_instance_succeeds_when_tombstoned() {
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
        NodeMessage::CommandAck(CommandAck { ok: true, .. }) => {}
        other => panic!("expected ok ack for tombstoned stop, got {other:?}"),
    }
}

#[tokio::test]
async fn duplicate_start_while_running_is_idempotent() {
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
        .any(|m| matches!(m, NodeMessage::CommandAck(CommandAck { ok: true, .. }))));
    assert!(again.iter().all(|m| {
        !matches!(
            m,
            NodeMessage::InstanceStatusReport(r) if r.status == "failed"
        )
    }));
}

#[tokio::test]
async fn wrong_node_command_ack_keeps_pending() {
    use carton_controller_api::node::{NodeCommandTracker, NodeInstanceIntent};
    use carton_store::InMemoryStore;
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let tracker = NodeCommandTracker::new(store);
    let id = InstanceId::new_random();
    tracker
        .register_dispatch(
            "cmd-wrong".into(),
            "worker-a",
            &id,
            NodeInstanceIntent::Stop,
        )
        .await;
    assert!(tracker
        .take_on_ack(
            "worker-b",
            &CommandAck {
                command_id: "cmd-wrong".into(),
                ok: true,
                error: None,
            },
        )
        .await
        .is_none());
    assert!(tracker
        .take_on_ack(
            "worker-a",
            &CommandAck {
                command_id: "cmd-wrong".into(),
                ok: true,
                error: None,
            },
        )
        .await
        .is_some());
}

#[tokio::test]
async fn failed_stop_ack_schedules_retry() {
    use carton_controller_api::node::{NodeCommandTracker, NodeInstanceIntent};
    use carton_store::InMemoryStore;
    let store: SharedStore = Arc::new(InMemoryStore::default());
    let tracker = NodeCommandTracker::new(store);
    let id = InstanceId::new_random();
    tracker
        .register_dispatch("cmd-fail".into(), "worker-a", &id, NodeInstanceIntent::Stop)
        .await;
    assert!(tracker
        .take_on_ack(
            "worker-a",
            &CommandAck {
                command_id: "cmd-fail".into(),
                ok: false,
                error: Some("boom".into()),
            },
        )
        .await
        .is_none());
    let retries = tracker.due_retries().await;
    assert!(retries.is_empty());
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
    assert!(!tracker.due_retries().await.is_empty());
}

#[tokio::test]
async fn failed_report_rejected_for_ready_instance() {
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
            status: InstanceStatus::Ready,
            live: false,
            endpoints: vec![],
            health: None,
            labels: Default::default(),
            provider_job_id: Some("job".into()),
        }))
        .await
        .unwrap();
    let err = apply_instance_status_report(
        &state,
        "worker-a",
        &InstanceStatusReport {
            report_id: String::new(),
            instance_id: id.as_str().to_string(),
            status: "failed".into(),
            endpoints: vec![],
            provider_job_id: None,
            message: Some("late start error".into()),
            failure: None,
            report_kind: None,
        },
    )
    .await
    .unwrap_err();
    assert!(err.contains("refusing failed report"));
}

async fn failed_report_queued_then_status_shifts(
    shifted: InstanceStatus,
) -> (Result<(), String>, InstanceStatus) {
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
            provider_job_id: Some("job".into()),
        }))
        .await
        .unwrap();

    // Hold the per-instance lock so the failed report queues on it before it
    // can evaluate its guards.
    let lock = instance_lifecycle_mutex(&state, id.as_str()).await;
    let held = lock.lock().await;
    let report_state = state.clone();
    let report_id = id.clone();
    let task = tokio::spawn(async move {
        apply_instance_status_report(
            &report_state,
            "worker-a",
            &InstanceStatusReport {
                report_id: String::new(),
                instance_id: report_id.as_str().to_string(),
                status: "failed".into(),
                endpoints: vec![],
                provider_job_id: None,
                message: Some("late start error".into()),
                failure: None,
                report_kind: None,
            },
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !task.is_finished(),
        "failed report should be queued on the lock"
    );

    // The instance transitions while the failed report is waiting.
    let mut rec = store.get_instance(&id).await.unwrap();
    rec.response.status = shifted.clone();
    store.update_instance(rec).await.unwrap();
    drop(held);

    let result = task.await.unwrap();
    let final_status = store.get_instance(&id).await.unwrap().response.status;
    (result, final_status)
}

#[tokio::test]
async fn failed_report_refuses_ready_reached_while_queued() {
    let (result, final_status) =
        failed_report_queued_then_status_shifts(InstanceStatus::Ready).await;
    let err = result.expect_err("failed report must refuse a now-ready instance");
    assert!(err.contains("refusing failed report"), "got: {err}");
    assert_eq!(final_status, InstanceStatus::Ready);
}

#[tokio::test]
async fn failed_report_refuses_stopped_reached_while_queued() {
    let (result, final_status) =
        failed_report_queued_then_status_shifts(InstanceStatus::Stopped).await;
    let err = result.expect_err("failed report must refuse a now-stopped instance");
    assert!(err.contains("cannot fail a stopped instance"), "got: {err}");
    assert_eq!(final_status, InstanceStatus::Stopped);
}

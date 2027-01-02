use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_node_protocol::{CommandAck, InstanceStatusReport, NodeMessage, StartInstanceCommand};
use carton_store::{InstanceRecord, InstanceWriteGuard};
use carton_wire::{
    CreateInstanceRequest, InstanceFailure, InstanceFailureReason, InstanceFailureStage,
    InstanceResponse, InstanceStatus,
};
use chrono::{DateTime, Utc};
use tokio::sync::RwLock;

use super::commands::{NodeCommandTracker, NodeInstanceIntent};
use crate::state::ControllerState;

const STARTING_TIMEOUT: Duration = Duration::from_secs(600);

pub fn node_id_dispatches_commands(node_id: &str) -> bool {
    node_id != "process-local"
}

pub fn instance_dispatched_to_node(inst: &InstanceResponse) -> bool {
    inst.node_id
        .as_deref()
        .is_some_and(node_id_dispatches_commands)
}

pub fn new_command_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

pub type StartingTracker = Arc<RwLock<HashMap<String, DateTime<Utc>>>>;

pub async fn mark_starting(state: &ControllerState, id: &InstanceId) {
    let now = Utc::now();
    state
        .instance_starting_since
        .write()
        .await
        .insert(id.as_str().to_string(), now);
    if let Err(err) = state.store.mark_instance_starting(id, now).await {
        tracing::warn!(%err, instance_id = %id, "failed to persist starting marker");
    }
}

pub async fn clear_starting(state: &ControllerState, id: &InstanceId) {
    state
        .instance_starting_since
        .write()
        .await
        .remove(id.as_str());
    if let Err(err) = state.store.clear_instance_starting(id).await {
        tracing::warn!(%err, instance_id = %id, "failed to clear starting marker");
    }
}

pub async fn hydrate_starting_markers(state: &ControllerState) {
    let deadline = Utc::now() + chrono::Duration::days(3650);
    let Ok(rows) = state.store.list_instance_starting_before(deadline).await else {
        return;
    };
    let mut guard = state.instance_starting_since.write().await;
    for (id, at) in rows {
        guard.insert(id.as_str().to_string(), at);
    }
}

pub async fn instance_lifecycle_mutex(
    state: &ControllerState,
    instance_id: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    if let Some(lock) = state
        .instance_lifecycle_locks
        .read()
        .await
        .get(instance_id)
        .cloned()
    {
        return lock;
    }
    let mut write = state.instance_lifecycle_locks.write().await;
    write
        .entry(instance_id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

pub async fn run_starting_timeout_watchdog(state: ControllerState) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let cutoff = Utc::now() - chrono::Duration::from_std(STARTING_TIMEOUT).unwrap_or_default();
        let expired = match state.store.list_instance_starting_before(cutoff).await {
            Ok(rows) => rows.into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
            Err(err) => {
                tracing::warn!(%err, "starting timeout list failed");
                continue;
            }
        };
        for id in expired {
            let lock = instance_lifecycle_mutex(&state, id.as_str()).await;
            let _guard = lock.lock().await;
            let Ok(rec) = state.store.get_instance(&id).await else {
                clear_starting(&state, &id).await;
                continue;
            };
            if rec.response.status != InstanceStatus::Starting {
                clear_starting(&state, &id).await;
                continue;
            }
            if let Some(node_id) = rec.response.node_id.as_deref() {
                let command_id = new_command_id();
                state
                    .node_commands
                    .register_dispatch(command_id.clone(), node_id, &id, NodeInstanceIntent::Stop)
                    .await;
                if state.nodes.is_connected(node_id).await {
                    if dispatch_stop_instance(&state, node_id, &id, &command_id)
                        .await
                        .is_ok()
                    {
                        state.node_commands.mark_command_sent(&command_id).await;
                    } else {
                        state.node_commands.note_dispatch_failure(&command_id).await;
                        state
                            .node_commands
                            .requeue_after_dispatch_failure(
                                node_id,
                                super::commands::QueuedIntent {
                                    instance_id: id.clone(),
                                    intent: NodeInstanceIntent::Stop,
                                    command_id,
                                },
                            )
                            .await;
                    }
                } else {
                    state
                        .node_commands
                        .queue_for_offline_host(node_id, &id, NodeInstanceIntent::Stop, command_id)
                        .await;
                }
            }
            tracing::warn!(
                instance_id = %id,
                "starting timeout; stop queued — holding placement until node ack"
            );
        }
    }
}

pub async fn dispatch_start_instance(
    state: &ControllerState,
    node_id: &str,
    instance_id: &InstanceId,
    body: &CreateInstanceRequest,
) -> Result<(), String> {
    if !state.nodes.is_connected(node_id).await {
        return Err(format!("node {node_id} not connected"));
    }
    let cmd = StartInstanceCommand {
        command_id: new_command_id(),
        instance_id: instance_id.as_str().to_string(),
        provider_type: body.provider.provider_type.clone(),
        expose_port: body.network.expose_port,
        artifact_id: body.artifact_id.clone(),
        kernel_artifact_id: body.kernel_artifact_id.clone(),
        resources: body.resources.clone(),
    };
    state
        .nodes
        .send(node_id, &NodeMessage::StartInstance(cmd))
        .await
}

pub async fn dispatch_stop_instance(
    state: &ControllerState,
    node_id: &str,
    instance_id: &InstanceId,
    command_id: &str,
) -> Result<(), String> {
    if !state.nodes.is_connected(node_id).await {
        return Err(format!("node {node_id} not connected"));
    }
    state
        .nodes
        .send(
            node_id,
            &NodeMessage::StopInstance {
                instance_id: instance_id.as_str().to_string(),
                command_id: command_id.to_string(),
            },
        )
        .await
}

pub async fn dispatch_delete_instance(
    state: &ControllerState,
    node_id: &str,
    instance_id: &InstanceId,
    command_id: &str,
) -> Result<(), String> {
    if !state.nodes.is_connected(node_id).await {
        return Err(format!("node {node_id} not connected"));
    }
    state
        .nodes
        .send(
            node_id,
            &NodeMessage::DeleteInstance {
                instance_id: instance_id.as_str().to_string(),
                command_id: command_id.to_string(),
            },
        )
        .await
}

pub async fn replay_queued_node_intents(state: &ControllerState, host_id: &str) {
    let queued = state.node_commands.drain_queued(host_id).await;
    for item in queued {
        state
            .node_commands
            .register_dispatch(
                item.command_id.clone(),
                host_id,
                &item.instance_id,
                item.intent,
            )
            .await;
        let dispatch_ok = match item.intent {
            NodeInstanceIntent::Stop => {
                dispatch_stop_instance(state, host_id, &item.instance_id, &item.command_id).await
            }
            NodeInstanceIntent::Delete => {
                dispatch_delete_instance(state, host_id, &item.instance_id, &item.command_id).await
            }
        };
        if dispatch_ok.is_ok() {
            state
                .node_commands
                .mark_command_sent(&item.command_id)
                .await;
        } else {
            state
                .node_commands
                .note_dispatch_failure(&item.command_id)
                .await;
            state
                .node_commands
                .requeue_after_dispatch_failure(host_id, item)
                .await;
        }
    }
}

pub async fn run_pending_command_retry_loop(state: ControllerState) {
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let retries = state.node_commands.due_retries().await;
        for (host_id, item) in retries {
            if !state.nodes.is_connected(&host_id).await {
                state
                    .node_commands
                    .requeue_after_dispatch_failure(&host_id, item)
                    .await;
                continue;
            }
            let dispatch_ok = match item.intent {
                NodeInstanceIntent::Stop => {
                    dispatch_stop_instance(&state, &host_id, &item.instance_id, &item.command_id)
                        .await
                }
                NodeInstanceIntent::Delete => {
                    dispatch_delete_instance(&state, &host_id, &item.instance_id, &item.command_id)
                        .await
                }
            };
            if dispatch_ok.is_ok() {
                state
                    .node_commands
                    .mark_command_sent(&item.command_id)
                    .await;
            } else {
                state
                    .node_commands
                    .note_dispatch_failure(&item.command_id)
                    .await;
                state
                    .node_commands
                    .requeue_after_dispatch_failure(&host_id, item)
                    .await;
            }
        }
    }
}

pub async fn on_command_ack(
    state: &ControllerState,
    host_id: &str,
    ack: &CommandAck,
) -> Result<(), String> {
    let Some((id, intent)) = state.node_commands.take_on_ack(host_id, ack).await else {
        return Ok(());
    };
    match intent {
        NodeInstanceIntent::Stop => {
            state
                .store
                .stop_instance_row(&id, None)
                .await
                .map_err(|e| e.to_string())?;
        }
        NodeInstanceIntent::Delete => {
            let rec = state
                .store
                .get_instance(&id)
                .await
                .map_err(|e| e.to_string())?;
            let labels = rec.labels.clone();
            state
                .store
                .delete_instance_row(
                    &id,
                    CartonEvent::InstanceDeleted {
                        instance_id: id.clone(),
                        labels,
                        at: Utc::now(),
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

pub async fn apply_instance_status_report(
    state: &ControllerState,
    reporting_host_id: &str,
    report: &InstanceStatusReport,
) -> Result<(), String> {
    let id = InstanceId::parse(&report.instance_id)
        .ok_or_else(|| format!("invalid instance id {}", report.instance_id))?;
    let status = parse_report_status(&report.status)?;
    // Hold the per-instance lock for the whole read-check-write sequence so
    // the status guards below evaluate against current state, not a record
    // read before a concurrent lifecycle transition. Acquired once here;
    // branches below must not re-acquire it (tokio Mutex is not reentrant).
    let lock = instance_lifecycle_mutex(state, id.as_str()).await;
    let _guard = lock.lock().await;
    let rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(|e| e.to_string())?;
    let owner = rec
        .response
        .node_id
        .as_deref()
        .ok_or_else(|| "instance has no owning node".to_string())?;
    if owner != reporting_host_id {
        return Err(format!(
            "status report from {reporting_host_id} for instance owned by {owner}"
        ));
    }

    if status == InstanceStatus::Stopped {
        state
            .store
            .stop_instance_row(&id, None)
            .await
            .map_err(|e| e.to_string())?;
        clear_starting(state, &id).await;
        return Ok(());
    }

    if status == InstanceStatus::Failed {
        if rec.response.status == InstanceStatus::Stopped {
            return Err("cannot fail a stopped instance".into());
        }
        if rec.response.status == InstanceStatus::Ready {
            return Err(format!(
                "refusing failed report for already-running instance {}",
                report.instance_id
            ));
        }
        if rec.response.status == InstanceStatus::Failed {
            // A lost acknowledgement may replay an already committed failure.
            // Do not replace its diagnostic or append another outbox event.
            state
                .store
                .release_instance_placement(&id)
                .await
                .map_err(|e| e.to_string())?;
            clear_starting(state, &id).await;
            return Ok(());
        }
        let failure = report
            .failure
            .unwrap_or_else(|| {
                InstanceFailure::new(
                    InstanceFailureStage::Unknown,
                    InstanceFailureReason::Unknown,
                )
            })
            .bounded_details();
        let mut resp = rec.response;
        resp.status = InstanceStatus::Failed;
        resp.endpoints = report.endpoints.clone();
        resp.provider_job_id = report.provider_job_id.clone();
        state
            .store
            .replace_instance_guarded(
                InstanceWriteGuard::ReportFailed,
                InstanceRecord::new(resp),
                Some(CartonEvent::InstanceFailed {
                    instance_id: id.clone(),
                    failure,
                    at: Utc::now(),
                }),
            )
            .await
            .map_err(|e| e.to_string())?;
        state
            .store
            .release_instance_placement(&id)
            .await
            .map_err(|e| e.to_string())?;
        clear_starting(state, &id).await;
        return Ok(());
    }

    if status == InstanceStatus::Ready {
        if matches!(
            rec.response.status,
            InstanceStatus::Failed | InstanceStatus::Stopped
        ) {
            return Err(format!(
                "cannot mark {} ready from status {:?} without a new placement",
                report.instance_id, rec.response.status
            ));
        }
        let prev_status = rec.response.status.clone();
        let mut resp = rec.response;
        resp.endpoints = report.endpoints.clone();
        resp.provider_job_id = report.provider_job_id.clone();
        resp.status = InstanceStatus::Ready;
        let event = if prev_status != InstanceStatus::Ready {
            Some(CartonEvent::InstanceReady {
                instance_id: id.clone(),
                endpoints: report.endpoints.clone(),
                labels: resp.labels.clone(),
                at: Utc::now(),
            })
        } else {
            None
        };
        state
            .store
            .replace_instance_guarded(
                InstanceWriteGuard::ReportReady,
                InstanceRecord::new(resp),
                event,
            )
            .await
            .map_err(|e| e.to_string())?;
        clear_starting(state, &id).await;
        return Ok(());
    }

    if matches!(
        rec.response.status,
        InstanceStatus::Failed | InstanceStatus::Stopped
    ) {
        return Err(format!(
            "refusing {:?} report for terminal instance {}",
            status, report.instance_id
        ));
    }

    let mut resp = rec.response;
    resp.endpoints = report.endpoints.clone();
    resp.provider_job_id = report.provider_job_id.clone();
    resp.status = status;
    state
        .store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord::new(resp),
            None,
        )
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn parse_report_status(raw: &str) -> Result<InstanceStatus, String> {
    match raw {
        "pending" => Ok(InstanceStatus::Pending),
        "scheduling" => Ok(InstanceStatus::Scheduling),
        "starting" => Ok(InstanceStatus::Starting),
        "ready" => Ok(InstanceStatus::Ready),
        "failed" => Ok(InstanceStatus::Failed),
        "stopped" => Ok(InstanceStatus::Stopped),
        other => Err(format!("unknown instance status report: {other}")),
    }
}

pub(crate) fn new_node_command_tracker(
    store: carton_store::SharedStore,
) -> Arc<NodeCommandTracker> {
    Arc::new(NodeCommandTracker::new(store))
}

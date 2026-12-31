use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_node_protocol::{CommandAck, InstanceStatusReport, NodeMessage, StartInstanceCommand};
use carton_store::{InstanceRecord, InstanceWriteGuard};
use carton_wire::{CreateInstanceRequest, InstanceResponse, InstanceStatus};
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

pub async fn mark_starting(tracker: &StartingTracker, id: &InstanceId) {
    tracker
        .write()
        .await
        .insert(id.as_str().to_string(), Utc::now());
}

pub async fn clear_starting(tracker: &StartingTracker, id: &InstanceId) {
    tracker.write().await.remove(id.as_str());
}

pub async fn run_starting_timeout_watchdog(state: ControllerState) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let expired: Vec<InstanceId> = {
            let guard = state.instance_starting_since.read().await;
            let now = Utc::now();
            guard
                .iter()
                .filter(|(_, since)| {
                    (now - **since).to_std().unwrap_or(Duration::ZERO) > STARTING_TIMEOUT
                })
                .filter_map(|(id, _)| InstanceId::parse(id))
                .collect()
        };
        for id in expired {
            let Ok(rec) = state.store.get_instance(&id).await else {
                continue;
            };
            if rec.response.status != InstanceStatus::Starting {
                clear_starting(&state.instance_starting_since, &id).await;
                continue;
            }
            tracing::warn!(instance_id = %id, "starting timeout; failing instance");
            let mut failed = rec.response;
            failed.status = InstanceStatus::Failed;
            let _ = state
                .store
                .replace_instance_guarded(
                    InstanceWriteGuard::NotStopped,
                    InstanceRecord::new(failed),
                    None,
                )
                .await;
            let _ = state.store.release_instance_placement(&id).await;
            clear_starting(&state.instance_starting_since, &id).await;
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
        let _ = match item.intent {
            NodeInstanceIntent::Stop => {
                state
                    .node_commands
                    .register_dispatch(
                        item.command_id.clone(),
                        host_id,
                        &item.instance_id,
                        NodeInstanceIntent::Stop,
                    )
                    .await;
                dispatch_stop_instance(state, host_id, &item.instance_id, &item.command_id).await
            }
            NodeInstanceIntent::Delete => {
                state
                    .node_commands
                    .register_dispatch(
                        item.command_id.clone(),
                        host_id,
                        &item.instance_id,
                        NodeInstanceIntent::Delete,
                    )
                    .await;
                dispatch_delete_instance(state, host_id, &item.instance_id, &item.command_id).await
            }
        };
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
    if !ack.ok {
        tracing::warn!(instance_id = %id, ?intent, "node command failed");
        return Ok(());
    }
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
        clear_starting(&state.instance_starting_since, &id).await;
        return Ok(());
    }

    if status == InstanceStatus::Failed {
        if rec.response.status == InstanceStatus::Stopped {
            return Err("cannot fail a stopped instance".into());
        }
        let mut resp = rec.response;
        resp.status = InstanceStatus::Failed;
        resp.endpoints = report.endpoints.clone();
        resp.provider_job_id = report.provider_job_id.clone();
        state
            .store
            .replace_instance_guarded(
                InstanceWriteGuard::NotStopped,
                InstanceRecord::new(resp),
                None,
            )
            .await
            .map_err(|e| e.to_string())?;
        let _ = state.store.release_instance_placement(&id).await;
        clear_starting(&state.instance_starting_since, &id).await;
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
        if !matches!(
            rec.response.status,
            InstanceStatus::Starting
                | InstanceStatus::Scheduling
                | InstanceStatus::Pending
                | InstanceStatus::Ready
        ) {
            return Err(format!(
                "unexpected ready transition from {:?}",
                rec.response.status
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
                InstanceWriteGuard::NotStopped,
                InstanceRecord::new(resp),
                event,
            )
            .await
            .map_err(|e| e.to_string())?;
        clear_starting(&state.instance_starting_since, &id).await;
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

pub(crate) fn new_node_command_tracker() -> Arc<NodeCommandTracker> {
    Arc::new(NodeCommandTracker::default())
}

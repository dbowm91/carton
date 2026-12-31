use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_node_protocol::{NodeMessage, StartInstanceCommand};
use carton_store::{InstanceRecord, InstanceWriteGuard};
use carton_wire::{CreateInstanceRequest, InstanceResponse, InstanceStatus};
use chrono::Utc;

use crate::state::ControllerState;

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
) -> Result<(), String> {
    if !state.nodes.is_connected(node_id).await {
        return Ok(());
    }
    state
        .nodes
        .send(
            node_id,
            &NodeMessage::StopInstance {
                instance_id: instance_id.as_str().to_string(),
                command_id: new_command_id(),
            },
        )
        .await
}

pub async fn dispatch_delete_instance(
    state: &ControllerState,
    node_id: &str,
    instance_id: &InstanceId,
) -> Result<(), String> {
    if !state.nodes.is_connected(node_id).await {
        return Ok(());
    }
    state
        .nodes
        .send(
            node_id,
            &NodeMessage::DeleteInstance {
                instance_id: instance_id.as_str().to_string(),
                command_id: new_command_id(),
            },
        )
        .await
}

pub async fn apply_instance_status_report(
    state: &ControllerState,
    report: &carton_node_protocol::InstanceStatusReport,
) -> Result<(), String> {
    let id = InstanceId::parse(&report.instance_id)
        .ok_or_else(|| format!("invalid instance id {}", report.instance_id))?;
    let status = parse_report_status(&report.status)?;
    let rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(|e| e.to_string())?;
    let mut resp = rec.response;
    resp.endpoints = report.endpoints.clone();
    resp.provider_job_id = report.provider_job_id.clone();
    resp.status = status.clone();
    if status == InstanceStatus::Failed {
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
        return Ok(());
    }
    if status == InstanceStatus::Ready {
        let event = CartonEvent::InstanceReady {
            instance_id: id.clone(),
            endpoints: report.endpoints.clone(),
            labels: resp.labels.clone(),
            at: Utc::now(),
        };
        state
            .store
            .replace_instance_guarded(
                InstanceWriteGuard::NotStopped,
                InstanceRecord::new(resp),
                Some(event),
            )
            .await
            .map_err(|e| e.to_string())?;
        return Ok(());
    }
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

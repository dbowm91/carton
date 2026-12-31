use std::collections::HashSet;

use carton_scheduler::{place_instance, PlacementError, SchedulerNode};
use carton_wire::{CreateInstanceRequest, InstanceStatus};

use crate::traits::{InstanceRecord, NodeRecord, StoreError, INSTANCE_DELETED_LABEL};
use crate::{PLACEMENT_MEM_MB_LABEL, PLACEMENT_VCPU_LABEL};

pub(crate) fn active_tenant_instance_count(
    instances: impl Iterator<Item = InstanceRecord>,
    tenant: &str,
) -> u32 {
    instances
        .filter(|r| {
            r.0.tenant == tenant
                && r.0.labels.get(INSTANCE_DELETED_LABEL) != Some(&"true".into())
                && !matches!(r.0.status, InstanceStatus::Failed | InstanceStatus::Stopped)
        })
        .count() as u32
}

pub(crate) fn scheduler_nodes(
    nodes: &[NodeRecord],
    connected: &HashSet<&str>,
) -> Vec<SchedulerNode> {
    nodes
        .iter()
        .map(|n| SchedulerNode {
            host_id: n.host_id.clone(),
            kvm: n.kvm,
            vcpu_free: n.vcpu_free.saturating_sub(n.vcpu_reserved),
            mem_mb_free: n.mem_mb_free.saturating_sub(n.mem_mb_reserved),
            schedulable: n.schedulable,
            connected: connected.contains(n.host_id.as_str()),
        })
        .collect()
}

pub(crate) fn pick_node_id(
    body: &CreateInstanceRequest,
    connected: &[String],
    process_local_fallback: bool,
    nodes: &[NodeRecord],
) -> Result<String, StoreError> {
    let connected: HashSet<&str> = connected.iter().map(String::as_str).collect();
    let schedulable_connected = nodes
        .iter()
        .any(|n| n.schedulable && connected.contains(n.host_id.as_str()));
    let sched = scheduler_nodes(nodes, &connected);
    match place_instance(body, &sched) {
        Ok(d) => Ok(d.node_id),
        Err(PlacementError::PreferredNodeUnavailable(_)) => {
            Err(StoreError::Conflict("preferred node unavailable".into()))
        }
        Err(PlacementError::NoEligibleNode) if process_local_fallback && !schedulable_connected => {
            Ok("process-local".into())
        }
        Err(PlacementError::NoEligibleNode) => Err(StoreError::Conflict("no eligible node".into())),
    }
}

pub(crate) fn placement_needs(body: &CreateInstanceRequest) -> (u32, u32) {
    let vcpu = body.resources.vcpu.max(1);
    let mem = body.resources.memory_mb.max(512);
    (vcpu, mem)
}

pub(crate) fn reserve_on_node(
    node: &mut NodeRecord,
    vcpu_need: u32,
    mem_need: u32,
) -> Result<(), StoreError> {
    let vcpu_avail = node.vcpu_free.saturating_sub(node.vcpu_reserved);
    let mem_avail = node.mem_mb_free.saturating_sub(node.mem_mb_reserved);
    if vcpu_avail < vcpu_need || mem_avail < mem_need {
        return Err(StoreError::Conflict("node capacity exhausted".into()));
    }
    node.vcpu_reserved = node.vcpu_reserved.saturating_add(vcpu_need);
    node.mem_mb_reserved = node.mem_mb_reserved.saturating_add(mem_need);
    node.instances_running = node.instances_running.saturating_add(1);
    Ok(())
}

pub(crate) fn stamp_placement_labels(instance: &mut InstanceRecord, vcpu: u32, mem_mb: u32) {
    instance
        .0
        .labels
        .insert(PLACEMENT_VCPU_LABEL.into(), vcpu.to_string());
    instance
        .0
        .labels
        .insert(PLACEMENT_MEM_MB_LABEL.into(), mem_mb.to_string());
}

pub(crate) fn release_from_labels(
    nodes: &mut std::collections::HashMap<String, NodeRecord>,
    node_id: &str,
    labels: &std::collections::BTreeMap<String, String>,
) {
    if node_id == "process-local" {
        return;
    }
    let Some(vcpu_s) = labels.get(PLACEMENT_VCPU_LABEL) else {
        return;
    };
    let Some(mem_s) = labels.get(PLACEMENT_MEM_MB_LABEL) else {
        return;
    };
    let Ok(vcpu) = vcpu_s.parse::<u32>() else {
        return;
    };
    let Ok(mem) = mem_s.parse::<u32>() else {
        return;
    };
    if let Some(node) = nodes.get_mut(node_id) {
        node.vcpu_reserved = node.vcpu_reserved.saturating_sub(vcpu);
        node.mem_mb_reserved = node.mem_mb_reserved.saturating_sub(mem);
        node.instances_running = node.instances_running.saturating_sub(1);
    }
}

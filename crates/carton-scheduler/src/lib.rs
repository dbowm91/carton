use carton_wire::CreateInstanceRequest;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerNode {
    pub host_id: String,
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    pub schedulable: bool,
    pub connected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementDecision {
    pub node_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlacementError {
    #[error("no eligible node for placement")]
    NoEligibleNode,
    #[error("preferred node {0} is unavailable or lacks capacity")]
    PreferredNodeUnavailable(String),
}

/// Bin-pack onto schedulable, connected nodes with enough free vCPU and memory.
/// `local-firecracker` requires `kvm`; other providers do not.
pub fn place_instance(
    req: &CreateInstanceRequest,
    nodes: &[SchedulerNode],
) -> Result<PlacementDecision, PlacementError> {
    let needs_kvm = req.provider.provider_type == "local-firecracker";
    let vcpu_need = req.resources.vcpu.max(1);
    let mem_need = req.resources.memory_mb.max(512);

    let preferred = req
        .provider
        .preferences
        .get("node")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    let mut eligible: Vec<&SchedulerNode> = nodes
        .iter()
        .filter(|n| node_fits(n, needs_kvm, vcpu_need, mem_need))
        .collect();

    if let Some(ref want) = preferred {
        if let Some(n) = eligible.iter().find(|n| n.host_id == *want) {
            return Ok(PlacementDecision {
                node_id: n.host_id.clone(),
            });
        }
        return Err(PlacementError::PreferredNodeUnavailable(want.clone()));
    }

    if eligible.is_empty() {
        return Err(PlacementError::NoEligibleNode);
    }

    eligible.sort_by(|a, b| {
        a.mem_mb_free
            .cmp(&b.mem_mb_free)
            .then_with(|| a.vcpu_free.cmp(&b.vcpu_free))
    });

    Ok(PlacementDecision {
        node_id: eligible[0].host_id.clone(),
    })
}

fn node_fits(node: &SchedulerNode, needs_kvm: bool, vcpu_need: u32, mem_need: u32) -> bool {
    node.schedulable
        && node.connected
        && node.vcpu_free >= vcpu_need
        && node.mem_mb_free >= mem_need
        && (!needs_kvm || node.kvm)
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_wire::{InstanceResources, ProviderRef};

    fn node(
        host_id: &str,
        kvm: bool,
        vcpu: u32,
        mem: u32,
        schedulable: bool,
        connected: bool,
    ) -> SchedulerNode {
        SchedulerNode {
            host_id: host_id.into(),
            kvm,
            vcpu_free: vcpu,
            mem_mb_free: mem,
            schedulable,
            connected,
        }
    }

    fn req(
        provider_type: &str,
        vcpu: u32,
        mem: u32,
        prefs: serde_json::Value,
    ) -> CreateInstanceRequest {
        CreateInstanceRequest {
            name: "x".into(),
            tenant: "t".into(),
            artifact_id: "art".into(),
            kernel_artifact_id: String::new(),
            resources: InstanceResources {
                vcpu,
                memory_mb: mem,
            },
            network: Default::default(),
            env: Default::default(),
            provider: ProviderRef {
                provider_type: provider_type.into(),
                preferences: prefs,
            },
            labels: Default::default(),
        }
    }

    #[test]
    fn honors_preferred_eligible_node() {
        let nodes = vec![
            node("a", true, 8, 16384, true, true),
            node("origin-7", true, 8, 16384, true, true),
        ];
        let r = req(
            "local-firecracker",
            2,
            2048,
            serde_json::json!({ "node": "origin-7" }),
        );
        assert_eq!(place_instance(&r, &nodes).unwrap().node_id, "origin-7");
    }

    #[test]
    fn preferred_but_missing_returns_error() {
        let nodes = vec![node("a", true, 8, 16384, true, true)];
        let r = req(
            "local-firecracker",
            2,
            2048,
            serde_json::json!({ "node": "origin-7" }),
        );
        assert!(matches!(
            place_instance(&r, &nodes),
            Err(PlacementError::PreferredNodeUnavailable(_))
        ));
    }

    #[test]
    fn firecracker_requires_kvm() {
        let nodes = vec![node("no-kvm", false, 8, 16384, true, true)];
        let r = req("local-firecracker", 2, 2048, serde_json::Value::Null);
        assert!(matches!(
            place_instance(&r, &nodes),
            Err(PlacementError::NoEligibleNode)
        ));
    }

    #[test]
    fn skips_unschedulable_and_disconnected() {
        let nodes = vec![
            node("off", true, 8, 16384, false, true),
            node("away", true, 8, 16384, true, false),
            node("ok", true, 4, 8192, true, true),
        ];
        let r = req("process-local", 2, 2048, serde_json::Value::Null);
        assert_eq!(place_instance(&r, &nodes).unwrap().node_id, "ok");
    }

    #[test]
    fn bin_packs_tightest_mem_fit() {
        let nodes = vec![
            node("large", true, 16, 32_768, true, true),
            node("tight", true, 8, 4096, true, true),
        ];
        let r = req("local-firecracker", 2, 2048, serde_json::Value::Null);
        assert_eq!(place_instance(&r, &nodes).unwrap().node_id, "tight");
    }
}

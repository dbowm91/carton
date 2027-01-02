use serde::{Deserialize, Serialize};

use carton_wire::{Endpoint, InstanceFailure, InstanceResources};

/// JSON envelope on the node ↔ controller WebSocket (`type` discriminator).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NodeMessage {
    Register(RegisterNode),
    RegisterAck {
        ok: bool,
        error: Option<String>,
    },
    Heartbeat(NodeHeartbeat),
    HeartbeatAck,
    StartInstance(StartInstanceCommand),
    StopInstance {
        instance_id: String,
        command_id: String,
    },
    DeleteInstance {
        instance_id: String,
        command_id: String,
    },
    InstanceStatusReport(InstanceStatusReport),
    InstanceStatusReportAck {
        report_id: String,
    },
    CommandAck(CommandAck),
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterNode {
    pub host_id: String,
    pub token: String,
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    pub instances_running: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    pub instances_running: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartInstanceCommand {
    pub command_id: String,
    pub instance_id: String,
    pub provider_type: String,
    pub expose_port: u16,
    /// Rootfs artifact id (`art_…`).
    pub artifact_id: String,
    #[serde(default)]
    pub kernel_artifact_id: String,
    #[serde(default)]
    pub resources: InstanceResources,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceStatusReport {
    /// Correlates with `InstanceStatusReportAck` from the controller.
    #[serde(default)]
    pub report_id: String,
    pub instance_id: String,
    pub status: String,
    pub endpoints: Vec<Endpoint>,
    pub provider_job_id: Option<String>,
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<InstanceFailure>,
    /// `vm_exit` for provider exit polling reports; omit for normal lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandAck {
    pub command_id: String,
    pub ok: bool,
    pub error: Option<String>,
}

pub fn parse_message(text: &str) -> Result<NodeMessage, serde_json::Error> {
    serde_json::from_str(text)
}

pub fn encode_message(msg: &NodeMessage) -> Result<String, serde_json::Error> {
    serde_json::to_string(msg)
}

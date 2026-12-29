use serde::{Deserialize, Serialize};

use carton_wire::Endpoint;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub host_id: String,
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    pub instances_running: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartInstanceCommand {
    pub instance_id: String,
    pub provider_type: String,
    pub expose_port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartInstanceResult {
    pub endpoints: Vec<Endpoint>,
}

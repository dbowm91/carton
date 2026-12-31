use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrollNodeRequest {
    pub host_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrollNodeResponse {
    pub host_id: String,
    /// Returned once at enrollment or rotation; not stored in plaintext.
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStatusResponse {
    pub host_id: String,
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    pub instances_running: u32,
    pub schedulable: bool,
    pub connected: bool,
    pub last_seen: DateTime<Utc>,
}

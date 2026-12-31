use serde::{Deserialize, Serialize};

use crate::ConfigError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    #[serde(default = "default_host_id")]
    pub host_id: String,
    #[serde(default)]
    pub controller: ControllerReachSection,
    #[serde(default)]
    pub provider: NodeProviderSection,
    #[serde(default)]
    pub network: NodeNetworkSection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControllerReachSection {
    #[serde(default = "default_controller_url")]
    pub url: String,
    #[serde(default = "default_node_token_env")]
    pub node_token_env: String,
    /// Allow `ws://` to controller when URL is not loopback (dev only).
    #[serde(default)]
    pub allow_insecure_ws: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeProviderSection {
    #[serde(default = "default_firecracker_socket")]
    pub firecracker_socket: String,
    #[serde(default = "default_require_kvm")]
    pub require_kvm: bool,
    #[serde(default = "default_true")]
    pub use_jailer: bool,
    #[serde(default = "default_false")]
    pub plain_firecracker: bool,
    #[serde(default = "default_firecracker_bin")]
    pub firecracker_bin: String,
    #[serde(default = "default_jailer_bin")]
    pub jailer_bin: String,
    #[serde(default = "default_jailer_chroot")]
    pub jailer_chroot_base: String,
    #[serde(default)]
    pub jailer_uid: u32,
    #[serde(default = "default_jailer_gid")]
    pub jailer_gid: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeNetworkSection {
    #[serde(default = "default_bridge")]
    pub bridge_name: String,
    #[serde(default = "default_artifact_cache")]
    pub artifact_cache_dir: String,
    #[serde(default = "default_overlay")]
    pub overlay_cidr: String,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            host_id: default_host_id(),
            controller: ControllerReachSection::default(),
            provider: NodeProviderSection::default(),
            network: NodeNetworkSection::default(),
        }
    }
}

impl Default for ControllerReachSection {
    fn default() -> Self {
        Self {
            url: default_controller_url(),
            node_token_env: default_node_token_env(),
            allow_insecure_ws: false,
        }
    }
}

impl Default for NodeProviderSection {
    fn default() -> Self {
        Self {
            firecracker_socket: default_firecracker_socket(),
            require_kvm: default_require_kvm(),
            use_jailer: default_true(),
            plain_firecracker: default_false(),
            firecracker_bin: default_firecracker_bin(),
            jailer_bin: default_jailer_bin(),
            jailer_chroot_base: default_jailer_chroot(),
            jailer_uid: 0,
            jailer_gid: default_jailer_gid(),
        }
    }
}

impl Default for NodeNetworkSection {
    fn default() -> Self {
        Self {
            bridge_name: default_bridge(),
            artifact_cache_dir: default_artifact_cache(),
            overlay_cidr: default_overlay(),
        }
    }
}

impl NodeConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.host_id.is_empty() {
            return Err(ConfigError::Validation("host_id must be set".into()));
        }
        Ok(())
    }
}

fn default_host_id() -> String {
    "origin-1".to_string()
}
fn default_controller_url() -> String {
    "http://127.0.0.1:7443".to_string()
}
fn default_node_token_env() -> String {
    "CARTON_NODE_TOKEN".to_string()
}
fn default_firecracker_socket() -> String {
    "/run/firecracker.socket".to_string()
}
fn default_require_kvm() -> bool {
    true
}
fn default_bridge() -> String {
    "carton0".to_string()
}
fn default_artifact_cache() -> String {
    "/var/lib/carton/artifacts".to_string()
}
fn default_overlay() -> String {
    "10.42.0.0/16".to_string()
}
fn default_true() -> bool {
    true
}
fn default_false() -> bool {
    false
}
fn default_firecracker_bin() -> String {
    "/usr/bin/firecracker".to_string()
}
fn default_jailer_bin() -> String {
    "/usr/bin/jailer".to_string()
}
fn default_jailer_chroot() -> String {
    "/srv/jailer".to_string()
}
fn default_jailer_gid() -> u32 {
    1000
}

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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeProviderSection {
    #[serde(default = "default_firecracker_socket")]
    pub firecracker_socket: String,
    #[serde(default = "default_require_kvm")]
    pub require_kvm: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeNetworkSection {
    #[serde(default = "default_bridge")]
    pub bridge_name: String,
    #[serde(default = "default_artifact_cache")]
    pub artifact_cache_dir: String,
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
        }
    }
}

impl Default for NodeProviderSection {
    fn default() -> Self {
        Self {
            firecracker_socket: default_firecracker_socket(),
            require_kvm: default_require_kvm(),
        }
    }
}

impl Default for NodeNetworkSection {
    fn default() -> Self {
        Self {
            bridge_name: default_bridge(),
            artifact_cache_dir: default_artifact_cache(),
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

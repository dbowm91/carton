use std::path::PathBuf;

use carton_wire::{InstanceResources, ProviderRef};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderRefKind {
    LocalFirecracker,
    ProcessLocal,
    Unknown,
}

impl ProviderRefKind {
    pub fn parse(provider_type: &str) -> Self {
        match provider_type {
            "local-firecracker" => Self::LocalFirecracker,
            "process-local" => Self::ProcessLocal,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootArtifactPaths {
    pub kernel: PathBuf,
    pub rootfs: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateContext {
    pub tenant: String,
    pub name: String,
    /// Stable id for logging and VM naming (instance id string).
    pub instance_id: String,
    pub provider: ProviderRef,
    pub expose_port: u16,
    #[serde(default)]
    pub resources: InstanceResources,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot: Option<BootArtifactPaths>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementHint {
    pub node_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProviderJobId(pub String);

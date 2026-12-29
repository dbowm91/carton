use carton_wire::ProviderRef;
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
pub struct CreateContext {
    pub tenant: String,
    pub name: String,
    pub provider: ProviderRef,
    pub expose_port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementHint {
    pub node_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProviderJobId(pub String);

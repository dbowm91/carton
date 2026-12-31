use std::collections::BTreeMap;

use carton_core::InstanceId;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::{Endpoint, HealthProbe, ProviderRef};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InstanceStatus {
    Pending,
    Scheduling,
    Starting,
    Ready,
    Failed,
    Stopped,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct InstanceResources {
    pub vcpu: u32,
    pub memory_mb: u32,
}

impl Default for InstanceResources {
    fn default() -> Self {
        default_resources()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateInstanceRequest {
    pub name: String,
    pub tenant: String,
    /// Rootfs artifact id (`RootfsSnapshot`).
    pub artifact_id: String,
    /// Pinned kernel artifact id (`GuestKernel`); required for `local-firecracker`.
    #[serde(default)]
    pub kernel_artifact_id: String,
    #[serde(default = "default_resources")]
    pub resources: InstanceResources,
    #[serde(default)]
    pub network: InstanceNetwork,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub provider: ProviderRef,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct InstanceNetwork {
    #[serde(default = "default_expose_port")]
    pub expose_port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PatchInstanceRequest {
    pub live: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BinderApplyFailedRequest {
    #[schema(value_type = String)]
    pub instance_id: InstanceId,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct InstanceResponse {
    #[schema(value_type = String)]
    pub id: InstanceId,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tenant: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub status: InstanceStatus,
    #[serde(default)]
    pub live: bool,
    #[serde(default)]
    pub endpoints: Vec<Endpoint>,
    #[serde(default)]
    pub health: Option<HealthProbe>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Provider job id for stop/delete teardown (microVM processes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_job_id: Option<String>,
}

fn default_expose_port() -> u16 {
    8080
}

fn default_resources() -> InstanceResources {
    InstanceResources {
        vcpu: 1,
        memory_mb: 512,
    }
}

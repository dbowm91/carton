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

/// Node-reported, closed vocabulary for an instance start failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InstanceFailureStage {
    NodeCredential,
    ArtifactResolution,
    StartCancelled,
    ProviderLookup,
    ProviderValidation,
    ProviderCreate,
    ProviderWorker,
    VmOwnership,
    BootCopy,
    TapValidation,
    NatSetup,
    IpAllocation,
    LeaseBinding,
    TapCreate,
    TapConfigure,
    Launcher,
    ApiSocketWait,
    MachineConfig,
    BootSource,
    RootfsAttach,
    NetworkAttach,
    VmStart,
    VmExit,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InstanceFailureReason {
    InvalidInput,
    Unavailable,
    Unsupported,
    Cancelled,
    OperationFailed,
    Timeout,
    ProcessExited,
    #[serde(other)]
    Unknown,
}

/// No arbitrary error strings, paths, or subprocess output cross this boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InstanceFailure {
    pub stage: InstanceFailureStage,
    pub reason: InstanceFailureReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<u8>,
    #[serde(default)]
    pub rollback_incomplete: bool,
}

impl InstanceFailure {
    pub fn new(stage: InstanceFailureStage, reason: InstanceFailureReason) -> Self {
        Self {
            stage,
            reason,
            exit_code: None,
            signal: None,
            rollback_incomplete: false,
        }
    }

    pub fn bounded_details(mut self) -> Self {
        if self.stage != InstanceFailureStage::ApiSocketWait
            || self.reason != InstanceFailureReason::ProcessExited
            || (self.exit_code.is_some() && self.signal.is_some())
        {
            self.exit_code = None;
            self.signal = None;
        }
        self.signal = self.signal.filter(|signal| (1..=64).contains(signal));
        self
    }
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

use std::collections::BTreeMap;

use carton_core::SessionId;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::{Endpoint, InstanceResources, ProviderRef};

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Pending,
    Live,
    Expired,
    Deleted,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateSessionRequest {
    pub tenant: String,
    pub repo_url: String,
    #[serde(default)]
    pub base_branch: String,
    #[serde(default)]
    pub resources: InstanceResources,
    pub provider: ProviderRef,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_seconds: u32,
    #[serde(default = "default_max_duration")]
    pub max_duration_seconds: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SessionResponse {
    #[schema(value_type = String)]
    pub id: SessionId,
    pub status: SessionStatus,
    #[serde(default)]
    pub live: bool,
    #[serde(default)]
    pub endpoints: Vec<Endpoint>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

fn default_idle_timeout() -> u32 {
    900
}
fn default_max_duration() -> u32 {
    86_400
}

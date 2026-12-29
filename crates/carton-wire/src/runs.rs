use carton_core::RunId;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::{Endpoint, ProviderRef};

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateRunRequest {
    pub artifact_id: String,
    #[serde(default = "default_handler")]
    pub handler: String,
    #[serde(default = "default_timeout")]
    pub timeout_seconds: u32,
    pub provider: ProviderRef,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RunResponse {
    #[schema(value_type = String)]
    pub id: RunId,
    pub status: RunStatus,
    #[serde(default)]
    pub endpoints: Vec<Endpoint>,
    #[serde(default)]
    pub exit_code: Option<i32>,
}

fn default_handler() -> String {
    "http".to_string()
}
fn default_timeout() -> u32 {
    60
}

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Endpoint {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub url: String,
    pub scope: EndpointScope,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EndpointScope {
    Internal,
    Public,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct HealthProbe {
    #[serde(default = "default_health_path")]
    pub path: String,
    #[serde(default = "default_health_interval")]
    pub interval_seconds: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ProviderRef {
    #[serde(rename = "type")]
    pub provider_type: String,
    #[serde(default)]
    pub preferences: serde_json::Value,
}

fn default_health_path() -> String {
    "/health".to_string()
}
fn default_health_interval() -> u32 {
    10
}

use serde::{Deserialize, Serialize};

use crate::runtime::RuntimeSection;
use crate::ConfigError;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ControllerConfig {
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub node_ws: NodeWsSection,
    #[serde(default)]
    pub store: StoreSection,
    #[serde(default)]
    pub events: EventsSection,
    #[serde(default)]
    pub policy: PolicySection,
    #[serde(default)]
    pub scheduler: SchedulerSection,
    #[serde(default)]
    pub runtime: RuntimeSection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerSection {
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default = "default_api_key_env")]
    pub api_key_env: String,
    #[serde(default = "default_binder_api_key_env")]
    pub binder_api_key_env: String,
    /// When false, missing API key env is a startup error (no `dev-key` fallback).
    #[serde(default)]
    pub allow_dev_api_key_fallback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreSection {
    #[serde(default = "default_postgres")]
    pub backend: String,
    /// Legacy sqlite path field (unused when `backend = "postgres"`).
    #[serde(default = "default_store_path")]
    pub path: String,
    #[serde(default = "default_database_url_env")]
    pub database_url_env: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicySection {
    #[serde(default = "default_true")]
    pub untrusted_code_requires_microvm: bool,
    #[serde(default = "default_max_instances")]
    pub max_instances_per_tenant: u32,
    #[serde(default)]
    pub allow_process_local: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulerSection {
    #[serde(default = "default_overlay")]
    pub overlay_cidr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeWsSection {
    #[serde(default = "default_max_unauthenticated_ws")]
    pub max_unauthenticated: usize,
    #[serde(default = "default_register_timeout")]
    pub register_timeout_secs: u64,
    #[serde(default = "default_max_ws_message")]
    pub max_message_bytes: usize,
    #[serde(default = "default_heartbeat_timeout")]
    pub node_heartbeat_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventsSection {
    /// Drop oldest outbox rows when age exceeds this many hours.
    #[serde(default = "default_retention_hours")]
    pub retention_hours: u32,
    /// Drop oldest rows when the outbox exceeds this count.
    #[serde(default = "default_retention_max")]
    pub retention_max: usize,
}

impl Default for NodeWsSection {
    fn default() -> Self {
        Self {
            max_unauthenticated: default_max_unauthenticated_ws(),
            register_timeout_secs: default_register_timeout(),
            max_message_bytes: default_max_ws_message(),
            node_heartbeat_timeout_secs: default_heartbeat_timeout(),
        }
    }
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            api_key_env: default_api_key_env(),
            binder_api_key_env: default_binder_api_key_env(),
            allow_dev_api_key_fallback: false,
        }
    }
}

impl Default for EventsSection {
    fn default() -> Self {
        Self {
            retention_hours: default_retention_hours(),
            retention_max: default_retention_max(),
        }
    }
}

impl Default for StoreSection {
    fn default() -> Self {
        Self {
            backend: default_postgres(),
            path: default_store_path(),
            database_url_env: default_database_url_env(),
        }
    }
}

impl Default for PolicySection {
    fn default() -> Self {
        Self {
            untrusted_code_requires_microvm: true,
            max_instances_per_tenant: default_max_instances(),
            allow_process_local: false,
        }
    }
}

impl Default for SchedulerSection {
    fn default() -> Self {
        Self {
            overlay_cidr: default_overlay(),
        }
    }
}

impl ControllerConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        match self.store.backend.as_str() {
            "postgres" | "memory" => Ok(()),
            other => Err(ConfigError::Validation(format!(
                "unsupported store backend {other} (use postgres or memory)"
            ))),
        }
    }
}

fn default_listen() -> String {
    "127.0.0.1:7443".to_string()
}
fn default_api_key_env() -> String {
    "CARTON_CONTROLLER_KEY".to_string()
}
fn default_binder_api_key_env() -> String {
    "CARTON_BINDER_KEY".to_string()
}
fn default_retention_hours() -> u32 {
    24
}
fn default_retention_max() -> usize {
    10_000
}
fn default_postgres() -> String {
    "postgres".to_string()
}
fn default_store_path() -> String {
    "/var/lib/carton/controller.db".to_string()
}
fn default_database_url_env() -> String {
    "CARTON_DATABASE_URL".to_string()
}
fn default_true() -> bool {
    true
}
fn default_max_instances() -> u32 {
    20
}
fn default_overlay() -> String {
    "10.42.0.0/16".to_string()
}
fn default_max_unauthenticated_ws() -> usize {
    64
}
fn default_register_timeout() -> u64 {
    15
}
fn default_max_ws_message() -> usize {
    65_536
}
fn default_heartbeat_timeout() -> u64 {
    120
}

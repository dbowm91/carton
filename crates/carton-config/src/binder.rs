use serde::{Deserialize, Serialize};

use crate::ConfigError;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BinderConfig {
    #[serde(default)]
    pub synvoid: SynvoidSection,
    #[serde(default)]
    pub carton: CartonReachSection,
    #[serde(default)]
    pub behavior: BehaviorSection,
    #[serde(default)]
    pub fleet: FleetSection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SynvoidSection {
    #[serde(default = "default_admin_url")]
    pub admin_url: String,
    /// When set, the binder applies to every POP admin API (agent sites are local-only in SynVoid).
    #[serde(default)]
    pub admin_urls: Vec<String>,
    #[serde(default = "default_agent_token_env")]
    pub agent_token_env: String,
    #[serde(default = "default_true")]
    pub upstream_allowlist_check: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CartonReachSection {
    #[serde(default = "default_events_url")]
    pub events_url: String,
    #[serde(default = "default_binder_key_env")]
    pub api_key_env: String,
    #[serde(default = "default_binder_auth_key_env")]
    pub binder_api_key_env: String,
    #[serde(default)]
    pub controller_api_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BehaviorSection {
    #[serde(default = "default_site_id_label")]
    pub site_id_from_label: String,
    #[serde(default = "default_domains_label")]
    pub domains_from_label: String,
    #[serde(default = "default_on_apply_failure")]
    pub on_apply_failure: String,
    #[serde(default)]
    pub check_upstream_before_live: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FleetSection {
    #[serde(default)]
    pub multi_worker_rehash: bool,
    /// Deprecated: use `fleet_rehash_argv` (executed without a shell).
    #[serde(default)]
    pub fleet_rehash_command: Option<String>,
    #[serde(default)]
    pub fleet_rehash_argv: Vec<String>,
}

impl Default for SynvoidSection {
    fn default() -> Self {
        Self {
            admin_url: default_admin_url(),
            admin_urls: Vec::new(),
            agent_token_env: default_agent_token_env(),
            upstream_allowlist_check: true,
        }
    }
}

impl Default for CartonReachSection {
    fn default() -> Self {
        Self {
            events_url: default_events_url(),
            api_key_env: default_binder_key_env(),
            binder_api_key_env: default_binder_auth_key_env(),
            controller_api_url: None,
        }
    }
}

impl Default for BehaviorSection {
    fn default() -> Self {
        Self {
            site_id_from_label: default_site_id_label(),
            domains_from_label: default_domains_label(),
            on_apply_failure: default_on_apply_failure(),
            check_upstream_before_live: false,
        }
    }
}

impl BinderConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !self
            .behavior
            .on_apply_failure
            .eq_ignore_ascii_case("mark_not_live")
        {
            return Err(ConfigError::Validation(
                "behavior.on_apply_failure must be mark_not_live".into(),
            ));
        }
        Ok(())
    }

    pub fn controller_base_url(&self) -> String {
        if let Some(url) = &self.carton.controller_api_url {
            return url.trim_end_matches('/').to_string();
        }
        self.carton
            .events_url
            .trim_end_matches('/')
            .strip_suffix("/v1/events")
            .unwrap_or(self.carton.events_url.trim_end_matches('/'))
            .to_string()
    }

    pub fn synvoid_admin_urls(&self) -> Vec<String> {
        if !self.synvoid.admin_urls.is_empty() {
            return self
                .synvoid
                .admin_urls
                .iter()
                .map(|u| u.trim_end_matches('/').to_string())
                .collect();
        }
        vec![self.synvoid.admin_url.trim_end_matches('/').to_string()]
    }

    pub fn fleet_rehash_argv(&self) -> Option<Vec<String>> {
        if !self.fleet.fleet_rehash_argv.is_empty() {
            return Some(self.fleet.fleet_rehash_argv.clone());
        }
        self.fleet.fleet_rehash_command.as_ref().map(|cmd| {
            cmd.split_whitespace()
                .map(|s| s.to_string())
                .collect::<Vec<_>>()
        })
    }
}

fn default_admin_url() -> String {
    "http://127.0.0.1:8081".to_string()
}
fn default_agent_token_env() -> String {
    "CARTON_SYNVOID_AGENT_TOKEN".to_string()
}
fn default_events_url() -> String {
    "http://127.0.0.1:7443/v1/events".to_string()
}
fn default_binder_key_env() -> String {
    "CARTON_CONTROLLER_KEY".to_string()
}
fn default_binder_auth_key_env() -> String {
    "CARTON_BINDER_KEY".to_string()
}
fn default_site_id_label() -> String {
    "synvoid.site_id".to_string()
}
fn default_domains_label() -> String {
    "synvoid.domains".to_string()
}
fn default_on_apply_failure() -> String {
    "mark_not_live".to_string()
}
fn default_true() -> bool {
    true
}

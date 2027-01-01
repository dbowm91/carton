use std::path::{Component, Path, PathBuf};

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
    #[serde(default)]
    pub capacity: NodeCapacitySection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControllerReachSection {
    #[serde(default = "default_controller_url")]
    pub url: String,
    #[serde(default = "default_node_token_env")]
    pub node_token_env: String,
    /// Allow `ws://` to controller when URL is not loopback (dev only).
    #[serde(default)]
    pub allow_insecure_ws: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeProviderSection {
    #[serde(default = "default_firecracker_socket")]
    pub firecracker_socket: String,
    /// Operator-owned runtime directory for IP leases, VM reservations and TAP claims.
    #[serde(default = "crate::runtime::default_state_dir")]
    pub state_dir: PathBuf,
    #[serde(default = "default_require_kvm")]
    pub require_kvm: bool,
    #[serde(default = "default_true")]
    pub use_jailer: bool,
    #[serde(default = "default_false")]
    pub plain_firecracker: bool,
    #[serde(default = "default_firecracker_bin")]
    pub firecracker_bin: String,
    #[serde(default = "default_jailer_bin")]
    pub jailer_bin: String,
    #[serde(default = "default_jailer_chroot")]
    pub jailer_chroot_base: String,
    #[serde(default = "default_jailer_uid")]
    pub jailer_uid: u32,
    #[serde(default = "default_jailer_gid")]
    pub jailer_gid: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeCapacitySection {
    /// vCPUs held back for the host OS (not advertised to the controller).
    #[serde(default)]
    pub reserve_vcpu: u32,
    /// MiB held back for the host OS.
    #[serde(default = "default_reserve_mem_mb")]
    pub reserve_mem_mb: u32,
    /// Optional fixed capacity instead of detecting from the host.
    pub vcpu_override: Option<u32>,
    pub mem_mb_override: Option<u32>,
}

impl Default for NodeCapacitySection {
    fn default() -> Self {
        Self {
            reserve_vcpu: 0,
            reserve_mem_mb: default_reserve_mem_mb(),
            vcpu_override: None,
            mem_mb_override: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeNetworkSection {
    #[serde(default = "default_bridge")]
    pub bridge_name: String,
    #[serde(default = "default_artifact_cache")]
    pub artifact_cache_dir: String,
    #[serde(default = "default_overlay")]
    pub overlay_cidr: String,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            host_id: default_host_id(),
            controller: ControllerReachSection::default(),
            provider: NodeProviderSection::default(),
            network: NodeNetworkSection::default(),
            capacity: NodeCapacitySection::default(),
        }
    }
}

fn default_reserve_mem_mb() -> u32 {
    1024
}

impl Default for ControllerReachSection {
    fn default() -> Self {
        Self {
            url: default_controller_url(),
            node_token_env: default_node_token_env(),
            allow_insecure_ws: false,
        }
    }
}

impl Default for NodeProviderSection {
    fn default() -> Self {
        Self {
            firecracker_socket: default_firecracker_socket(),
            state_dir: crate::runtime::default_state_dir(),
            require_kvm: default_require_kvm(),
            use_jailer: default_true(),
            plain_firecracker: default_false(),
            firecracker_bin: default_firecracker_bin(),
            jailer_bin: default_jailer_bin(),
            jailer_chroot_base: default_jailer_chroot(),
            jailer_uid: default_jailer_uid(),
            jailer_gid: default_jailer_gid(),
        }
    }
}

impl Default for NodeNetworkSection {
    fn default() -> Self {
        Self {
            bridge_name: default_bridge(),
            artifact_cache_dir: default_artifact_cache(),
            overlay_cidr: default_overlay(),
        }
    }
}

impl NodeConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.host_id.is_empty() {
            return Err(ConfigError::Validation("host_id must be set".into()));
        }
        validate_provider_state_dir(&self.provider.state_dir)?;
        let jailer = self.provider.use_jailer && !self.provider.plain_firecracker;
        if jailer && self.provider.jailer_uid == 0 {
            return Err(ConfigError::Validation(
                "provider.jailer_uid must be non-zero when use_jailer is enabled".into(),
            ));
        }
        if jailer && self.provider.jailer_gid == 0 {
            return Err(ConfigError::Validation(
                "provider.jailer_gid must be non-zero when use_jailer is enabled".into(),
            ));
        }
        Ok(())
    }
}

fn validate_provider_state_dir(path: &Path) -> Result<(), ConfigError> {
    // This path may not exist at configuration time. Check lexical identity
    // here; the provider checks the real directory and reservation ownership.
    let normalized: PathBuf = path.components().collect();
    if !path.is_absolute()
        || !path
            .components()
            .any(|part| matches!(part, Component::Normal(_)))
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
        || normalized.as_os_str() != path.as_os_str()
        || path.to_str().is_some_and(|value| value.contains('\0'))
    {
        return Err(ConfigError::Validation(
            "provider.state_dir must be a canonical absolute directory path, not the filesystem root".into(),
        ));
    }
    Ok(())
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
fn default_overlay() -> String {
    "10.42.0.0/16".to_string()
}
fn default_true() -> bool {
    true
}
fn default_false() -> bool {
    false
}
fn default_firecracker_bin() -> String {
    "/usr/bin/firecracker".to_string()
}
fn default_jailer_bin() -> String {
    "/usr/bin/jailer".to_string()
}
fn default_jailer_chroot() -> String {
    "/srv/jailer".to_string()
}
fn default_jailer_uid() -> u32 {
    1000
}
fn default_jailer_gid() -> u32 {
    1000
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{load_node_toml, RuntimeSection};

    #[test]
    fn node_provider_state_dir_preserves_existing_default() {
        let node = load_node_toml(b"host_id = \"origin-1\"").unwrap();
        let expected = Path::new("/var/lib/carton/runtime");
        assert_eq!(node.provider.state_dir, expected);
        assert_eq!(RuntimeSection::from_node(&node).state_dir, expected);
        assert_eq!(NodeConfig::default().provider.state_dir, expected);
    }

    #[test]
    fn node_provider_state_dir_maps_exactly_to_runtime() {
        let node = load_node_toml(
            br#"
[provider]
state_dir = "/srv/carton-origin/runtime-a"
jailer_chroot_base = "/srv/carton-origin/jails-a"
[network]
artifact_cache_dir = "/srv/carton-origin/cache-a"
bridge_name = "lab0"
overlay_cidr = "10.42.250.0/24"
"#,
        )
        .unwrap();
        let runtime = RuntimeSection::from_node(&node);
        assert_eq!(runtime.state_dir, Path::new("/srv/carton-origin/runtime-a"));
        assert_eq!(
            runtime.jailer_chroot_base,
            Path::new("/srv/carton-origin/jails-a")
        );
        assert_eq!(
            runtime.artifact_cache_dir,
            Path::new("/srv/carton-origin/cache-a")
        );
        assert_eq!(runtime.bridge_name, "lab0");
        assert_eq!(runtime.overlay_cidr, "10.42.250.0/24");
        runtime.validate().unwrap();
        let roundtrip = toml::to_string(&node).unwrap();
        assert_eq!(
            load_node_toml(roundtrip.as_bytes())
                .unwrap()
                .provider
                .state_dir,
            node.provider.state_dir
        );
    }

    #[test]
    fn node_provider_state_dir_rejects_noncanonical_paths_before_launch() {
        for path in [
            "",
            ".",
            "../state",
            "relative/state",
            "/",
            "/tmp/../state",
            "/tmp/./state",
            "/tmp//state",
            "/tmp/state/",
        ] {
            let source = format!("[provider]\nstate_dir = {path:?}");
            let error = load_node_toml(source.as_bytes()).unwrap_err();
            assert!(
                matches!(error, ConfigError::Validation(msg) if msg.contains("provider.state_dir")),
                "{path}"
            );
        }
        let error = load_node_toml(
            br#"[provider]
state_dir = "/tmp/state\u0000"
"#,
        )
        .unwrap_err();
        assert!(
            matches!(error, ConfigError::Validation(msg) if msg.contains("provider.state_dir"))
        );
    }
}

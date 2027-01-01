use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::ConfigError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeSection {
    #[serde(default = "default_artifact_cache")]
    pub artifact_cache_dir: PathBuf,
    /// Controller-local content-addressed blob store (phase-2 filesystem backend).
    #[serde(default = "default_object_store_dir")]
    pub object_store_dir: PathBuf,
    /// Allowed directory for `source.file` artifact imports on the controller.
    #[serde(default = "default_artifact_import_dir")]
    pub artifact_import_dir: PathBuf,
    /// Maximum bytes for a single artifact ingest (post staging path).
    #[serde(default = "default_object_store_max_ingest_bytes")]
    pub object_store_max_ingest_bytes: u64,
    #[serde(default = "default_state_dir")]
    pub state_dir: PathBuf,
    #[serde(default = "default_bridge")]
    pub bridge_name: String,
    #[serde(default = "default_overlay")]
    pub overlay_cidr: String,
    #[serde(default = "default_true")]
    pub use_jailer: bool,
    #[serde(default = "default_firecracker_bin")]
    pub firecracker_bin: PathBuf,
    #[serde(default = "default_jailer_bin")]
    pub jailer_bin: PathBuf,
    #[serde(default = "default_jailer_chroot")]
    pub jailer_chroot_base: PathBuf,
    #[serde(default = "default_jailer_uid")]
    pub jailer_uid: u32,
    #[serde(default = "default_jailer_gid")]
    pub jailer_gid: u32,
}

impl Default for RuntimeSection {
    fn default() -> Self {
        Self {
            artifact_cache_dir: default_artifact_cache(),
            object_store_dir: default_object_store_dir(),
            artifact_import_dir: default_artifact_import_dir(),
            object_store_max_ingest_bytes: default_object_store_max_ingest_bytes(),
            state_dir: default_state_dir(),
            bridge_name: default_bridge(),
            overlay_cidr: default_overlay(),
            use_jailer: default_true(),
            firecracker_bin: default_firecracker_bin(),
            jailer_bin: default_jailer_bin(),
            jailer_chroot_base: default_jailer_chroot(),
            jailer_uid: default_jailer_uid(),
            jailer_gid: default_jailer_gid(),
        }
    }
}

impl RuntimeSection {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.bridge_name.is_empty() {
            return Err(ConfigError::Validation(
                "runtime.bridge_name required".into(),
            ));
        }
        validate_ipv4_cidr(&self.overlay_cidr).map_err(ConfigError::Validation)?;
        if self.use_jailer && self.jailer_uid == 0 {
            return Err(ConfigError::Validation(
                "runtime.jailer_uid must be non-zero when use_jailer is true (dedicated unprivileged user)".into(),
            ));
        }
        if self.use_jailer && self.jailer_gid == 0 {
            return Err(ConfigError::Validation(
                "runtime.jailer_gid must be non-zero when use_jailer is true".into(),
            ));
        }
        Ok(())
    }

    pub fn from_node(node: &crate::NodeConfig) -> Self {
        Self {
            artifact_cache_dir: PathBuf::from(&node.network.artifact_cache_dir),
            object_store_dir: default_object_store_dir(),
            artifact_import_dir: default_artifact_import_dir(),
            object_store_max_ingest_bytes: default_object_store_max_ingest_bytes(),
            state_dir: node.provider.state_dir.clone(),
            bridge_name: node.network.bridge_name.clone(),
            overlay_cidr: node.network.overlay_cidr.clone(),
            use_jailer: node.provider.use_jailer && !node.provider.plain_firecracker,
            firecracker_bin: PathBuf::from(&node.provider.firecracker_bin),
            jailer_bin: PathBuf::from(&node.provider.jailer_bin),
            jailer_chroot_base: PathBuf::from(&node.provider.jailer_chroot_base),
            jailer_uid: node.provider.jailer_uid,
            jailer_gid: node.provider.jailer_gid,
        }
    }
}

fn default_artifact_cache() -> PathBuf {
    PathBuf::from("/var/lib/carton/artifacts")
}
fn default_object_store_dir() -> PathBuf {
    PathBuf::from("/var/lib/carton/object-store")
}
fn default_artifact_import_dir() -> PathBuf {
    PathBuf::from("/var/lib/carton/import")
}
fn default_object_store_max_ingest_bytes() -> u64 {
    5 * 1024 * 1024 * 1024
}
pub(crate) fn default_state_dir() -> PathBuf {
    PathBuf::from("/var/lib/carton/runtime")
}
fn default_bridge() -> String {
    "carton0".to_string()
}
fn default_overlay() -> String {
    "10.42.0.0/16".to_string()
}
fn default_true() -> bool {
    true
}
fn default_firecracker_bin() -> PathBuf {
    PathBuf::from("/usr/bin/firecracker")
}
fn default_jailer_bin() -> PathBuf {
    PathBuf::from("/usr/bin/jailer")
}
fn default_jailer_chroot() -> PathBuf {
    PathBuf::from("/srv/jailer")
}
fn default_jailer_uid() -> u32 {
    1000
}
fn default_jailer_gid() -> u32 {
    1000
}

fn validate_ipv4_cidr(cidr: &str) -> Result<(), String> {
    let (addr, bits) = cidr
        .split_once('/')
        .ok_or_else(|| "overlay_cidr must be a.b.c.d/n".to_string())?;
    let bits: u8 = bits
        .parse()
        .map_err(|_| "overlay_cidr mask must be numeric".to_string())?;
    if bits > 32 {
        return Err("overlay_cidr mask must be <= 32".into());
    }
    addr.parse::<std::net::Ipv4Addr>()
        .map_err(|_| "overlay_cidr addr must be ipv4".to_string())?;
    Ok(())
}

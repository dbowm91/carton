mod binder;
mod controller;
mod node;
mod runtime;

pub use binder::BinderConfig;
pub use controller::{ControllerConfig, NodeWsSection};
pub use node::NodeConfig;
pub use runtime::RuntimeSection;

use carton_core::AppError;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("toml parse: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("{0}")]
    Validation(String),
}

impl From<ConfigError> for AppError {
    fn from(value: ConfigError) -> Self {
        Self::Config(value.to_string())
    }
}

pub fn load_controller_toml(bytes: &[u8]) -> Result<ControllerConfig, ConfigError> {
    let text = std::str::from_utf8(bytes).map_err(|e| ConfigError::Validation(e.to_string()))?;
    let cfg: ControllerConfig = toml::from_str(text)?;
    cfg.validate()?;
    Ok(cfg)
}

pub fn load_node_toml(bytes: &[u8]) -> Result<NodeConfig, ConfigError> {
    let text = std::str::from_utf8(bytes).map_err(|e| ConfigError::Validation(e.to_string()))?;
    let cfg: NodeConfig = toml::from_str(text)?;
    cfg.validate()?;
    Ok(cfg)
}

pub fn load_binder_toml(bytes: &[u8]) -> Result<BinderConfig, ConfigError> {
    let text = std::str::from_utf8(bytes).map_err(|e| ConfigError::Validation(e.to_string()))?;
    let cfg: BinderConfig = toml::from_str(text)?;
    cfg.validate()?;
    Ok(cfg)
}

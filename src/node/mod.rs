use std::sync::Arc;

use carton_config::NodeConfig;
use carton_core::{AppError, AppResult};
use carton_node_agent::NodeAgent;
use carton_provider::ProviderRegistry;

pub async fn serve(cfg: NodeConfig, providers: Arc<ProviderRegistry>) -> AppResult<()> {
    let agent = NodeAgent::new(cfg.clone(), providers);
    let handle = agent.spawn_heartbeat();
    tracing::info!(host = %cfg.host_id, "node agent running");
    handle
        .heartbeat
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    Ok(())
}

use std::sync::Arc;

use carton_config::NodeConfig;
use carton_core::{AppError, AppResult};
use carton_node_agent::{NodeAgent, NodeCommandHandler};
use carton_provider::ProviderRegistry;

pub async fn serve(cfg: NodeConfig, providers: Arc<ProviderRegistry>) -> AppResult<()> {
    let token = std::env::var(&cfg.controller.node_token_env).map_err(|_| {
        AppError::Config(format!(
            "missing env {} for node authentication",
            cfg.controller.node_token_env
        ))
    })?;
    let agent = NodeAgent::new(cfg.clone(), providers);
    let handler: Arc<dyn NodeCommandHandler> = Arc::new(agent.clone());
    let handle = agent.spawn_connect_loop(token, handler);
    tracing::info!(host = %cfg.host_id, controller = %cfg.controller.url, "node agent connecting");
    handle
        .heartbeat
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    Ok(())
}

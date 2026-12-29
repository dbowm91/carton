use carton_binder::BinderRuntime;
use carton_config::BinderConfig;
use carton_core::{AppError, AppResult};

pub async fn serve(cfg: BinderConfig, token: String) -> AppResult<()> {
    let runtime = BinderRuntime::new(cfg, token);
    tracing::info!(admin = %runtime.config().synvoid.admin_url, "binder waiting for events (P0 stub)");
    tokio::signal::ctrl_c()
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    Ok(())
}

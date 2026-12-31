use std::sync::Arc;
use std::time::Duration;

use carton_binder::{
    run_sse_once, warn_insecure_http, BinderLoopState, BinderRuntime, CartonControllerClient,
    SseSessionParams,
};
use carton_config::BinderConfig;
use carton_core::{AppError, AppResult};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub async fn serve(cfg: BinderConfig, agent_token: String) -> AppResult<()> {
    cfg.validate()
        .map_err(|e| AppError::Config(e.to_string()))?;

    if agent_token.is_empty() {
        return Err(AppError::Config(format!(
            "missing env {}",
            cfg.synvoid.agent_token_env
        )));
    }

    for url in cfg.synvoid_admin_urls() {
        warn_insecure_http("synvoid.admin", &url);
    }
    warn_insecure_http("carton.events", &cfg.carton.events_url);
    warn_insecure_http("carton.controller", &cfg.controller_base_url());

    let runtime = Arc::new(
        BinderRuntime::new(cfg.clone(), agent_token)
            .map_err(|e| AppError::Config(e.to_string()))?,
    );
    let api_key = std::env::var(&cfg.carton.api_key_env)
        .map_err(|_| AppError::Config(format!("missing env {}", cfg.carton.api_key_env)))?;
    let binder_key = std::env::var(&cfg.carton.binder_api_key_env)
        .map_err(|_| AppError::Config(format!("missing env {}", cfg.carton.binder_api_key_env)))?;

    let carton =
        CartonControllerClient::new(cfg.controller_base_url(), api_key.clone(), binder_key)
            .map_err(|e| AppError::Config(e.to_string()))?;
    let state = Arc::new(Mutex::new(BinderLoopState::new()));

    info!(
        pops = cfg.synvoid_admin_urls().len(),
        events = %cfg.carton.events_url,
        "binder subscribing to carton SSE"
    );

    let mut backoff = Duration::from_secs(1);
    loop {
        let last_event_id = state.lock().await.last_event_id;
        match run_sse_once(
            runtime.clone(),
            carton.clone(),
            state.clone(),
            SseSessionParams {
                events_url: cfg.carton.events_url.clone(),
                api_key: api_key.clone(),
                last_event_id,
            },
        )
        .await
        {
            Ok(_) => {
                backoff = Duration::from_secs(1);
            }
            Err(err) => {
                warn!(%err, ?backoff, "SSE stream ended; reconnecting");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
    }
}

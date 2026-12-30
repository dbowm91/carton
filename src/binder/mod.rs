use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use carton_binder::{BinderRuntime, CartonControllerClient};
use carton_config::BinderConfig;
use carton_core::{AppError, AppResult, InstanceId};
use carton_events::CartonEvent;
use futures_util::StreamExt;
use reqwest::Client;
use tokio::sync::Mutex;
use tracing::{info, warn};

struct BinderLoopState {
    site_by_instance: HashMap<InstanceId, String>,
}

pub async fn serve(cfg: BinderConfig, agent_token: String) -> AppResult<()> {
    cfg.validate()
        .map_err(|e| AppError::Config(e.to_string()))?;

    let runtime = Arc::new(BinderRuntime::new(cfg.clone(), agent_token));
    let api_key = std::env::var(&cfg.carton.api_key_env)
        .map_err(|_| AppError::Config(format!("missing env {}", cfg.carton.api_key_env)))?;
    let binder_key = std::env::var(&cfg.carton.binder_api_key_env)
        .map_err(|_| AppError::Config(format!("missing env {}", cfg.carton.binder_api_key_env)))?;

    let carton =
        CartonControllerClient::new(cfg.controller_base_url(), api_key.clone(), binder_key);
    let state = Arc::new(Mutex::new(BinderLoopState {
        site_by_instance: HashMap::new(),
    }));

    info!(
        admin = %runtime.config().synvoid.admin_url,
        events = %cfg.carton.events_url,
        "binder subscribing to carton SSE"
    );

    let mut backoff = Duration::from_secs(1);
    loop {
        if let Err(err) = run_sse_once(
            cfg.carton.events_url.clone(),
            &api_key,
            runtime.clone(),
            carton.clone(),
            state.clone(),
        )
        .await
        {
            warn!(%err, ?backoff, "SSE stream ended; reconnecting");
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(60));
        } else {
            backoff = Duration::from_secs(1);
        }
    }
}

async fn run_sse_once(
    events_url: String,
    api_key: &str,
    runtime: Arc<BinderRuntime>,
    carton: CartonControllerClient,
    state: Arc<Mutex<BinderLoopState>>,
) -> Result<(), String> {
    let client = Client::new();
    let resp = client
        .get(&events_url)
        .header("Authorization", format!("Bearer {api_key}"))
        .send()
        .await
        .map_err(|e| e.to_string())?;

    if !resp.status().is_success() {
        return Err(format!("events GET status {}", resp.status()));
    }

    let mut buffer = String::new();
    let mut event_name = String::new();
    let mut data_lines: Vec<String> = Vec::new();

    let mut stream = resp.bytes_stream();

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        buffer.push_str(&String::from_utf8_lossy(&chunk));

        while let Some(pos) = buffer.find('\n') {
            let line = buffer[..pos].trim_end_matches('\r').to_string();
            buffer.drain(..=pos);

            if line.is_empty() {
                if !data_lines.is_empty() {
                    let data = data_lines.join("\n");
                    dispatch_sse_payload(&event_name, &data, &runtime, &carton, &state).await;
                    data_lines.clear();
                    event_name.clear();
                }
                continue;
            }

            if let Some(name) = line.strip_prefix("event:") {
                event_name = name.trim().to_string();
                continue;
            }
            if let Some(rest) = line.strip_prefix("data:") {
                data_lines.push(rest.trim_start().to_string());
            }
        }
    }
    Err("SSE stream closed".into())
}

async fn dispatch_sse_payload(
    event_name: &str,
    data: &str,
    runtime: &BinderRuntime,
    carton: &CartonControllerClient,
    state: &Arc<Mutex<BinderLoopState>>,
) {
    let event: CartonEvent = match serde_json::from_str(data) {
        Ok(ev) => ev,
        Err(err) => {
            warn!(%err, %data, "ignored malformed SSE payload");
            return;
        }
    };

    match &event {
        CartonEvent::InstanceReady {
            instance_id,
            labels,
            ..
        } => {
            if event_name.is_empty() || event_name == "instance.ready" {
                if let Some(site_id) = labels.get(&runtime.config().behavior.site_id_from_label) {
                    state
                        .lock()
                        .await
                        .site_by_instance
                        .insert(instance_id.clone(), site_id.clone());
                }
                if let Err(err) = runtime.handle_carton_event(carton, &event).await {
                    warn!(%instance_id, %err, "bind instance.ready failed");
                }
            }
        }
        CartonEvent::InstanceDeleted { instance_id, .. } => {
            if event_name.is_empty() || event_name == "instance.deleted" {
                let site_id = state.lock().await.site_by_instance.remove(instance_id);
                if let Err(err) = runtime
                    .bind_instance_deleted(carton, instance_id, site_id.as_deref())
                    .await
                {
                    warn!(%instance_id, %err, "bind instance.deleted failed");
                }
            }
        }
        _ => {}
    }
}

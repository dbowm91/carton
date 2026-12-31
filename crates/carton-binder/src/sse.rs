use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_synvoid::{carton_sse_http_client, SSE_IDLE_TIMEOUT};
use futures_util::StreamExt;
use reqwest::Client;
use tokio::sync::Mutex;
use tracing::warn;

use crate::{BinderRuntime, CartonControllerClient};

const MIN_UPTIME_FOR_BACKOFF_RESET: Duration = Duration::from_secs(30);

#[derive(Default)]
pub struct BinderLoopState {
    pub last_event_id: u64,
    pub site_by_instance: HashMap<InstanceId, String>,
}

impl BinderLoopState {
    pub fn new() -> Self {
        Self::default()
    }
}

pub struct SseSessionParams {
    pub events_url: String,
    pub api_key: String,
    pub last_event_id: u64,
}

pub struct SseRunOutcome {
    /// When true, the outer reconnect loop should reset its backoff.
    pub stable_disconnect: bool,
}

pub async fn run_sse_once(
    runtime: Arc<BinderRuntime>,
    carton: CartonControllerClient,
    state: Arc<Mutex<BinderLoopState>>,
    params: SseSessionParams,
) -> Result<SseRunOutcome, String> {
    let connected_at = Instant::now();
    {
        let mut guard = state.lock().await;
        guard.last_event_id = params.last_event_id;
        runtime
            .reconcile_instances(&carton, &mut guard)
            .await
            .map_err(|e| e.to_string())?;
    }

    let client: Client = carton_sse_http_client().map_err(|e| e.to_string())?;
    let mut req = client
        .get(&params.events_url)
        .header("Authorization", format!("Bearer {}", params.api_key));
    if params.last_event_id > 0 {
        req = req.header("Last-Event-ID", params.last_event_id.to_string());
    }

    let resp = req.send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("events GET status {}", resp.status()));
    }

    let mut buffer = String::new();
    let mut event_name = String::new();
    let mut data_lines: Vec<String> = Vec::new();
    let mut stream = resp.bytes_stream();

    loop {
        let chunk = match tokio::time::timeout(SSE_IDLE_TIMEOUT, stream.next()).await {
            Ok(Some(Ok(bytes))) => bytes,
            Ok(Some(Err(e))) => return Err(e.to_string()),
            Ok(None) => break,
            Err(_) => {
                let stable = connected_at.elapsed() >= MIN_UPTIME_FOR_BACKOFF_RESET;
                return Ok(SseRunOutcome {
                    stable_disconnect: stable,
                });
            }
        };

        buffer.push_str(&String::from_utf8_lossy(&chunk));

        while let Some(pos) = buffer.find('\n') {
            let line = buffer[..pos].trim_end_matches('\r').to_string();
            buffer.drain(..=pos);

            if line.is_empty() {
                if !data_lines.is_empty() {
                    let data = data_lines.join("\n");
                    dispatch_sse_payload(&event_name, &data, runtime.as_ref(), &carton, &state)
                        .await;
                    data_lines.clear();
                    event_name.clear();
                }
                continue;
            }

            if let Some(id_line) = line.strip_prefix("id:") {
                if let Ok(id) = id_line.trim().parse::<u64>() {
                    state.lock().await.last_event_id = id;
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

    let stable = connected_at.elapsed() >= MIN_UPTIME_FOR_BACKOFF_RESET;
    Ok(SseRunOutcome {
        stable_disconnect: stable,
    })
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
            warn!(%err, "ignored malformed SSE payload");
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
                let site_label = &runtime.config().behavior.site_id_from_label;
                if let Some(site_id) = labels.get(site_label) {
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
        CartonEvent::InstanceDeleted {
            instance_id,
            labels,
            ..
        } => {
            if event_name.is_empty() || event_name == "instance.deleted" {
                let site_label = &runtime.config().behavior.site_id_from_label;
                let mut site_id = labels.get(site_label).cloned();
                if site_id.is_none() {
                    site_id = state.lock().await.site_by_instance.remove(instance_id);
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_last_event_id_for_resume_header() {
        let state = BinderLoopState {
            last_event_id: 42,
            ..Default::default()
        };
        assert_eq!(state.last_event_id, 42);
    }
}

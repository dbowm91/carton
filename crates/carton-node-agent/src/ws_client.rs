use std::sync::Arc;
use std::time::Duration;

use carton_config::NodeConfig;
use carton_node_protocol::{
    encode_message, parse_message, NodeHeartbeat, NodeMessage, RegisterNode,
};
use carton_provider::ProviderRegistry;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::agent::NodeCommandHandler;

fn ws_connect_url(controller: &str) -> Result<String, String> {
    let base = controller.trim_end_matches('/');
    let ws_base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if base.starts_with("ws://") || base.starts_with("wss://") {
        base.to_string()
    } else {
        format!("ws://{base}")
    };
    Ok(format!("{ws_base}/v1/node/connect"))
}

pub async fn run_connect_loop(
    cfg: NodeConfig,
    token: String,
    providers: Arc<ProviderRegistry>,
    handler: Arc<dyn NodeCommandHandler>,
) {
    let url = match ws_connect_url(&cfg.controller.url) {
        Ok(u) => u,
        Err(e) => {
            tracing::error!(%e, "invalid controller url");
            return;
        }
    };
    let mut backoff = Duration::from_secs(1);
    loop {
        match connect_once(&cfg, &token, &url, providers.clone(), handler.clone()).await {
            Ok(()) => backoff = Duration::from_secs(1),
            Err(e) => tracing::warn!(%e, "node websocket session ended"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

async fn connect_once(
    cfg: &NodeConfig,
    token: &str,
    url: &str,
    _providers: Arc<ProviderRegistry>,
    handler: Arc<dyn NodeCommandHandler>,
) -> Result<(), String> {
    let (ws, _) = connect_async(url).await.map_err(|e| e.to_string())?;
    let (mut write, mut read) = ws.split();

    let hb = handler.heartbeat_snapshot(cfg);
    let register = NodeMessage::Register(RegisterNode {
        host_id: cfg.host_id.clone(),
        token: token.to_string(),
        kvm: hb.kvm,
        vcpu_free: hb.vcpu_free,
        mem_mb_free: hb.mem_mb_free,
        instances_running: hb.instances_running,
    });
    write
        .send(Message::Text(
            encode_message(&register).map_err(|e| e.to_string())?.into(),
        ))
        .await
        .map_err(|e| e.to_string())?;

    let first = read
        .next()
        .await
        .ok_or_else(|| "closed before register ack".to_string())?
        .map_err(|e| e.to_string())?;
    let ack = match first {
        Message::Text(t) => parse_message(&t).map_err(|e| e.to_string())?,
        _ => return Err("expected register ack".into()),
    };
    match ack {
        NodeMessage::RegisterAck { ok: true, .. } => {}
        NodeMessage::RegisterAck { ok: false, error } => {
            return Err(error.unwrap_or_else(|| "register rejected".into()));
        }
        other => return Err(format!("unexpected register response: {other:?}")),
    }

    let mut heartbeat_tick = tokio::time::interval(Duration::from_secs(30));
    heartbeat_tick.tick().await;

    loop {
        tokio::select! {
            _ = heartbeat_tick.tick() => {
                let snap = handler.heartbeat_snapshot(cfg);
                let msg = NodeMessage::Heartbeat(NodeHeartbeat {
                    kvm: snap.kvm,
                    vcpu_free: snap.vcpu_free,
                    mem_mb_free: snap.mem_mb_free,
                    instances_running: snap.instances_running,
                });
                write.send(Message::Text(encode_message(&msg).map_err(|e| e.to_string())?.into()))
                    .await.map_err(|e| e.to_string())?;
            }
            incoming = read.next() => {
                let Some(incoming) = incoming else { break; };
                let msg = incoming.map_err(|e| e.to_string())?;
                if let Message::Text(text) = msg {
                    if let Ok(parsed) = parse_message(&text) {
                        handler.handle_controller_message(parsed).await;
                    }
                } else if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    }
    Ok(())
}

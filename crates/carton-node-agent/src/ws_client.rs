use std::sync::Arc;
use std::time::Duration;

use carton_config::NodeConfig;
use carton_node_protocol::{
    encode_message, parse_message, NodeHeartbeat, NodeMessage, RegisterNode,
};
use carton_provider::ProviderRegistry;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::agent::NodeCommandHandler;

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim().trim_matches(|c| c == '[' || c == ']');
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return ip.is_loopback();
    }
    if let Ok(socket) = host.parse::<std::net::SocketAddr>() {
        return socket.ip().is_loopback();
    }
    false
}

fn loopback_allows_ws(url: &str) -> bool {
    url::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(is_loopback_host))
        .unwrap_or(false)
}

pub fn ws_connect_url(cfg: &NodeConfig) -> Result<String, String> {
    let base = cfg.controller.url.trim_end_matches('/');
    let path = "/v1/node/connect";
    if let Some(rest) = base.strip_prefix("https://") {
        return Ok(format!("wss://{rest}{path}"));
    }
    if let Some(rest) = base.strip_prefix("http://") {
        let url = format!("http://{rest}{path}");
        if cfg.controller.allow_insecure_ws || loopback_allows_ws(&url) {
            return Ok(format!("ws://{rest}{path}"));
        }
        return Ok(format!("wss://{rest}{path}"));
    }
    if base.starts_with("wss://") {
        return Ok(format!("{base}{path}"));
    }
    if base.starts_with("ws://") {
        if cfg.controller.allow_insecure_ws || loopback_allows_ws(base) {
            return Ok(format!("{base}{path}"));
        }
        return Err("ws:// requires controller.allow_insecure_ws or a loopback host".into());
    }
    if is_loopback_host(base.split(':').next().unwrap_or(base)) {
        let url = format!("ws://{base}{path}");
        if cfg.controller.allow_insecure_ws || loopback_allows_ws(&url) {
            return Ok(url);
        }
    }
    Ok(format!("wss://{base}{path}"))
}

fn jittered_backoff(base: Duration) -> Duration {
    let cap = base.as_millis() as u64;
    let extra = fastrand::u64(0..=cap / 4);
    base + Duration::from_millis(extra)
}

pub async fn run_connect_loop(
    cfg: NodeConfig,
    token: String,
    providers: Arc<ProviderRegistry>,
    handler: Arc<dyn NodeCommandHandler>,
) {
    let url = match ws_connect_url(&cfg) {
        Ok(u) => u,
        Err(e) => {
            tracing::error!(%e, "invalid controller url");
            return;
        }
    };
    let mut backoff = Duration::from_secs(1);
    loop {
        match connect_once(&cfg, &token, &url, providers.clone(), handler.clone()).await {
            Ok(()) => tracing::debug!("node websocket session ended cleanly"),
            Err(e) => {
                tracing::warn!(%e, "node websocket session ended");
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
        tokio::time::sleep(jittered_backoff(backoff)).await;
    }
}

pub async fn connect_once(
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
    let (reply_tx, mut reply_rx) = mpsc::channel::<NodeMessage>(32);
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<NodeMessage>(32);
    for msg in handler.pending_outbound_reports().await {
        let _ = reply_tx.send(msg).await;
    }
    let handler_worker = handler.clone();
    let reply_worker = reply_tx.clone();
    tokio::spawn(async move {
        while let Some(msg) = cmd_rx.recv().await {
            for reply in handler_worker.handle_controller_message(msg).await {
                let _ = reply_worker.send(reply).await;
            }
        }
    });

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
                for reply in handler.poll_exit_reports().await {
                    let _ = reply_tx.send(reply).await;
                }
            }
            Some(reply) = reply_rx.recv() => {
                write
                    .send(Message::Text(
                        encode_message(&reply).map_err(|e| e.to_string())?.into(),
                    ))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            incoming = read.next() => {
                let Some(incoming) = incoming else { break; };
                let msg = incoming.map_err(|e| e.to_string())?;
                if let Message::Text(text) = msg {
                    if let Ok(parsed) = parse_message(&text) {
                        match parsed {
                            NodeMessage::StartInstance(_)
                            | NodeMessage::StopInstance { .. }
                            | NodeMessage::DeleteInstance { .. } => {
                                let _ = cmd_tx.send(parsed).await;
                            }
                            NodeMessage::InstanceStatusReportAck { report_id } => {
                                handler.on_status_report_acked(&report_id).await;
                            }
                            _ => {}
                        }
                    }
                } else if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    }
    Ok(())
}

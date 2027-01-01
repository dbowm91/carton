use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{State, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use carton_node_protocol::{
    encode_message, parse_message, NodeHeartbeat, NodeMessage, RegisterNode,
};
use carton_store::NodeRecord;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;

use crate::node::hub::HubOutbound;
use crate::node_token::verify_node_token;
use crate::state::ControllerState;

const MAX_WS_MESSAGE_BYTES: usize = 65_536;

pub async fn node_connect_ws(
    State(state): State<ControllerState>,
    ws: WebSocketUpgrade,
) -> Response {
    if !state
        .nodes
        .try_admit_unauthenticated(state.node_ws.max_unauthenticated)
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    ws.on_upgrade(move |socket| handle_node_socket(state, socket))
}

async fn handle_node_socket(state: ControllerState, socket: WebSocket) {
    let mut pending_guard = Some(PendingRelease(&state.nodes));
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = mpsc::channel::<HubOutbound>(32);

    let mut session: Option<(String, u64)> = None;

    let forward = tokio::spawn(async move {
        while let Some(out) = rx.recv().await {
            match out {
                HubOutbound::Text(text) => {
                    if sink.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                HubOutbound::Close => {
                    let _ = sink.send(Message::Close(None)).await;
                    break;
                }
            }
        }
    });

    let register_deadline =
        tokio::time::sleep(Duration::from_secs(state.node_ws.register_timeout_secs));
    tokio::pin!(register_deadline);

    loop {
        let msg = tokio::select! {
            _ = &mut register_deadline, if session.is_none() => {
                break;
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(m)) => m,
                    _ => break,
                }
            }
        };

        let text = match msg {
            Message::Text(t) => {
                let limit = state.node_ws.max_message_bytes.min(MAX_WS_MESSAGE_BYTES);
                if t.len() > limit {
                    break;
                }
                t.to_string()
            }
            Message::Close(_) => break,
            _ => continue,
        };

        if session.is_none() {
            let parsed = match parse_message(&text) {
                Ok(NodeMessage::Register(reg)) => reg,
                Ok(_) => break,
                Err(e) => {
                    let _ = send_json(
                        &tx,
                        &NodeMessage::Error {
                            message: format!("invalid json: {e}"),
                        },
                    )
                    .await;
                    break;
                }
            };
            match handle_register(&state, &tx, parsed).await {
                Ok((host_id, session_id)) => {
                    pending_guard.take();
                    session = Some((host_id, session_id));
                }
                Err(resp) => {
                    let _ = send_json(&tx, &resp).await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    break;
                }
            }
            continue;
        }

        let Some((host_id, session_id)) = session.as_ref() else {
            break;
        };
        let host_id = host_id.clone();
        let session_id = *session_id;

        let parsed = match parse_message(&text) {
            Ok(m) => m,
            Err(e) => {
                let _ = send_json(
                    &tx,
                    &NodeMessage::Error {
                        message: format!("invalid json: {e}"),
                    },
                )
                .await;
                continue;
            }
        };

        match parsed {
            NodeMessage::Register(_) => {
                let _ = send_json(
                    &tx,
                    &NodeMessage::Error {
                        message: "already registered".into(),
                    },
                )
                .await;
            }
            NodeMessage::Heartbeat(hb) => {
                if let Err(e) = apply_heartbeat(&state, &host_id, session_id, hb).await {
                    let _ = send_json(&tx, &NodeMessage::Error { message: e }).await;
                } else {
                    let _ = send_json(&tx, &NodeMessage::HeartbeatAck).await;
                }
            }
            NodeMessage::InstanceStatusReport(report) => {
                state.nodes.touch(&host_id, session_id).await;
                let lock =
                    crate::node::lifecycle::instance_lifecycle_mutex(&state, &report.instance_id)
                        .await;
                let _guard = lock.lock().await;
                match crate::node::lifecycle::apply_instance_status_report(
                    &state, &host_id, &report,
                )
                .await
                {
                    Ok(()) => {
                        if !report.report_id.is_empty() {
                            let _ = send_json(
                                &tx,
                                &NodeMessage::InstanceStatusReportAck {
                                    report_id: report.report_id.clone(),
                                },
                            )
                            .await;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(%e, instance_id = %report.instance_id, "status report apply failed");
                    }
                }
            }
            NodeMessage::InstanceStatusReportAck { .. } => {}
            NodeMessage::CommandAck(ack) => {
                state.nodes.touch(&host_id, session_id).await;
                let instance_id = state
                    .node_commands
                    .peek_instance_for_ack(&ack.command_id)
                    .await;
                let lock = if let Some(id) = instance_id.as_deref() {
                    crate::node::lifecycle::instance_lifecycle_mutex(&state, id).await
                } else {
                    Arc::new(tokio::sync::Mutex::new(()))
                };
                let _guard = lock.lock().await;
                if let Err(e) = crate::node::lifecycle::on_command_ack(&state, &host_id, &ack).await
                {
                    tracing::warn!(%e, command_id = %ack.command_id, "command ack failed");
                }
            }
            other => {
                let _ = send_json(
                    &tx,
                    &NodeMessage::Error {
                        message: format!("unexpected message from node: {other:?}"),
                    },
                )
                .await;
            }
        }
    }

    if let Some((host_id, session_id)) = session {
        if state
            .nodes
            .unregister_if_current(&host_id, session_id)
            .await
        {
            let _ = mark_offline(&state, &host_id).await;
        }
    }
    forward.abort();
}

struct PendingRelease<'a>(&'a crate::node::NodeHub);

impl Drop for PendingRelease<'_> {
    fn drop(&mut self) {
        self.0.release_unauthenticated_slot();
    }
}

async fn send_json(tx: &mpsc::Sender<HubOutbound>, msg: &NodeMessage) -> Result<(), String> {
    let json = encode_message(msg).map_err(|e| e.to_string())?;
    tx.send(HubOutbound::Text(json))
        .await
        .map_err(|e| e.to_string())
}

async fn handle_register(
    state: &ControllerState,
    tx: &mpsc::Sender<HubOutbound>,
    reg: RegisterNode,
) -> Result<(String, u64), NodeMessage> {
    if reg.host_id.is_empty() || reg.token.is_empty() {
        return Err(NodeMessage::RegisterAck {
            ok: false,
            error: Some("host_id and token required".into()),
        });
    }

    let existing = match state.store.get_node(&reg.host_id).await {
        Ok(n) => n,
        Err(carton_store::StoreError::NotFound) => {
            return Err(NodeMessage::RegisterAck {
                ok: false,
                error: Some("node not enrolled".into()),
            });
        }
        Err(_) => {
            return Err(NodeMessage::RegisterAck {
                ok: false,
                error: Some("store error".into()),
            });
        }
    };

    let Some(hash) = existing.token_hash.as_deref() else {
        return Err(NodeMessage::RegisterAck {
            ok: false,
            error: Some("node not enrolled".into()),
        });
    };
    if !verify_node_token(&reg.token, hash) {
        return Err(NodeMessage::RegisterAck {
            ok: false,
            error: Some("invalid token".into()),
        });
    }

    let record = NodeRecord {
        host_id: reg.host_id.clone(),
        kvm: reg.kvm,
        vcpu_free: reg.vcpu_free,
        mem_mb_free: reg.mem_mb_free,
        vcpu_reserved: existing.vcpu_reserved,
        mem_mb_reserved: existing.mem_mb_reserved,
        instances_running: reg.instances_running,
        schedulable: true,
        last_seen: Utc::now(),
        token_hash: existing.token_hash,
    };
    if state.store.upsert_node(record).await.is_err() {
        return Err(NodeMessage::RegisterAck {
            ok: false,
            error: Some("failed to persist node".into()),
        });
    }

    let session_id = state.nodes.register(reg.host_id.clone(), tx.clone()).await;
    state.nodes.touch(&reg.host_id, session_id).await;
    send_json(
        tx,
        &NodeMessage::RegisterAck {
            ok: true,
            error: None,
        },
    )
    .await
    .map_err(|e| NodeMessage::RegisterAck {
        ok: false,
        error: Some(e),
    })?;
    crate::node::lifecycle::replay_queued_node_intents(state, &reg.host_id).await;
    Ok((reg.host_id, session_id))
}

async fn apply_heartbeat(
    state: &ControllerState,
    host_id: &str,
    session_id: u64,
    hb: NodeHeartbeat,
) -> Result<(), String> {
    state.nodes.touch(host_id, session_id).await;
    let mut node = state
        .store
        .get_node(host_id)
        .await
        .map_err(|_| "unknown node".to_string())?;
    node.kvm = hb.kvm;
    node.vcpu_free = hb.vcpu_free;
    node.mem_mb_free = hb.mem_mb_free;
    node.instances_running = hb.instances_running;
    node.last_seen = Utc::now();
    state
        .store
        .upsert_node(node)
        .await
        .map_err(|e| e.to_string())
}

pub(crate) async fn mark_offline(state: &ControllerState, host_id: &str) -> Result<(), String> {
    let mut node = state
        .store
        .get_node(host_id)
        .await
        .map_err(|_| "unknown node".to_string())?;
    node.schedulable = false;
    node.last_seen = Utc::now();
    state
        .store
        .upsert_node(node)
        .await
        .map_err(|e| e.to_string())
}

pub(crate) async fn run_node_watchdog(state: ControllerState) {
    let interval = Duration::from_secs(state.node_ws.node_heartbeat_timeout_secs / 2)
        .max(Duration::from_secs(5));
    loop {
        tokio::time::sleep(interval).await;
        let max_idle = Duration::from_secs(state.node_ws.node_heartbeat_timeout_secs);
        let stale = state.nodes.sweep_stale(max_idle).await;
        for (host_id, session_id) in stale {
            if state.nodes.evict_stale_session(&host_id, session_id).await {
                let _ = mark_offline(&state, &host_id).await;
            }
        }
    }
}

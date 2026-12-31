use axum::extract::ws::{Message, WebSocket};
use axum::extract::{State, WebSocketUpgrade};
use axum::response::IntoResponse;
use carton_node_protocol::{
    encode_message, parse_message, NodeHeartbeat, NodeMessage, RegisterNode,
};
use carton_store::NodeRecord;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;

use crate::node_token::{token_fingerprint, verify_node_token};
use crate::state::ControllerState;

pub async fn node_connect_ws(
    State(state): State<ControllerState>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_node_socket(state, socket))
}

async fn handle_node_socket(state: ControllerState, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = mpsc::channel::<String>(32);
    let mut registered_id: Option<String> = None;

    let forward = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = stream.next().await {
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Close(_) => break,
            _ => continue,
        };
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
            NodeMessage::Register(reg) => match handle_register(&state, &tx, reg).await {
                Ok(host_id) => registered_id = Some(host_id),
                Err(resp) => {
                    let _ = send_json(&tx, &resp).await;
                    break;
                }
            },
            NodeMessage::Heartbeat(hb) => {
                if let Some(host_id) = registered_id.as_deref() {
                    if let Err(e) = apply_heartbeat(&state, host_id, hb).await {
                        let _ = send_json(&tx, &NodeMessage::Error { message: e }).await;
                    } else {
                        let _ = send_json(&tx, &NodeMessage::HeartbeatAck).await;
                    }
                }
            }
            NodeMessage::InstanceStatusReport(report) => {
                tracing::info!(
                    instance_id = %report.instance_id,
                    status = %report.status,
                    "node instance status report"
                );
            }
            NodeMessage::CommandAck(ack) => {
                tracing::debug!(command_id = %ack.command_id, ok = ack.ok, "node command ack");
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

    if let Some(host_id) = registered_id.as_deref() {
        state.nodes.unregister(host_id).await;
        let _ = mark_offline(&state, host_id).await;
    }
    forward.abort();
}

async fn send_json(tx: &mpsc::Sender<String>, msg: &NodeMessage) -> Result<(), String> {
    let json = encode_message(msg).map_err(|e| e.to_string())?;
    tx.send(json).await.map_err(|e| e.to_string())
}

async fn handle_register(
    state: &ControllerState,
    tx: &mpsc::Sender<String>,
    reg: RegisterNode,
) -> Result<String, NodeMessage> {
    if reg.host_id.is_empty() || reg.token.is_empty() {
        return Err(NodeMessage::RegisterAck {
            ok: false,
            error: Some("host_id and token required".into()),
        });
    }

    let fp = token_fingerprint(&reg.token);
    let node_result = state.store.get_node(&reg.host_id).await;
    match node_result {
        Ok(existing) => {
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
        }
        Err(carton_store::StoreError::NotFound) => {
            // First connect enrolls the presented token.
        }
        Err(_) => {
            return Err(NodeMessage::RegisterAck {
                ok: false,
                error: Some("store error".into()),
            });
        }
    }

    let record = NodeRecord {
        host_id: reg.host_id.clone(),
        kvm: reg.kvm,
        vcpu_free: reg.vcpu_free,
        mem_mb_free: reg.mem_mb_free,
        instances_running: reg.instances_running,
        schedulable: true,
        last_seen: Utc::now(),
        token_hash: Some(fp),
    };
    if state.store.upsert_node(record).await.is_err() {
        return Err(NodeMessage::RegisterAck {
            ok: false,
            error: Some("failed to persist node".into()),
        });
    }

    state.nodes.register(reg.host_id.clone(), tx.clone()).await;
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
    Ok(reg.host_id)
}

async fn apply_heartbeat(
    state: &ControllerState,
    host_id: &str,
    hb: NodeHeartbeat,
) -> Result<(), String> {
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
    node.schedulable = true;
    state
        .store
        .upsert_node(node)
        .await
        .map_err(|e| e.to_string())
}

async fn mark_offline(state: &ControllerState, host_id: &str) -> Result<(), String> {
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

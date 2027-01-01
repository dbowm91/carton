use std::collections::HashMap;

use carton_core::InstanceId;
use carton_node_protocol::CommandAck;
use carton_store::{NodeIntentKind, NodePendingCommandRow, SharedStore};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeInstanceIntent {
    Stop,
    Delete,
}

impl From<NodeInstanceIntent> for NodeIntentKind {
    fn from(value: NodeInstanceIntent) -> Self {
        match value {
            NodeInstanceIntent::Stop => NodeIntentKind::Stop,
            NodeInstanceIntent::Delete => NodeIntentKind::Delete,
        }
    }
}

impl From<NodeIntentKind> for NodeInstanceIntent {
    fn from(value: NodeIntentKind) -> Self {
        match value {
            NodeIntentKind::Stop => NodeInstanceIntent::Stop,
            NodeIntentKind::Delete => NodeInstanceIntent::Delete,
        }
    }
}

#[derive(Debug, Clone)]
struct PendingByCommand {
    instance_id: InstanceId,
    host_id: String,
    intent: NodeInstanceIntent,
}

pub struct NodeCommandTracker {
    store: SharedStore,
    by_command: RwLock<HashMap<String, PendingByCommand>>,
    queued_for_host: RwLock<HashMap<String, Vec<QueuedIntent>>>,
}

#[derive(Debug, Clone)]
pub struct QueuedIntent {
    pub instance_id: InstanceId,
    pub intent: NodeInstanceIntent,
    pub command_id: String,
}

impl NodeCommandTracker {
    pub fn new(store: SharedStore) -> Self {
        Self {
            store,
            by_command: RwLock::new(HashMap::new()),
            queued_for_host: RwLock::new(HashMap::new()),
        }
    }

    async fn persist_pending(
        &self,
        command_id: &str,
        host_id: &str,
        instance_id: &InstanceId,
        intent: NodeInstanceIntent,
    ) {
        let row = NodePendingCommandRow {
            command_id: command_id.to_string(),
            host_id: host_id.to_string(),
            instance_id: instance_id.clone(),
            intent: intent.into(),
        };
        if let Err(err) = self.store.upsert_node_pending_command(&row).await {
            tracing::warn!(%err, command_id, "failed to persist node pending command");
        }
    }

    pub async fn register_dispatch(
        &self,
        command_id: String,
        host_id: &str,
        instance_id: &InstanceId,
        intent: NodeInstanceIntent,
    ) {
        self.persist_pending(&command_id, host_id, instance_id, intent)
            .await;
        self.by_command.write().await.insert(
            command_id,
            PendingByCommand {
                instance_id: instance_id.clone(),
                host_id: host_id.to_string(),
                intent,
            },
        );
    }

    pub async fn queue_for_offline_host(
        &self,
        host_id: &str,
        instance_id: &InstanceId,
        intent: NodeInstanceIntent,
        command_id: String,
    ) {
        self.persist_pending(&command_id, host_id, instance_id, intent)
            .await;
        self.queued_for_host
            .write()
            .await
            .entry(host_id.to_string())
            .or_default()
            .push(QueuedIntent {
                instance_id: instance_id.clone(),
                intent,
                command_id,
            });
    }

    pub async fn drain_queued(&self, host_id: &str) -> Vec<QueuedIntent> {
        let mut out = self
            .queued_for_host
            .write()
            .await
            .remove(host_id)
            .unwrap_or_default();
        if let Ok(rows) = self
            .store
            .list_node_pending_commands_for_host(host_id)
            .await
        {
            for row in rows {
                if out.iter().any(|q| q.command_id == row.command_id) {
                    continue;
                }
                if self.by_command.read().await.contains_key(&row.command_id) {
                    continue;
                }
                out.push(QueuedIntent {
                    instance_id: row.instance_id,
                    intent: row.intent.into(),
                    command_id: row.command_id,
                });
            }
        }
        out
    }

    pub async fn peek_instance_for_ack(&self, command_id: &str) -> Option<String> {
        self.by_command
            .read()
            .await
            .get(command_id)
            .map(|p| p.instance_id.as_str().to_string())
    }

    pub async fn take_on_ack(
        &self,
        host_id: &str,
        ack: &CommandAck,
    ) -> Option<(InstanceId, NodeInstanceIntent)> {
        if !ack.ok {
            return None;
        }
        let pending = self.by_command.write().await.remove(&ack.command_id)?;
        if pending.host_id != host_id {
            return None;
        }
        if let Err(err) = self
            .store
            .delete_node_pending_command(&ack.command_id)
            .await
        {
            tracing::warn!(%err, command_id = %ack.command_id, "failed to delete pending command row");
        }
        Some((pending.instance_id, pending.intent))
    }

    pub async fn requeue_after_dispatch_failure(&self, host_id: &str, item: QueuedIntent) {
        self.persist_pending(&item.command_id, host_id, &item.instance_id, item.intent)
            .await;
        self.queued_for_host
            .write()
            .await
            .entry(host_id.to_string())
            .or_default()
            .push(item);
    }
}

use std::collections::HashMap;

use carton_core::InstanceId;
use carton_node_protocol::CommandAck;
use carton_store::{NodeIntentKind, NodePendingCommandRow, SharedStore};
use chrono::{DateTime, Utc};
use tokio::sync::RwLock;

/// Re-dispatch when a command was sent but never acked.
#[cfg(test)]
const UNACKED_RETRY_SECS: i64 = 1;
#[cfg(not(test))]
const UNACKED_RETRY_SECS: i64 = 30;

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
    next_retry_at: Option<DateTime<Utc>>,
    dispatch_failures: u32,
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

    fn row_from_pending(command_id: &str, pending: &PendingByCommand) -> NodePendingCommandRow {
        NodePendingCommandRow {
            command_id: command_id.to_string(),
            host_id: pending.host_id.clone(),
            instance_id: pending.instance_id.clone(),
            intent: pending.intent.into(),
            dispatch_failures: pending.dispatch_failures,
            next_retry_at: pending.next_retry_at,
        }
    }

    async fn persist_row(&self, command_id: &str, pending: &PendingByCommand) {
        let row = Self::row_from_pending(command_id, pending);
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
        let mut guard = self.by_command.write().await;
        let entry = guard
            .entry(command_id.clone())
            .or_insert_with(|| PendingByCommand {
                instance_id: instance_id.clone(),
                host_id: host_id.to_string(),
                intent,
                next_retry_at: None,
                dispatch_failures: 0,
            });
        entry.host_id = host_id.to_string();
        entry.instance_id = instance_id.clone();
        entry.intent = intent;
        let snapshot = entry.clone();
        drop(guard);
        self.persist_row(&command_id, &snapshot).await;
    }

    pub async fn mark_command_sent(&self, command_id: &str) {
        let mut guard = self.by_command.write().await;
        let Some(pending) = guard.get_mut(command_id) else {
            return;
        };
        pending.next_retry_at = Some(Utc::now() + chrono::Duration::seconds(UNACKED_RETRY_SECS));
        let snapshot = pending.clone();
        drop(guard);
        self.persist_row(command_id, &snapshot).await;
    }

    pub async fn queue_for_offline_host(
        &self,
        host_id: &str,
        instance_id: &InstanceId,
        intent: NodeInstanceIntent,
        command_id: String,
    ) {
        self.register_dispatch(command_id.clone(), host_id, instance_id, intent)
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
                {
                    let mut guard = self.by_command.write().await;
                    guard
                        .entry(row.command_id.clone())
                        .or_insert_with(|| PendingByCommand {
                            instance_id: row.instance_id.clone(),
                            host_id: row.host_id.clone(),
                            intent: row.intent.into(),
                            next_retry_at: row.next_retry_at,
                            dispatch_failures: row.dispatch_failures,
                        });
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
        let mut guard = self.by_command.write().await;
        let pending = guard.get_mut(&ack.command_id)?;
        if pending.host_id != host_id {
            tracing::warn!(
                command_id = %ack.command_id,
                expected = %pending.host_id,
                got = %host_id,
                "command ack from wrong node; keeping pending"
            );
            return None;
        }
        if !ack.ok {
            pending.dispatch_failures = pending.dispatch_failures.saturating_add(1);
            let secs = (1u64 << pending.dispatch_failures.min(6)).min(60);
            pending.next_retry_at = Some(Utc::now() + chrono::Duration::seconds(secs as i64));
            let snapshot = pending.clone();
            let command_id = ack.command_id.clone();
            drop(guard);
            self.persist_row(&command_id, &snapshot).await;
            tracing::warn!(
                command_id = %command_id,
                instance_id = %snapshot.instance_id,
                ?snapshot.intent,
                retry_secs = secs,
                "node command failed; scheduled retry"
            );
            return None;
        }
        let pending = guard.remove(&ack.command_id)?;
        drop(guard);
        if let Err(err) = self
            .store
            .delete_node_pending_command(&ack.command_id)
            .await
        {
            tracing::warn!(%err, command_id = %ack.command_id, "failed to delete pending command row");
        }
        Some((pending.instance_id, pending.intent))
    }

    pub async fn due_retries(&self) -> Vec<(String, QueuedIntent)> {
        let now = Utc::now();
        let guard = self.by_command.read().await;
        guard
            .iter()
            .filter_map(|(command_id, pending)| {
                if pending.next_retry_at.is_some_and(|t| t > now) {
                    return None;
                }
                Some((
                    pending.host_id.clone(),
                    QueuedIntent {
                        instance_id: pending.instance_id.clone(),
                        intent: pending.intent,
                        command_id: command_id.clone(),
                    },
                ))
            })
            .collect()
    }

    pub async fn note_dispatch_failure(&self, command_id: &str) {
        let mut guard = self.by_command.write().await;
        let Some(p) = guard.get_mut(command_id) else {
            return;
        };
        p.dispatch_failures = p.dispatch_failures.saturating_add(1);
        let secs = (1u64 << p.dispatch_failures.min(6)).min(60);
        p.next_retry_at = Some(Utc::now() + chrono::Duration::seconds(secs as i64));
        let snapshot = p.clone();
        drop(guard);
        self.persist_row(command_id, &snapshot).await;
    }

    pub async fn requeue_after_dispatch_failure(&self, host_id: &str, item: QueuedIntent) {
        self.queued_for_host
            .write()
            .await
            .entry(host_id.to_string())
            .or_default()
            .push(item);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_store::InMemoryStore;
    use std::sync::Arc;

    #[tokio::test]
    async fn sent_stop_without_ack_becomes_due_for_redispatch() {
        let store: SharedStore = Arc::new(InMemoryStore::default());
        let tracker = NodeCommandTracker::new(store);
        let id = InstanceId::new_random();
        tracker
            .register_dispatch("cmd-sent".into(), "worker-a", &id, NodeInstanceIntent::Stop)
            .await;
        tracker.mark_command_sent("cmd-sent").await;
        assert!(tracker.due_retries().await.is_empty());
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        let retries = tracker.due_retries().await;
        assert_eq!(retries.len(), 1);
        assert_eq!(retries[0].1.command_id, "cmd-sent");
    }

    #[tokio::test]
    async fn pending_without_next_retry_is_due_immediately() {
        let store: SharedStore = Arc::new(InMemoryStore::default());
        let tracker = NodeCommandTracker::new(store);
        let id = InstanceId::new_random();
        tracker
            .register_dispatch("cmd-open".into(), "worker-a", &id, NodeInstanceIntent::Stop)
            .await;
        assert_eq!(tracker.due_retries().await.len(), 1);
    }
}

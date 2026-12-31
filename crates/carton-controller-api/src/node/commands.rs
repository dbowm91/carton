use std::collections::HashMap;

use carton_core::InstanceId;
use carton_node_protocol::CommandAck;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeInstanceIntent {
    Stop,
    Delete,
}

#[derive(Debug, Clone)]
struct PendingByCommand {
    instance_id: InstanceId,
    host_id: String,
    intent: NodeInstanceIntent,
}

#[derive(Debug, Default)]
pub struct NodeCommandTracker {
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
    pub async fn register_dispatch(
        &self,
        command_id: String,
        host_id: &str,
        instance_id: &InstanceId,
        intent: NodeInstanceIntent,
    ) {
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
        self.queued_for_host
            .write()
            .await
            .remove(host_id)
            .unwrap_or_default()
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
        Some((pending.instance_id, pending.intent))
    }
}

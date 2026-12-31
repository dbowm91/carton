use std::collections::HashMap;
use std::sync::Arc;

use carton_node_protocol::{encode_message, NodeMessage};
use tokio::sync::{mpsc, RwLock};

#[derive(Clone)]
pub struct NodeHub {
    inner: Arc<RwLock<HashMap<String, mpsc::Sender<String>>>>,
}

impl Default for NodeHub {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeHub {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn register(&self, host_id: String, tx: mpsc::Sender<String>) {
        let mut guard = self.inner.write().await;
        guard.insert(host_id, tx);
    }

    pub async fn unregister(&self, host_id: &str) {
        let mut guard = self.inner.write().await;
        guard.remove(host_id);
    }

    pub async fn is_connected(&self, host_id: &str) -> bool {
        self.inner.read().await.contains_key(host_id)
    }

    pub async fn connected_host_ids(&self) -> Vec<String> {
        self.inner.read().await.keys().cloned().collect()
    }

    pub async fn send(&self, host_id: &str, msg: &NodeMessage) -> Result<(), String> {
        let tx = self
            .inner
            .read()
            .await
            .get(host_id)
            .cloned()
            .ok_or_else(|| format!("node {host_id} not connected"))?;
        let json = encode_message(msg).map_err(|e| e.to_string())?;
        tx.send(json).await.map_err(|e| e.to_string())
    }
}

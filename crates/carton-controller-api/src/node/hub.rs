use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use carton_node_protocol::{encode_message, NodeMessage};
use tokio::sync::{mpsc, RwLock};

#[derive(Debug)]
pub enum HubOutbound {
    Text(String),
    Close,
}

struct ActiveSession {
    session_id: u64,
    tx: mpsc::Sender<HubOutbound>,
    last_activity: Instant,
}

#[derive(Clone)]
pub struct NodeHub {
    inner: Arc<RwLock<HashMap<String, ActiveSession>>>,
    pending: Arc<AtomicUsize>,
    next_session_id: Arc<AtomicU64>,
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
            pending: Arc::new(AtomicUsize::new(0)),
            next_session_id: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn try_admit_unauthenticated(&self, max: usize) -> bool {
        loop {
            let cur = self.pending.load(Ordering::Acquire);
            if cur >= max {
                return false;
            }
            if self
                .pending
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    pub fn release_unauthenticated_slot(&self) {
        let _ = self
            .pending
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
    }

    pub async fn register(&self, host_id: String, tx: mpsc::Sender<HubOutbound>) -> u64 {
        let session_id = self.next_session_id.fetch_add(1, Ordering::AcqRel);
        let session = ActiveSession {
            session_id,
            tx,
            last_activity: Instant::now(),
        };
        let mut guard = self.inner.write().await;
        guard.insert(host_id, session);
        session_id
    }

    pub async fn touch(&self, host_id: &str, session_id: u64) {
        let mut guard = self.inner.write().await;
        if let Some(s) = guard.get_mut(host_id) {
            if s.session_id == session_id {
                s.last_activity = Instant::now();
            }
        }
    }

    pub async fn unregister_if_current(&self, host_id: &str, session_id: u64) -> bool {
        let mut guard = self.inner.write().await;
        if guard
            .get(host_id)
            .is_some_and(|s| s.session_id == session_id)
        {
            guard.remove(host_id);
            true
        } else {
            false
        }
    }

    pub async fn disconnect_host(&self, host_id: &str) {
        let tx = {
            let mut guard = self.inner.write().await;
            guard.remove(host_id).map(|s| s.tx)
        };
        if let Some(tx) = tx {
            let _ = tx.send(HubOutbound::Close).await;
        }
    }

    pub async fn is_connected(&self, host_id: &str) -> bool {
        self.inner.read().await.contains_key(host_id)
    }

    pub async fn connected_host_ids(&self) -> Vec<String> {
        self.inner.read().await.keys().cloned().collect()
    }

    pub async fn sweep_stale(&self, max_idle: Duration) -> Vec<(String, u64)> {
        let now = Instant::now();
        self.inner
            .read()
            .await
            .iter()
            .filter(|(_, s)| now.duration_since(s.last_activity) > max_idle)
            .map(|(h, s)| (h.clone(), s.session_id))
            .collect()
    }

    pub async fn disconnect_if_session(&self, host_id: &str, session_id: u64) {
        let _ = self.evict_stale_session(host_id, session_id).await;
    }

    /// Close `session_id` when it is still current; returns true when the store should mark offline.
    pub async fn evict_stale_session(&self, host_id: &str, session_id: u64) -> bool {
        let tx = {
            let mut guard = self.inner.write().await;
            match guard.get(host_id) {
                Some(s) if s.session_id == session_id => guard.remove(host_id).map(|s| s.tx),
                Some(_) => return false,
                None => return true,
            }
        };
        if let Some(tx) = tx {
            let _ = tx.send(HubOutbound::Close).await;
        }
        !self.is_connected(host_id).await
    }

    pub async fn send(&self, host_id: &str, msg: &NodeMessage) -> Result<(), String> {
        let tx = self
            .inner
            .read()
            .await
            .get(host_id)
            .map(|s| s.tx.clone())
            .ok_or_else(|| format!("node {host_id} not connected"))?;
        let json = encode_message(msg).map_err(|e| e.to_string())?;
        tx.send(HubOutbound::Text(json))
            .await
            .map_err(|e| e.to_string())
    }
}

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use async_trait::async_trait;
use carton_events::{CartonEvent, StoredEvent};
use tokio::sync::broadcast;

use carton_core::{ArtifactId, InstanceId, RunId, SessionId};

use crate::events::{event_age, EventRetention};
use crate::traits::{
    ArtifactRecord, InstanceRecord, NodeRecord, RunRecord, SessionRecord, Store, StoreError,
};

const EVENT_BROADCAST_CAPACITY: usize = 256;

pub struct InMemoryStore {
    artifacts: RwLock<HashMap<String, ArtifactRecord>>,
    instances: RwLock<HashMap<String, InstanceRecord>>,
    runs: RwLock<HashMap<String, RunRecord>>,
    sessions: RwLock<HashMap<String, SessionRecord>>,
    nodes: RwLock<HashMap<String, NodeRecord>>,
    events: RwLock<Vec<StoredEvent>>,
    next_event_id: AtomicU64,
    event_tx: broadcast::Sender<StoredEvent>,
    retention: EventRetention,
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::new(EventRetention::default())
    }
}

impl InMemoryStore {
    pub fn new(retention: EventRetention) -> Self {
        let (event_tx, _) = broadcast::channel(EVENT_BROADCAST_CAPACITY);
        Self {
            artifacts: RwLock::new(HashMap::new()),
            instances: RwLock::new(HashMap::new()),
            runs: RwLock::new(HashMap::new()),
            sessions: RwLock::new(HashMap::new()),
            nodes: RwLock::new(HashMap::new()),
            events: RwLock::new(Vec::new()),
            next_event_id: AtomicU64::new(0),
            event_tx,
            retention,
        }
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<StoredEvent> {
        self.event_tx.subscribe()
    }

    fn append_event_inner(&self, event: CartonEvent) -> Result<StoredEvent, StoreError> {
        let id = self.next_event_id.fetch_add(1, Ordering::SeqCst) + 1;
        let stored = StoredEvent { id, payload: event };
        let mut guard = self
            .events
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        guard.push(stored.clone());
        while guard.len() > 1 {
            let oldest = guard.first().expect("len > 1");
            let age = event_age(&oldest.payload);
            if self.retention.trim_threshold(guard.len(), Some(age)) {
                guard.remove(0);
            } else {
                break;
            }
        }
        drop(guard);
        let _ = self.event_tx.send(stored.clone());
        Ok(stored)
    }

    fn list_events_after_inner(
        &self,
        after_id: Option<u64>,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StoreError> {
        let guard = self
            .events
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let after = after_id.unwrap_or(0);
        let out: Vec<StoredEvent> = guard
            .iter()
            .filter(|e| e.id > after)
            .take(limit)
            .cloned()
            .collect();
        Ok(out)
    }
}

#[async_trait]
impl Store for InMemoryStore {
    fn subscribe_events(&self) -> broadcast::Receiver<StoredEvent> {
        self.event_tx.subscribe()
    }

    async fn insert_artifact(&self, record: ArtifactRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.artifacts
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_artifact(&self, id: &ArtifactId) -> Result<ArtifactRecord, StoreError> {
        self.artifacts
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn insert_instance(&self, record: InstanceRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.instances
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_instance(&self, id: &InstanceId) -> Result<InstanceRecord, StoreError> {
        self.instances
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn update_instance(&self, record: InstanceRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        let mut guard = self
            .instances
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        use std::collections::hash_map::Entry;
        match guard.entry(id) {
            Entry::Occupied(mut slot) => {
                slot.insert(record);
                Ok(())
            }
            Entry::Vacant(_) => Err(StoreError::NotFound),
        }
    }

    async fn list_instances(&self) -> Result<Vec<InstanceRecord>, StoreError> {
        let guard = self
            .instances
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(guard.values().cloned().collect())
    }

    async fn count_instances_for_tenant(&self, tenant: &str) -> Result<u32, StoreError> {
        use carton_wire::InstanceStatus;
        let guard = self
            .instances
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        let count = guard
            .values()
            .filter(|r| {
                r.0.tenant == tenant
                    && r.0.status != InstanceStatus::Failed
                    && r.0.status != InstanceStatus::Stopped
            })
            .count() as u32;
        Ok(count)
    }

    async fn insert_run(&self, record: RunRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.runs
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_run(&self, id: &RunId) -> Result<RunRecord, StoreError> {
        self.runs
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn insert_session(&self, record: SessionRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.sessions
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_session(&self, id: &SessionId) -> Result<SessionRecord, StoreError> {
        self.sessions
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn delete_session(&self, id: &SessionId) -> Result<(), StoreError> {
        self.sessions
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .remove(id.as_str())
            .map(|_| ())
            .ok_or(StoreError::NotFound)
    }

    async fn upsert_node(&self, node: NodeRecord) -> Result<(), StoreError> {
        self.nodes
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(node.host_id.clone(), node);
        Ok(())
    }

    async fn get_node(&self, host_id: &str) -> Result<NodeRecord, StoreError> {
        self.nodes
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(host_id)
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn list_nodes(&self) -> Result<Vec<NodeRecord>, StoreError> {
        let guard = self
            .nodes
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        Ok(guard.values().cloned().collect())
    }

    async fn append_event(&self, event: CartonEvent) -> Result<StoredEvent, StoreError> {
        self.append_event_inner(event)
    }

    async fn list_events_after(
        &self,
        after_id: Option<u64>,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StoreError> {
        self.list_events_after_inner(after_id, limit)
    }
}

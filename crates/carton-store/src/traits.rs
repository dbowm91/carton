use async_trait::async_trait;

use carton_core::{ArtifactId, InstanceId, RunId, SessionId};
use carton_events::{CartonEvent, StoredEvent};
use carton_wire::{ArtifactResponse, InstanceResponse, RunResponse, SessionResponse};
use chrono::{DateTime, Utc};
use tokio::sync::broadcast;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("not found")]
    NotFound,
    #[error("{0}")]
    Conflict(String),
    #[error("internal: {0}")]
    Internal(String),
}

#[derive(Debug, Clone)]
pub struct ArtifactRecord(pub ArtifactResponse);

#[derive(Debug, Clone)]
pub struct InstanceRecord(pub InstanceResponse);

#[derive(Debug, Clone)]
pub struct RunRecord(pub RunResponse);

#[derive(Debug, Clone)]
pub struct SessionRecord(pub SessionResponse);

#[derive(Debug, Clone)]
pub struct NodeRecord {
    pub host_id: String,
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    pub instances_running: u32,
    pub schedulable: bool,
    pub last_seen: DateTime<Utc>,
    /// bcrypt or similar hash of the node enrollment secret (never store plaintext).
    pub token_hash: Option<String>,
}

#[async_trait]
pub trait Store: Send + Sync {
    fn subscribe_events(&self) -> broadcast::Receiver<StoredEvent>;

    async fn insert_artifact(&self, record: ArtifactRecord) -> Result<(), StoreError>;
    async fn get_artifact(&self, id: &ArtifactId) -> Result<ArtifactRecord, StoreError>;

    async fn insert_instance(&self, record: InstanceRecord) -> Result<(), StoreError>;
    async fn get_instance(&self, id: &InstanceId) -> Result<InstanceRecord, StoreError>;
    async fn update_instance(&self, record: InstanceRecord) -> Result<(), StoreError>;
    async fn list_instances(&self) -> Result<Vec<InstanceRecord>, StoreError>;
    async fn count_instances_for_tenant(&self, tenant: &str) -> Result<u32, StoreError>;

    async fn insert_run(&self, record: RunRecord) -> Result<(), StoreError>;
    async fn get_run(&self, id: &RunId) -> Result<RunRecord, StoreError>;

    async fn insert_session(&self, record: SessionRecord) -> Result<(), StoreError>;
    async fn get_session(&self, id: &SessionId) -> Result<SessionRecord, StoreError>;
    async fn delete_session(&self, id: &SessionId) -> Result<(), StoreError>;

    async fn upsert_node(&self, node: NodeRecord) -> Result<(), StoreError>;
    async fn get_node(&self, host_id: &str) -> Result<NodeRecord, StoreError>;
    async fn list_nodes(&self) -> Result<Vec<NodeRecord>, StoreError>;

    /// Append to the durable outbox (monotonic `id`). Subscribers are notified after commit.
    async fn append_event(&self, event: CartonEvent) -> Result<StoredEvent, StoreError>;

    /// Events strictly after `after_id` (or from the beginning when `None`), bounded by `limit`.
    async fn list_events_after(
        &self,
        after_id: Option<u64>,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StoreError>;
}

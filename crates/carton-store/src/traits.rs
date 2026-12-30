use async_trait::async_trait;

use carton_core::{ArtifactId, InstanceId, RunId, SessionId};
use carton_events::{CartonEvent, StoredEvent};
use carton_wire::{ArtifactResponse, InstanceResponse, RunResponse, SessionResponse};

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

#[async_trait]
pub trait Store: Send + Sync {
    async fn insert_artifact(&self, record: ArtifactRecord) -> Result<(), StoreError>;
    async fn get_artifact(&self, id: &ArtifactId) -> Result<ArtifactRecord, StoreError>;

    async fn insert_instance(&self, record: InstanceRecord) -> Result<(), StoreError>;
    async fn get_instance(&self, id: &InstanceId) -> Result<InstanceRecord, StoreError>;
    async fn update_instance(&self, record: InstanceRecord) -> Result<(), StoreError>;
    async fn list_instances(&self) -> Result<Vec<InstanceRecord>, StoreError>;

    async fn insert_run(&self, record: RunRecord) -> Result<(), StoreError>;
    async fn get_run(&self, id: &RunId) -> Result<RunRecord, StoreError>;

    async fn insert_session(&self, record: SessionRecord) -> Result<(), StoreError>;
    async fn get_session(&self, id: &SessionId) -> Result<SessionRecord, StoreError>;
    async fn delete_session(&self, id: &SessionId) -> Result<(), StoreError>;

    /// Append to the durable outbox (monotonic `id`). Subscribers are notified after commit.
    async fn append_event(&self, event: CartonEvent) -> Result<StoredEvent, StoreError>;

    /// Events strictly after `after_id` (or from the beginning when `None`), bounded by `limit`.
    async fn list_events_after(
        &self,
        after_id: Option<u64>,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StoreError>;
}

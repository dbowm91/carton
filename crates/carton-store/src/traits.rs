use async_trait::async_trait;

use carton_core::{ArtifactId, InstanceId, RunId, SessionId};
use carton_events::{CartonEvent, StoredEvent};
use carton_wire::{
    ArtifactResponse, CreateInstanceRequest, InstanceResponse, RunResponse, SessionResponse,
};
use chrono::{DateTime, Utc};
use tokio::sync::broadcast;

/// Label set when an instance is logically deleted (outbox emits `InstanceDeleted` once).
pub const INSTANCE_DELETED_LABEL: &str = "carton.deleted";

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
pub struct InstanceRecord {
    pub response: InstanceResponse,
    /// vCPU reserved on `response.node_id` at placement (not exposed in API).
    pub reserved_vcpu: u32,
    pub reserved_mem_mb: u32,
}

impl InstanceRecord {
    pub fn new(response: InstanceResponse) -> Self {
        Self {
            response,
            reserved_vcpu: 0,
            reserved_mem_mb: 0,
        }
    }
}

impl From<InstanceResponse> for InstanceRecord {
    fn from(response: InstanceResponse) -> Self {
        Self::new(response)
    }
}

impl std::ops::Deref for InstanceRecord {
    type Target = InstanceResponse;

    fn deref(&self) -> &Self::Target {
        &self.response
    }
}

impl std::ops::DerefMut for InstanceRecord {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.response
    }
}

#[derive(Debug, Clone)]
pub struct RunRecord(pub RunResponse);

#[derive(Debug, Clone)]
pub struct SessionRecord(pub SessionResponse);

#[derive(Clone)]
pub struct NodeRecord {
    pub host_id: String,
    pub kvm: bool,
    pub vcpu_free: u32,
    pub mem_mb_free: u32,
    /// Capacity reserved for pending/running placements (not yet reflected in heartbeats).
    pub vcpu_reserved: u32,
    pub mem_mb_reserved: u32,
    pub instances_running: u32,
    pub schedulable: bool,
    pub last_seen: DateTime<Utc>,
    /// bcrypt or similar hash of the node enrollment secret (never store plaintext).
    pub token_hash: Option<String>,
}

impl std::fmt::Debug for NodeRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeRecord")
            .field("host_id", &self.host_id)
            .field("kvm", &self.kvm)
            .field("vcpu_free", &self.vcpu_free)
            .field("mem_mb_free", &self.mem_mb_free)
            .field("vcpu_reserved", &self.vcpu_reserved)
            .field("mem_mb_reserved", &self.mem_mb_reserved)
            .field("instances_running", &self.instances_running)
            .field("schedulable", &self.schedulable)
            .field("last_seen", &self.last_seen)
            .field(
                "token_hash",
                &self.token_hash.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Guards conditional instance writes against racing lifecycle transitions.
#[derive(Debug, Clone, Copy)]
pub enum InstanceWriteGuard {
    /// Row must not already be `stopped` (create finalize, stop, delete).
    NotStopped,
    /// Binder `live` patch only when `ready`.
    StatusReady,
    /// Node `ready` report: only from non-terminal active placement states.
    ReportReady,
    /// Node `failed` report: not from already terminal rows.
    ReportFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeIntentKind {
    Stop,
    Delete,
}

#[derive(Debug, Clone)]
pub struct NodePendingCommandRow {
    pub command_id: String,
    pub host_id: String,
    pub instance_id: InstanceId,
    pub intent: NodeIntentKind,
    pub dispatch_failures: u32,
    pub next_retry_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct InstanceLivePatch {
    pub instance_id: InstanceId,
    pub live: bool,
}

#[async_trait]
pub trait Store: Send + Sync {
    fn subscribe_events(&self) -> broadcast::Receiver<StoredEvent>;

    async fn insert_artifact(&self, record: ArtifactRecord) -> Result<(), StoreError>;
    async fn get_artifact(&self, id: &ArtifactId) -> Result<ArtifactRecord, StoreError>;

    async fn insert_instance(&self, record: InstanceRecord) -> Result<(), StoreError>;
    async fn get_instance(&self, id: &InstanceId) -> Result<InstanceRecord, StoreError>;
    async fn update_instance(&self, record: InstanceRecord) -> Result<(), StoreError>;

    /// Atomically persist the instance row and optional outbox event; broadcast after commit.
    async fn insert_instance_with_event(
        &self,
        record: InstanceRecord,
        event: Option<CartonEvent>,
    ) -> Result<Option<StoredEvent>, StoreError>;

    /// Replace instance row only when the guard matches; optional event in the same transaction.
    async fn replace_instance_guarded(
        &self,
        guard: InstanceWriteGuard,
        record: InstanceRecord,
        event: Option<CartonEvent>,
    ) -> Result<Option<StoredEvent>, StoreError>;

    /// Set `live` only when instance is `ready` (binder patch).
    async fn patch_instance_live(
        &self,
        patch: InstanceLivePatch,
        event: Option<CartonEvent>,
    ) -> Result<InstanceRecord, StoreError>;

    /// Mark stopped + clear `live` when not already stopped; returns previous row when updated.
    async fn stop_instance_row(
        &self,
        id: &InstanceId,
        event: Option<CartonEvent>,
    ) -> Result<Option<InstanceRecord>, StoreError>;

    /// Logical delete: ensures stopped, sets `carton.deleted` label, emits `InstanceDeleted` once.
    async fn delete_instance_row(
        &self,
        id: &InstanceId,
        event: CartonEvent,
    ) -> Result<(), StoreError>;
    async fn list_instances(&self) -> Result<Vec<InstanceRecord>, StoreError>;
    async fn count_instances_for_tenant(&self, tenant: &str) -> Result<u32, StoreError>;

    /// Tenant limit, scheduler pick, capacity reservation, and instance insert in one step.
    async fn place_and_insert_instance(
        &self,
        max_instances_per_tenant: u32,
        connected_host_ids: &[String],
        allow_process_local_fallback: bool,
        body: &CreateInstanceRequest,
        instance: InstanceRecord,
    ) -> Result<String, StoreError>;

    /// Undo placement reservation for an instance row (idempotent when unplaced).
    async fn release_instance_placement(&self, instance_id: &InstanceId) -> Result<(), StoreError>;

    async fn insert_run(&self, record: RunRecord) -> Result<(), StoreError>;
    async fn get_run(&self, id: &RunId) -> Result<RunRecord, StoreError>;

    async fn insert_session(&self, record: SessionRecord) -> Result<(), StoreError>;
    async fn get_session(&self, id: &SessionId) -> Result<SessionRecord, StoreError>;
    async fn delete_session(&self, id: &SessionId) -> Result<(), StoreError>;

    async fn upsert_node(&self, node: NodeRecord) -> Result<(), StoreError>;
    async fn get_node(&self, host_id: &str) -> Result<NodeRecord, StoreError>;
    async fn list_nodes(&self) -> Result<Vec<NodeRecord>, StoreError>;

    async fn upsert_node_pending_command(
        &self,
        row: &NodePendingCommandRow,
    ) -> Result<(), StoreError>;
    async fn delete_node_pending_command(&self, command_id: &str) -> Result<(), StoreError>;
    async fn list_node_pending_commands_for_host(
        &self,
        host_id: &str,
    ) -> Result<Vec<NodePendingCommandRow>, StoreError>;

    async fn mark_instance_starting(
        &self,
        instance_id: &InstanceId,
        at: DateTime<Utc>,
    ) -> Result<(), StoreError>;
    async fn clear_instance_starting(&self, instance_id: &InstanceId) -> Result<(), StoreError>;
    async fn list_instance_starting_before(
        &self,
        before: DateTime<Utc>,
    ) -> Result<Vec<(InstanceId, DateTime<Utc>)>, StoreError>;

    /// Append to the durable outbox (monotonic `id`). Subscribers are notified after commit.
    async fn append_event(&self, event: CartonEvent) -> Result<StoredEvent, StoreError>;

    /// Events strictly after `after_id` (or from the beginning when `None`), bounded by `limit`.
    async fn list_events_after(
        &self,
        after_id: Option<u64>,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StoreError>;
}

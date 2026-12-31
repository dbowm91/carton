mod events;
mod memory;
mod open;
mod placement;
mod postgres;
mod traits;

pub const PLACEMENT_VCPU_LABEL: &str = "carton.placement.vcpu";
pub const PLACEMENT_MEM_MB_LABEL: &str = "carton.placement.mem_mb";

pub use events::{clamp_event_list_limit, event_age, EventRetention, EVENT_LIST_PAGE_SIZE};
pub use memory::InMemoryStore;
pub use open::open_store;
pub use postgres::{open_postgres, PostgresStore, SharedStore};
pub use traits::INSTANCE_DELETED_LABEL;
pub use traits::{
    ArtifactRecord, InstanceLivePatch, InstanceRecord, InstanceWriteGuard, NodeRecord, RunRecord,
    SessionRecord, Store, StoreError,
};

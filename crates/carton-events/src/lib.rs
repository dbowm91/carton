use carton_core::InstanceId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CartonEvent {
    InstanceReady {
        instance_id: InstanceId,
        at: DateTime<Utc>,
    },
    InstanceDeleted {
        instance_id: InstanceId,
        at: DateTime<Utc>,
    },
    InstanceLive {
        instance_id: InstanceId,
        at: DateTime<Utc>,
    },
    BinderApplyFailed {
        reason: String,
        at: DateTime<Utc>,
    },
}

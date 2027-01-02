use std::collections::BTreeMap;

use carton_core::{InstanceId, RunId, SessionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use carton_wire::{Endpoint, InstanceFailure};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CartonEvent {
    InstanceReady {
        instance_id: InstanceId,
        endpoints: Vec<Endpoint>,
        labels: BTreeMap<String, String>,
        at: DateTime<Utc>,
    },
    InstanceFailed {
        instance_id: InstanceId,
        failure: InstanceFailure,
        at: DateTime<Utc>,
    },
    InstanceDeleted {
        instance_id: InstanceId,
        #[serde(default)]
        labels: BTreeMap<String, String>,
        at: DateTime<Utc>,
    },
    InstanceLive {
        instance_id: InstanceId,
        at: DateTime<Utc>,
    },
    BinderApplyFailed {
        instance_id: Option<InstanceId>,
        reason: String,
        at: DateTime<Utc>,
    },
    RunEndpoint {
        run_id: RunId,
        endpoints: Vec<Endpoint>,
        at: DateTime<Utc>,
    },
    SessionExpired {
        session_id: SessionId,
        at: DateTime<Utc>,
    },
}

impl CartonEvent {
    /// SSE `event:` field name (dotted vocabulary).
    pub fn sse_name(&self) -> &'static str {
        match self {
            Self::InstanceReady { .. } => "instance.ready",
            Self::InstanceFailed { .. } => "instance.failed",
            Self::InstanceDeleted { .. } => "instance.deleted",
            Self::InstanceLive { .. } => "instance.live",
            Self::BinderApplyFailed { .. } => "binder.apply_failed",
            Self::RunEndpoint { .. } => "run.endpoint",
            Self::SessionExpired { .. } => "session.expired",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvent {
    pub id: u64,
    #[serde(flatten)]
    pub payload: CartonEvent,
}

#[cfg(test)]
mod tests {
    use carton_wire::EndpointScope;

    use super::*;

    #[test]
    fn instance_ready_round_trips_json() {
        let ev = CartonEvent::InstanceReady {
            instance_id: InstanceId::new_random(),
            endpoints: vec![Endpoint {
                scheme: "http".into(),
                host: "127.0.0.1".into(),
                port: 8080,
                url: "http://127.0.0.1:8080".into(),
                scope: EndpointScope::Internal,
            }],
            labels: BTreeMap::from([("k".into(), "v".into())]),
            at: Utc::now(),
        };
        let json = serde_json::to_value(&ev).unwrap();
        assert_eq!(json["type"], "instance_ready");
        let back: CartonEvent = serde_json::from_value(json).unwrap();
        assert!(matches!(back, CartonEvent::InstanceReady { .. }));
    }
}

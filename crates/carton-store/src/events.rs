use std::time::Duration;

use carton_events::CartonEvent;

/// Maximum rows fetched per `list_events_after` call (avoids invalid SQL `LIMIT`).
pub const EVENT_LIST_PAGE_SIZE: usize = 1024;

#[derive(Debug, Clone)]
pub struct EventRetention {
    pub max_age: Duration,
    pub max_count: usize,
}

impl Default for EventRetention {
    fn default() -> Self {
        Self {
            max_age: Duration::from_secs(24 * 3600),
            max_count: 10_000,
        }
    }
}

impl EventRetention {
    pub fn trim_threshold(&self, len: usize, oldest_age: Option<Duration>) -> bool {
        if len > self.max_count {
            return true;
        }
        if let Some(age) = oldest_age {
            if age > self.max_age {
                return true;
            }
        }
        false
    }
}

pub fn event_age(event: &CartonEvent) -> Duration {
    let at = match event {
        CartonEvent::InstanceReady { at, .. }
        | CartonEvent::InstanceFailed { at, .. }
        | CartonEvent::InstanceDeleted { at, .. }
        | CartonEvent::InstanceLive { at, .. }
        | CartonEvent::BinderApplyFailed { at, .. }
        | CartonEvent::RunEndpoint { at, .. }
        | CartonEvent::SessionExpired { at, .. } => *at,
    };
    let now = chrono::Utc::now();
    (now - at).to_std().unwrap_or(Duration::ZERO)
}

pub fn clamp_event_list_limit(limit: usize) -> usize {
    limit.min(EVENT_LIST_PAGE_SIZE)
}

use chrono::Utc;

#[must_use]
pub fn current_timestamp_secs() -> u64 {
    Utc::now().timestamp().try_into().unwrap_or(0)
}

#[must_use]
pub fn current_timestamp_millis() -> u64 {
    Utc::now().timestamp_millis().try_into().unwrap_or(0)
}

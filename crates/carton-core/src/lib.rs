//! Pure domain types for Carton (no async I/O).

mod error;
mod ids;
mod tenant;
mod time;

pub use error::{AppError, AppResult};
pub use ids::{ArtifactId, InstanceId, RunId, SessionId, TenantId};
pub use tenant::Tenant;
pub use time::{current_timestamp_millis, current_timestamp_secs};

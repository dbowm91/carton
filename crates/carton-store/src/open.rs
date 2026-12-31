use std::sync::Arc;

use crate::events::EventRetention;
use crate::memory::InMemoryStore;
use crate::postgres::{open_postgres, SharedStore};
pub async fn open_store(
    backend: &str,
    database_url: Option<&str>,
    retention: EventRetention,
) -> Result<SharedStore, String> {
    match backend {
        "postgres" => {
            let url = database_url
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "postgres store requires database_url".to_string())?;
            open_postgres(url, retention)
                .await
                .map_err(|e| e.to_string())
        }
        "memory" => Ok(Arc::new(InMemoryStore::new(retention))),
        other => Err(format!("unsupported store backend {other}")),
    }
}

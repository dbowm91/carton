use std::collections::HashMap;
use std::sync::RwLock;

use async_trait::async_trait;

use carton_core::{ArtifactId, InstanceId, RunId, SessionId};

use crate::traits::{ArtifactRecord, InstanceRecord, RunRecord, SessionRecord, Store, StoreError};

#[derive(Default)]
pub struct InMemoryStore {
    artifacts: RwLock<HashMap<String, ArtifactRecord>>,
    instances: RwLock<HashMap<String, InstanceRecord>>,
    runs: RwLock<HashMap<String, RunRecord>>,
    sessions: RwLock<HashMap<String, SessionRecord>>,
}

#[async_trait]
impl Store for InMemoryStore {
    async fn insert_artifact(&self, record: ArtifactRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.artifacts
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_artifact(&self, id: &ArtifactId) -> Result<ArtifactRecord, StoreError> {
        self.artifacts
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn insert_instance(&self, record: InstanceRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.instances
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_instance(&self, id: &InstanceId) -> Result<InstanceRecord, StoreError> {
        self.instances
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn update_instance(&self, record: InstanceRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        let mut guard = self
            .instances
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?;
        use std::collections::hash_map::Entry;
        match guard.entry(id) {
            Entry::Occupied(mut slot) => {
                slot.insert(record);
                Ok(())
            }
            Entry::Vacant(_) => Err(StoreError::NotFound),
        }
    }

    async fn insert_run(&self, record: RunRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.runs
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_run(&self, id: &RunId) -> Result<RunRecord, StoreError> {
        self.runs
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn insert_session(&self, record: SessionRecord) -> Result<(), StoreError> {
        let id = record.0.id.as_str().to_string();
        self.sessions
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .insert(id, record);
        Ok(())
    }

    async fn get_session(&self, id: &SessionId) -> Result<SessionRecord, StoreError> {
        self.sessions
            .read()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .get(id.as_str())
            .cloned()
            .ok_or(StoreError::NotFound)
    }

    async fn delete_session(&self, id: &SessionId) -> Result<(), StoreError> {
        self.sessions
            .write()
            .map_err(|e| StoreError::Internal(e.to_string()))?
            .remove(id.as_str())
            .map(|_| ())
            .ok_or(StoreError::NotFound)
    }
}

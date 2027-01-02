use async_trait::async_trait;

use carton_wire::{Endpoint, InstanceFailure, ProviderRef};

use crate::context::{CreateContext, PlacementHint, ProviderJobId};
use crate::ProviderRefKind;

#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error("validation failed: {0}")]
    Validation(String),
    #[error("kvm unavailable: {0}")]
    KvmUnavailable(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
    #[error("internal: {0}")]
    Internal(String),
    #[error("instance start failed: {0:?}")]
    StartFailure(InstanceFailure),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderStatus {
    Pending,
    Running,
    Ready,
    Failed(String),
    Deleted,
}

#[derive(Debug, Clone)]
pub struct AsyncJob {
    pub id: ProviderJobId,
}

#[async_trait]
pub trait Provider: Send + Sync {
    fn kind(&self) -> ProviderRefKind;

    fn validate(&self, spec: &ProviderRef) -> Result<(), ProviderError>;

    fn plan_create(&self, ctx: &CreateContext) -> Result<PlacementHint, ProviderError>;

    async fn create(&self, ctx: CreateContext) -> Result<(AsyncJob, Vec<Endpoint>), ProviderError>;

    async fn status(&self, provider_ref: &ProviderJobId) -> Result<ProviderStatus, ProviderError>;

    async fn delete(&self, provider_ref: &ProviderJobId) -> Result<AsyncJob, ProviderError>;

    async fn endpoints(&self, provider_ref: &ProviderJobId)
        -> Result<Vec<Endpoint>, ProviderError>;
}

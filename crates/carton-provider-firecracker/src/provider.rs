use async_trait::async_trait;

use carton_provider::{
    AsyncJob, CreateContext, PlacementHint, Provider, ProviderError, ProviderJobId,
    ProviderRefKind, ProviderStatus,
};
use carton_wire::{Endpoint, EndpointScope, ProviderRef};

use crate::kvm;

#[derive(Debug, Clone)]
pub struct FirecrackerProvider {
    socket_path: String,
}

impl FirecrackerProvider {
    #[must_use]
    pub fn new(socket_path: impl Into<String>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }
}

#[async_trait]
impl Provider for FirecrackerProvider {
    fn kind(&self) -> ProviderRefKind {
        ProviderRefKind::LocalFirecracker
    }

    fn validate(&self, spec: &ProviderRef) -> Result<(), ProviderError> {
        if spec.provider_type != "local-firecracker" {
            return Err(ProviderError::Validation(
                "expected local-firecracker".into(),
            ));
        }
        if !kvm::kvm_available() {
            return Err(ProviderError::KvmUnavailable(
                "Firecracker provider requires /dev/kvm on this host".into(),
            ));
        }
        Ok(())
    }

    fn plan_create(&self, _ctx: &CreateContext) -> Result<PlacementHint, ProviderError> {
        Ok(PlacementHint { node_id: None })
    }

    async fn create(&self, ctx: CreateContext) -> Result<(AsyncJob, Vec<Endpoint>), ProviderError> {
        if !kvm::kvm_available() {
            return Err(ProviderError::KvmUnavailable(
                "refusing to start Firecracker VM without KVM".into(),
            ));
        }
        tracing::info!(socket = %self.socket_path, name = %ctx.name, "firecracker create (stub — no VMM start in P0)");
        let job = ProviderJobId(format!("fc-{}", uuid_simple()));
        let endpoint = Endpoint {
            scheme: "http".to_string(),
            host: "127.0.0.1".to_string(),
            port: ctx.expose_port,
            url: format!("http://127.0.0.1:{}", ctx.expose_port),
            scope: EndpointScope::Internal,
        };
        Ok((AsyncJob { id: job }, vec![endpoint]))
    }

    async fn status(&self, provider_ref: &ProviderJobId) -> Result<ProviderStatus, ProviderError> {
        if kvm::kvm_available() {
            Ok(ProviderStatus::Ready)
        } else {
            Ok(ProviderStatus::Failed(format!(
                "kvm unavailable for {}",
                provider_ref.0
            )))
        }
    }

    async fn delete(&self, provider_ref: &ProviderJobId) -> Result<AsyncJob, ProviderError> {
        Ok(AsyncJob {
            id: provider_ref.clone(),
        })
    }

    async fn endpoints(
        &self,
        provider_ref: &ProviderJobId,
    ) -> Result<Vec<Endpoint>, ProviderError> {
        let _ = provider_ref;
        Ok(vec![Endpoint {
            scheme: "http".into(),
            host: "127.0.0.1".into(),
            port: 8080,
            url: "http://127.0.0.1:8080".into(),
            scope: EndpointScope::Internal,
        }])
    }
}

fn uuid_simple() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{nanos:x}")
}

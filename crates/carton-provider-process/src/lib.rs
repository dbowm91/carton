use async_trait::async_trait;

use carton_provider::{
    AsyncJob, CreateContext, PlacementHint, Provider, ProviderError, ProviderJobId,
    ProviderRefKind, ProviderStatus,
};
use carton_wire::{Endpoint, EndpointScope, ProviderRef};

#[derive(Debug, Default, Clone)]
pub struct ProcessLocalProvider;

#[async_trait]
impl Provider for ProcessLocalProvider {
    fn kind(&self) -> ProviderRefKind {
        ProviderRefKind::ProcessLocal
    }

    fn validate(&self, spec: &ProviderRef) -> Result<(), ProviderError> {
        if spec.provider_type != "process-local" {
            return Err(ProviderError::Validation("expected process-local".into()));
        }
        Ok(())
    }

    fn plan_create(&self, _ctx: &CreateContext) -> Result<PlacementHint, ProviderError> {
        Ok(PlacementHint { node_id: None })
    }

    async fn create(&self, ctx: CreateContext) -> Result<(AsyncJob, Vec<Endpoint>), ProviderError> {
        let job = ProviderJobId(format!("proc-{}", ctx.name));
        let endpoint = Endpoint {
            scheme: "http".into(),
            host: "127.0.0.1".into(),
            port: ctx.expose_port,
            url: format!("http://127.0.0.1:{}", ctx.expose_port),
            scope: EndpointScope::Internal,
        };
        tracing::debug!(job = %job.0, "process-local placeholder instance");
        Ok((AsyncJob { id: job.clone() }, vec![endpoint]))
    }

    async fn status(&self, _provider_ref: &ProviderJobId) -> Result<ProviderStatus, ProviderError> {
        Ok(ProviderStatus::Ready)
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
            port: 18080,
            url: "http://127.0.0.1:18080".into(),
            scope: EndpointScope::Internal,
        }])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_provider::Provider;

    #[tokio::test]
    async fn process_local_roundtrip_without_kvm() {
        let p = ProcessLocalProvider;
        let spec = ProviderRef {
            provider_type: "process-local".into(),
            preferences: serde_json::Value::Null,
        };
        p.validate(&spec).expect("valid");
        let (job, eps) = p
            .create(CreateContext {
                tenant: "t".into(),
                name: "dev".into(),
                instance_id: "inst_test".into(),
                provider: spec,
                expose_port: 18080,
                resources: Default::default(),
                boot: None,
            })
            .await
            .expect("create");
        assert_eq!(eps.len(), 1);
        assert!(matches!(p.status(&job.id).await, Ok(ProviderStatus::Ready)));
    }
}

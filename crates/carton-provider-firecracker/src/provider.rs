use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use carton_config::RuntimeSection;
use carton_provider::{
    AsyncJob, CreateContext, PlacementHint, Provider, ProviderError, ProviderJobId,
    ProviderRefKind, ProviderStatus,
};
use carton_wire::{Endpoint, ProviderRef};

use crate::kvm;
use crate::vm::{spawn_vm, teardown_vm, RunningVm};

#[derive(Debug)]
pub struct FirecrackerProvider {
    runtime: RuntimeSection,
    ip_pool: Arc<crate::ipam::IpPool>,
    vms: Mutex<HashMap<String, RunningVm>>,
}

impl FirecrackerProvider {
    #[must_use]
    pub fn new(runtime: RuntimeSection) -> Self {
        let leases = runtime.state_dir.join("ip-leases.json");
        let ip_pool =
            Arc::new(crate::ipam::IpPool::open(&runtime.overlay_cidr, leases).expect("ip pool"));
        Self {
            runtime,
            ip_pool,
            vms: Mutex::new(HashMap::new()),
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
        let boot = ctx.boot.ok_or_else(|| {
            ProviderError::Validation(
                "local-firecracker create requires resolved kernel and rootfs artifacts".into(),
            )
        })?;
        let runtime = self.runtime.clone();
        let ip_pool = Arc::clone(&self.ip_pool);
        let vm_id = ctx.instance_id.clone();
        let kernel = boot.kernel.clone();
        let rootfs = boot.rootfs.clone();
        let vcpu = ctx.resources.vcpu.max(1);
        let mem_mib = ctx.resources.memory_mb.max(128);
        let expose_port = ctx.expose_port;

        let running = tokio::task::spawn_blocking(move || {
            spawn_vm(
                &runtime,
                ip_pool.as_ref(),
                &vm_id,
                &kernel,
                &rootfs,
                vcpu,
                mem_mib,
                expose_port,
            )
            .map_err(|e| ProviderError::Internal(e.to_string()))
        })
        .await
        .map_err(|e| ProviderError::Internal(e.to_string()))??;

        let endpoints = running.endpoints.clone();
        let job = ProviderJobId(running.job_id.clone());
        self.vms
            .lock()
            .expect("vm map")
            .insert(running.job_id.clone(), running);
        tracing::info!(job = %job.0, "firecracker vm started");
        Ok((AsyncJob { id: job }, endpoints))
    }

    async fn status(&self, provider_ref: &ProviderJobId) -> Result<ProviderStatus, ProviderError> {
        let guard = self.vms.lock().expect("vm map");
        if guard.contains_key(&provider_ref.0) {
            return Ok(ProviderStatus::Ready);
        }
        if kvm::kvm_available() {
            Ok(ProviderStatus::Failed(format!(
                "unknown provider job {}",
                provider_ref.0
            )))
        } else {
            Ok(ProviderStatus::Failed(format!(
                "kvm unavailable for {}",
                provider_ref.0
            )))
        }
    }

    async fn delete(&self, provider_ref: &ProviderJobId) -> Result<AsyncJob, ProviderError> {
        let mut vm = self
            .vms
            .lock()
            .expect("vm map")
            .remove(&provider_ref.0)
            .ok_or_else(|| ProviderError::Validation(format!("unknown job {}", provider_ref.0)))?;
        let runtime = self.runtime.clone();
        let ip_pool = Arc::clone(&self.ip_pool);
        tokio::task::spawn_blocking(move || {
            teardown_vm(
                &runtime,
                ip_pool.as_ref(),
                &vm.api_socket,
                &vm.tap,
                vm.guest_ip,
                &mut vm.child,
            );
        })
        .await
        .map_err(|e| ProviderError::Internal(e.to_string()))?;
        Ok(AsyncJob {
            id: provider_ref.clone(),
        })
    }

    async fn endpoints(
        &self,
        provider_ref: &ProviderJobId,
    ) -> Result<Vec<Endpoint>, ProviderError> {
        let guard = self.vms.lock().expect("vm map");
        guard
            .get(&provider_ref.0)
            .map(|vm| vm.endpoints.clone())
            .ok_or_else(|| ProviderError::Validation(format!("unknown job {}", provider_ref.0)))
    }
}

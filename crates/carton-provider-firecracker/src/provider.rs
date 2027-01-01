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
use crate::ownership::jail_id_for_vm;
use crate::vm::{child_exit_status, spawn_vm, teardown_vm_checked, RunningVm};

#[derive(Debug)]
pub struct FirecrackerProvider {
    runtime: RuntimeSection,
    ip_pool: Arc<crate::ipam::IpPool>,
    vms: Mutex<HashMap<String, RunningVm>>,
}

impl FirecrackerProvider {
    pub fn try_new(runtime: RuntimeSection) -> Result<Self, ProviderError> {
        runtime
            .validate()
            .map_err(|e| ProviderError::Validation(e.to_string()))?;
        let leases = runtime.state_dir.join("ip-leases.json");
        let ip_pool = Arc::new(
            crate::ipam::IpPool::open(&runtime.overlay_cidr, leases)
                .map_err(|e| ProviderError::Internal(e.to_string()))?,
        );
        Ok(Self {
            runtime,
            ip_pool,
            vms: Mutex::new(HashMap::new()),
        })
    }

    #[must_use]
    pub fn new(runtime: RuntimeSection) -> Self {
        Self::try_new(runtime).expect("valid firecracker runtime config")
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
        let vm_id = ctx.instance_id.clone();
        let jail_id =
            jail_id_for_vm(&vm_id).map_err(|e| ProviderError::Validation(e.to_string()))?;
        if self
            .vms
            .lock()
            .expect("vm map")
            .contains_key(&format!("fc-{jail_id}"))
        {
            return Err(ProviderError::Validation(
                "instance already owned by provider".into(),
            ));
        }
        let runtime = self.runtime.clone();
        let ip_pool = Arc::clone(&self.ip_pool);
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
        let exited = {
            let mut guard = self.vms.lock().expect("vm map");
            let Some(vm) = guard.get_mut(&provider_ref.0) else {
                return Ok(if kvm::kvm_available() {
                    ProviderStatus::Failed(format!("unknown provider job {}", provider_ref.0))
                } else {
                    ProviderStatus::Failed(format!("kvm unavailable for {}", provider_ref.0))
                });
            };
            match child_exit_status(&mut vm.child) {
                Ok(opt) => opt,
                Err(e) => {
                    return Ok(ProviderStatus::Failed(format!(
                        "cannot poll firecracker child: {e}"
                    )));
                }
            }
        };

        if let Some(exit) = exited {
            let Some(mut vm) = self.vms.lock().expect("vm map").remove(&provider_ref.0) else {
                return Ok(ProviderStatus::Failed(format!(
                    "unknown provider job {}",
                    provider_ref.0
                )));
            };
            let reason = format!("firecracker process exited with {exit}");
            let runtime = self.runtime.clone();
            let ip_pool = Arc::clone(&self.ip_pool);
            let jail_id = vm.jail_id.clone();
            let cleanup = tokio::task::spawn_blocking(move || {
                teardown_vm_checked(
                    &runtime,
                    ip_pool.as_ref(),
                    &vm.api_socket,
                    &vm.tap,
                    vm.guest_ip,
                    &jail_id,
                    &mut vm.child,
                )
            })
            .await
            .map_err(|e| ProviderError::Internal(e.to_string()))?;
            let reason = match cleanup {
                Ok(()) => reason,
                Err(error) => format!("{reason}; cleanup incomplete: {error}"),
            };
            tracing::warn!(job = %provider_ref.0, %reason, "firecracker child exited");
            return Ok(ProviderStatus::Failed(reason));
        }

        Ok(ProviderStatus::Ready)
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
        let jail_id = vm.jail_id.clone();
        let (vm, cleanup) = tokio::task::spawn_blocking(move || {
            let cleanup = teardown_vm_checked(
                &runtime,
                ip_pool.as_ref(),
                &vm.api_socket,
                &vm.tap,
                vm.guest_ip,
                &jail_id,
                &mut vm.child,
            );
            (vm, cleanup)
        })
        .await
        .map_err(|e| ProviderError::Internal(e.to_string()))?;
        if let Err(error) = cleanup {
            // Preserve the process-local owner on a refused or incomplete delete.
            self.vms
                .lock()
                .expect("vm map")
                .insert(provider_ref.0.clone(), vm);
            return Err(ProviderError::Internal(error.to_string()));
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn try_new_rejects_bad_overlay() {
        let runtime = RuntimeSection {
            overlay_cidr: "not-a-cidr".into(),
            ..Default::default()
        };
        assert!(FirecrackerProvider::try_new(runtime).is_err());
    }

    #[test]
    fn try_new_rejects_root_jailer_uid() {
        let runtime = RuntimeSection {
            jailer_uid: 0,
            use_jailer: true,
            ..Default::default()
        };
        assert!(runtime.validate().is_err());
        assert!(FirecrackerProvider::try_new(runtime).is_err());
    }

    #[tokio::test]
    async fn status_transitions_from_ready_to_exited() {
        use std::net::Ipv4Addr;
        use std::process::Command;

        let dir = TempDir::new().unwrap();
        let runtime = RuntimeSection {
            state_dir: dir.path().to_path_buf(),
            jailer_chroot_base: dir.path().join("chroot"),
            ..Default::default()
        };
        let provider = FirecrackerProvider::try_new(runtime.clone()).unwrap();
        let job_id = "fc-exited-test";
        let child = Command::new("sleep").arg("60").spawn().expect("sleep");
        let vm = RunningVm {
            job_id: job_id.into(),
            jail_id: "exitedtest".into(),
            child,
            api_socket: dir.path().join("sock"),
            guest_ip: Ipv4Addr::new(10, 42, 0, 2),
            tap: "tap-dead".into(),
            endpoints: vec![],
        };
        provider
            .vms
            .lock()
            .expect("vm map")
            .insert(job_id.into(), vm);

        assert!(matches!(
            provider.status(&ProviderJobId(job_id.into())).await,
            Ok(ProviderStatus::Ready)
        ));

        provider
            .vms
            .lock()
            .expect("vm map")
            .get_mut(job_id)
            .expect("vm")
            .child
            .kill()
            .unwrap();
        let _ = provider
            .vms
            .lock()
            .expect("vm map")
            .get_mut(job_id)
            .expect("vm")
            .child
            .wait();

        let status = provider
            .status(&ProviderJobId(job_id.into()))
            .await
            .expect("status");
        assert!(
            matches!(status, ProviderStatus::Failed(ref m) if m.contains("exited") && m.contains("cleanup incomplete")),
            "expected exited failure, got {status:?}"
        );
        assert!(
            !provider.vms.lock().expect("vm map").contains_key(job_id),
            "exited vm should be reaped from map"
        );
    }

    #[tokio::test]
    async fn delete_refuses_unverified_cleanup_and_preserves_child_owner() {
        use std::net::Ipv4Addr;
        use std::process::Command;

        let dir = TempDir::new().unwrap();
        let runtime = RuntimeSection {
            state_dir: dir.path().join("state"),
            jailer_chroot_base: dir.path().join("chroot"),
            use_jailer: false,
            ..Default::default()
        };
        let provider = FirecrackerProvider::try_new(runtime).unwrap();
        let job = ProviderJobId("fc-legacy".into());
        let child = Command::new("sleep").arg("60").spawn().expect("sleep");
        provider.vms.lock().expect("vm map").insert(
            job.0.clone(),
            RunningVm {
                job_id: job.0.clone(),
                jail_id: "legacy".into(),
                child,
                api_socket: dir.path().join("unowned"),
                guest_ip: Ipv4Addr::new(10, 42, 0, 2),
                tap: "tap-1234abcd".into(),
                endpoints: vec![],
            },
        );
        assert!(provider.delete(&job).await.is_err());
        let mut owned = provider.vms.lock().expect("vm map");
        let vm = owned.get_mut(&job.0).expect("owner retained");
        assert!(vm.child.try_wait().unwrap().is_none());
        vm.child.kill().unwrap();
        vm.child.wait().unwrap();
    }

    #[test]
    fn delete_unknown_job_errors() {
        let dir = TempDir::new().unwrap();
        let runtime = RuntimeSection {
            state_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let provider = FirecrackerProvider::try_new(runtime).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let err = rt
            .block_on(provider.delete(&ProviderJobId("fc-nope".into())))
            .unwrap_err();
        assert!(matches!(err, ProviderError::Validation(_)));
    }
}

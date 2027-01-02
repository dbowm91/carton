use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use carton_config::NodeConfig;
use carton_node_protocol::{
    CommandAck, InstanceStatusReport, NodeHeartbeat, NodeMessage, StartInstanceCommand,
    StartInstanceResult,
};
use carton_provider::{
    CreateContext, ProviderError, ProviderJobId, ProviderRegistry, ProviderStatus,
};
use carton_wire::{
    InstanceFailure, InstanceFailureReason as Reason, InstanceFailureStage as Stage, ProviderRef,
};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

fn new_report_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[async_trait::async_trait]
pub trait NodeCommandHandler: Send + Sync {
    fn heartbeat_snapshot(&self, cfg: &NodeConfig) -> NodeHeartbeat;
    async fn handle_controller_message(&self, msg: NodeMessage) -> Vec<NodeMessage>;
    async fn poll_exit_reports(&self) -> Vec<NodeMessage> {
        vec![]
    }
    async fn on_status_report_acked(&self, _report_id: &str) {}
    async fn pending_outbound_reports(&self) -> Vec<NodeMessage> {
        vec![]
    }
}

#[derive(Clone)]
struct OutboundReport {
    report: InstanceStatusReport,
    is_vm_exit: bool,
}

#[derive(Clone)]
pub struct NodeAgent {
    cfg: NodeConfig,
    providers: Arc<ProviderRegistry>,
    active_instances: Arc<RwLock<HashSet<String>>>,
    provider_jobs: Arc<RwLock<HashMap<String, (ProviderJobId, String)>>>,
    seen_command_ids: Arc<RwLock<HashSet<String>>>,
    instance_ops: Arc<RwLock<HashMap<String, Arc<Mutex<()>>>>>,
    start_cancel: Arc<RwLock<HashMap<String, bool>>>,
    instance_tombstones: Arc<RwLock<HashSet<String>>>,
    outbound_pending: Arc<RwLock<HashMap<String, OutboundReport>>>,
}

pub struct NodeAgentHandle {
    pub heartbeat: JoinHandle<()>,
}

impl NodeAgent {
    pub fn new(cfg: NodeConfig, providers: Arc<ProviderRegistry>) -> Self {
        Self {
            cfg,
            providers,
            active_instances: Arc::new(RwLock::new(HashSet::new())),
            provider_jobs: Arc::new(RwLock::new(HashMap::new())),
            seen_command_ids: Arc::new(RwLock::new(HashSet::new())),
            instance_ops: Arc::new(RwLock::new(HashMap::new())),
            start_cancel: Arc::new(RwLock::new(HashMap::new())),
            instance_tombstones: Arc::new(RwLock::new(HashSet::new())),
            outbound_pending: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn queue_outbound_report(
        &self,
        mut report: InstanceStatusReport,
        is_vm_exit: bool,
    ) -> NodeMessage {
        if report.report_id.is_empty() {
            report.report_id = new_report_id();
        }
        if is_vm_exit {
            report.report_kind = Some("vm_exit".into());
        }
        let id = report.report_id.clone();
        if let Ok(mut pending) = self.outbound_pending.write() {
            pending.insert(
                id,
                OutboundReport {
                    report: report.clone(),
                    is_vm_exit,
                },
            );
        }
        NodeMessage::InstanceStatusReport(report)
    }

    fn instance_mutex(&self, instance_id: &str) -> Arc<Mutex<()>> {
        if let Ok(read) = self.instance_ops.read() {
            if let Some(m) = read.get(instance_id) {
                return m.clone();
            }
        }
        let mut write = self.instance_ops.write().expect("instance_ops lock");
        write
            .entry(instance_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn node_token(&self) -> Result<String, String> {
        std::env::var(&self.cfg.controller.node_token_env)
            .map_err(|_| format!("{} not set", self.cfg.controller.node_token_env))
    }

    pub fn spawn_connect_loop(
        self,
        token: String,
        handler: Arc<dyn NodeCommandHandler>,
    ) -> NodeAgentHandle {
        let cfg = self.cfg.clone();
        let providers = self.providers.clone();
        let handle = tokio::spawn(async move {
            crate::ws_client::run_connect_loop(cfg, token, providers, handler).await;
        });
        NodeAgentHandle { heartbeat: handle }
    }

    async fn start_instance(
        &self,
        cmd: &StartInstanceCommand,
    ) -> Result<StartInstanceResult, InstanceFailure> {
        let lock = self.instance_mutex(&cmd.instance_id);
        let _guard = lock.lock().await;
        if self
            .instance_tombstones
            .read()
            .ok()
            .is_some_and(|t| t.contains(&cmd.instance_id))
        {
            return Err(InstanceFailure::new(
                Stage::StartCancelled,
                Reason::Cancelled,
            ));
        }
        if self
            .start_cancel
            .read()
            .ok()
            .and_then(|m| m.get(&cmd.instance_id).copied())
            .unwrap_or(false)
        {
            return Err(InstanceFailure::new(
                Stage::StartCancelled,
                Reason::Cancelled,
            ));
        }
        if self
            .provider_jobs
            .read()
            .ok()
            .and_then(|j| j.get(&cmd.instance_id).cloned())
            .is_some()
        {
            return Ok(StartInstanceResult { endpoints: vec![] });
        }
        let token = self
            .node_token()
            .map_err(|_| InstanceFailure::new(Stage::NodeCredential, Reason::Unavailable))?;
        let boot = crate::artifacts::resolve_boot_for_command(&self.cfg, &token, cmd)
            .await
            .map_err(|_| {
                InstanceFailure::new(Stage::ArtifactResolution, Reason::OperationFailed)
            })?;
        if self
            .start_cancel
            .read()
            .ok()
            .and_then(|m| m.get(&cmd.instance_id).copied())
            .unwrap_or(false)
        {
            return Err(InstanceFailure::new(
                Stage::StartCancelled,
                Reason::Cancelled,
            ));
        }
        if self
            .provider_jobs
            .read()
            .ok()
            .and_then(|j| j.get(&cmd.instance_id).cloned())
            .is_some()
        {
            return Ok(StartInstanceResult { endpoints: vec![] });
        }
        let spec = ProviderRef {
            provider_type: cmd.provider_type.clone(),
            preferences: serde_json::Value::Null,
        };
        let provider = self
            .providers
            .get_for_spec(&spec)
            .map_err(|_| InstanceFailure::new(Stage::ProviderLookup, Reason::Unavailable))?;
        let ctx = CreateContext {
            tenant: "node".into(),
            name: cmd.instance_id.clone(),
            instance_id: cmd.instance_id.clone(),
            provider: spec,
            expose_port: cmd.expose_port,
            resources: cmd.resources.clone(),
            boot,
        };
        let (job, endpoints) = provider.create(ctx).await.map_err(|e| match e {
            ProviderError::StartFailure(failure) => failure,
            ProviderError::Validation(_) => {
                InstanceFailure::new(Stage::ProviderValidation, Reason::InvalidInput)
            }
            ProviderError::KvmUnavailable(_) => {
                InstanceFailure::new(Stage::ProviderValidation, Reason::Unavailable)
            }
            ProviderError::NotImplemented(_) => {
                InstanceFailure::new(Stage::ProviderValidation, Reason::Unsupported)
            }
            ProviderError::Internal(_) => {
                InstanceFailure::new(Stage::ProviderCreate, Reason::OperationFailed)
            }
        })?;
        if let Ok(mut jobs) = self.provider_jobs.write() {
            jobs.insert(cmd.instance_id.clone(), (job.id, cmd.provider_type.clone()));
        }
        Ok(StartInstanceResult { endpoints })
    }

    async fn stop_or_delete(&self, instance_id: &str) -> Result<(), String> {
        if let Ok(mut cancel) = self.start_cancel.write() {
            cancel.insert(instance_id.to_string(), true);
        }
        if let Ok(mut tomb) = self.instance_tombstones.write() {
            tomb.insert(instance_id.to_string());
        }
        let lock = self.instance_mutex(instance_id);
        let _guard = lock.lock().await;
        let Some((job_id, provider_type)) = self
            .provider_jobs
            .read()
            .ok()
            .and_then(|jobs| jobs.get(instance_id).cloned())
        else {
            return Ok(());
        };
        let spec = ProviderRef {
            provider_type: provider_type.clone(),
            preferences: serde_json::Value::Null,
        };
        let provider = self
            .providers
            .get_for_spec(&spec)
            .map_err(|e| format!("provider {provider_type}: {e}"))?;
        provider.delete(&job_id).await.map_err(|e| e.to_string())?;
        if let Ok(mut jobs) = self.provider_jobs.write() {
            jobs.remove(instance_id);
        }
        if let Ok(mut active) = self.active_instances.write() {
            active.remove(instance_id);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl NodeCommandHandler for NodeAgent {
    async fn on_status_report_acked(&self, report_id: &str) {
        let removed = self
            .outbound_pending
            .write()
            .ok()
            .and_then(|mut p| p.remove(report_id));
        if let Some(OutboundReport { report, is_vm_exit }) = removed {
            if is_vm_exit {
                let instance_id = report.instance_id;
                if let Ok(mut active) = self.active_instances.write() {
                    active.remove(&instance_id);
                }
                let _ = self
                    .provider_jobs
                    .write()
                    .ok()
                    .and_then(|mut j| j.remove(&instance_id));
            }
        }
    }

    async fn pending_outbound_reports(&self) -> Vec<NodeMessage> {
        self.outbound_pending
            .read()
            .ok()
            .map(|pending| {
                pending
                    .values()
                    .map(|o| NodeMessage::InstanceStatusReport(o.report.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn heartbeat_snapshot(&self, cfg: &NodeConfig) -> NodeHeartbeat {
        let (vcpu_free, mem_mb_free) = crate::capacity::heartbeat_capacity(cfg);
        NodeHeartbeat {
            kvm: kvm_available(),
            vcpu_free,
            mem_mb_free,
            instances_running: self
                .active_instances
                .read()
                .map(|s| s.len() as u32)
                .unwrap_or(0),
        }
    }

    async fn handle_controller_message(&self, msg: NodeMessage) -> Vec<NodeMessage> {
        match msg {
            NodeMessage::StartInstance(cmd) => {
                tracing::info!(instance_id = %cmd.instance_id, "start instance command");
                if self
                    .seen_command_ids
                    .read()
                    .ok()
                    .is_some_and(|s| s.contains(&cmd.command_id))
                {
                    return vec![NodeMessage::CommandAck(CommandAck {
                        command_id: cmd.command_id,
                        ok: true,
                        error: None,
                    })];
                }
                if let Ok(mut seen) = self.seen_command_ids.write() {
                    seen.insert(cmd.command_id.clone());
                }
                match self.start_instance(&cmd).await {
                    Ok(result) => {
                        if let Ok(mut guard) = self.active_instances.write() {
                            guard.insert(cmd.instance_id.clone());
                        }
                        let idempotent = result.endpoints.is_empty()
                            && self
                                .provider_jobs
                                .read()
                                .ok()
                                .is_some_and(|j| j.contains_key(&cmd.instance_id));
                        let mut out = vec![];
                        if !idempotent {
                            out.push(self.queue_outbound_report(
                                InstanceStatusReport {
                                    report_id: String::new(),
                                    instance_id: cmd.instance_id.clone(),
                                    status: "ready".into(),
                                    endpoints: result.endpoints,
                                    provider_job_id: self.provider_jobs.read().ok().and_then(|j| {
                                        j.get(&cmd.instance_id).map(|(id, _)| id.0.clone())
                                    }),
                                    message: None,
                                    failure: None,
                                    report_kind: None,
                                },
                                false,
                            ));
                        }
                        out.push(NodeMessage::CommandAck(CommandAck {
                            command_id: cmd.command_id,
                            ok: true,
                            error: None,
                        }));
                        out
                    }
                    Err(e) => {
                        let running = self
                            .provider_jobs
                            .read()
                            .ok()
                            .is_some_and(|j| j.contains_key(&cmd.instance_id));
                        if running {
                            return vec![NodeMessage::CommandAck(CommandAck {
                                command_id: cmd.command_id,
                                ok: true,
                                error: None,
                            })];
                        }
                        vec![
                            self.queue_outbound_report(
                                InstanceStatusReport {
                                    report_id: String::new(),
                                    instance_id: cmd.instance_id.clone(),
                                    status: "failed".into(),
                                    endpoints: vec![],
                                    provider_job_id: None,
                                    message: None,
                                    failure: Some(e),
                                    report_kind: None,
                                },
                                false,
                            ),
                            NodeMessage::CommandAck(CommandAck {
                                command_id: cmd.command_id,
                                ok: false,
                                error: Some("instance start failed".into()),
                            }),
                        ]
                    }
                }
            }
            NodeMessage::StopInstance {
                instance_id,
                command_id,
            }
            | NodeMessage::DeleteInstance {
                instance_id,
                command_id,
            } => {
                if self
                    .seen_command_ids
                    .read()
                    .ok()
                    .is_some_and(|s| s.contains(&command_id))
                {
                    return vec![NodeMessage::CommandAck(CommandAck {
                        command_id,
                        ok: true,
                        error: None,
                    })];
                }
                if let Ok(mut seen) = self.seen_command_ids.write() {
                    seen.insert(command_id.clone());
                }
                match self.stop_or_delete(&instance_id).await {
                    Ok(()) => vec![NodeMessage::CommandAck(CommandAck {
                        command_id,
                        ok: true,
                        error: None,
                    })],
                    Err(e) => vec![NodeMessage::CommandAck(CommandAck {
                        command_id,
                        ok: false,
                        error: Some(e),
                    })],
                }
            }
            _ => vec![],
        }
    }

    async fn poll_exit_reports(&self) -> Vec<NodeMessage> {
        let jobs: Vec<(String, ProviderJobId, String)> = self
            .provider_jobs
            .read()
            .ok()
            .map(|guard| {
                guard
                    .iter()
                    .map(|(id, (job, ptype))| (id.clone(), job.clone(), ptype.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let mut out = Vec::new();
        for (instance_id, job_id, provider_type) in jobs {
            if provider_type != "local-firecracker" {
                continue;
            }
            let already = self.outbound_pending.read().ok().is_some_and(|p| {
                p.values()
                    .any(|r| r.is_vm_exit && r.report.instance_id == instance_id)
            });
            if already {
                continue;
            }
            let spec = ProviderRef {
                provider_type: provider_type.clone(),
                preferences: serde_json::Value::Null,
            };
            let Ok(provider) = self.providers.get_for_spec(&spec) else {
                continue;
            };
            let Ok(status) = provider.status(&job_id).await else {
                continue;
            };
            let ProviderStatus::Failed(_) = status else {
                continue;
            };
            out.push(self.queue_outbound_report(
                InstanceStatusReport {
                    report_id: String::new(),
                    instance_id,
                    status: "failed".into(),
                    endpoints: vec![],
                    provider_job_id: Some(job_id.0),
                    message: None,
                    failure: Some(InstanceFailure::new(Stage::VmExit, Reason::OperationFailed)),
                    report_kind: Some("vm_exit".into()),
                },
                true,
            ));
        }
        out
    }
}

pub fn kvm_available() -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::fs::OpenOptions;
        use std::os::unix::fs::OpenOptionsExt;
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_CLOEXEC)
            .open("/dev/kvm")
            .is_ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_config::NodeConfig;

    #[test]
    fn heartbeat_instances_running_tracks_active_set() {
        let cfg = NodeConfig::default();
        let agent = NodeAgent::new(cfg, Arc::new(carton_provider::ProviderRegistry::new()));
        assert_eq!(agent.heartbeat_snapshot(&agent.cfg).instances_running, 0);
        agent
            .active_instances
            .write()
            .unwrap()
            .insert("inst-1".into());
        assert_eq!(agent.heartbeat_snapshot(&agent.cfg).instances_running, 1);
        agent.active_instances.write().unwrap().remove("inst-1");
        assert_eq!(agent.heartbeat_snapshot(&agent.cfg).instances_running, 0);
    }

    #[tokio::test]
    async fn outbound_reports_replay_after_reconnect_until_controller_ack() {
        let cfg = NodeConfig::default();
        let agent = NodeAgent::new(cfg, Arc::new(ProviderRegistry::new()));
        let _queued = agent.queue_outbound_report(
            InstanceStatusReport {
                report_id: "status-rid".into(),
                instance_id: "inst-replay".into(),
                status: "ready".into(),
                endpoints: vec![],
                provider_job_id: Some("job-1".into()),
                message: None,
                failure: None,
                report_kind: None,
            },
            false,
        );
        let _exit = agent.queue_outbound_report(
            InstanceStatusReport {
                report_id: "exit-rid".into(),
                instance_id: "inst-exit-replay".into(),
                status: "failed".into(),
                endpoints: vec![],
                provider_job_id: Some("job-2".into()),
                message: Some("exited".into()),
                failure: None,
                report_kind: Some("vm_exit".into()),
            },
            true,
        );
        let handler: Arc<dyn NodeCommandHandler> = Arc::new(agent.clone());
        let pending = handler.pending_outbound_reports().await;
        assert_eq!(pending.len(), 2);
        let replay = handler.pending_outbound_reports().await;
        assert_eq!(
            replay.len(),
            2,
            "pending map retains reports until controller ack"
        );
        handler.on_status_report_acked("status-rid").await;
        assert_eq!(handler.pending_outbound_reports().await.len(), 1);
        handler.on_status_report_acked("exit-rid").await;
        assert!(handler.pending_outbound_reports().await.is_empty());
    }

    #[tokio::test]
    async fn vm_exit_report_cleared_only_after_controller_ack() {
        let cfg = NodeConfig::default();
        let agent = NodeAgent::new(cfg, Arc::new(ProviderRegistry::new()));
        agent.provider_jobs.write().unwrap().insert(
            "inst-exit".into(),
            (ProviderJobId("job-exit".into()), "local-firecracker".into()),
        );
        let msg = agent.queue_outbound_report(
            InstanceStatusReport {
                report_id: String::new(),
                instance_id: "inst-exit".into(),
                status: "failed".into(),
                endpoints: vec![],
                provider_job_id: Some("job-exit".into()),
                message: Some("exited".into()),
                failure: None,
                report_kind: Some("vm_exit".into()),
            },
            true,
        );
        let report_id = match msg {
            NodeMessage::InstanceStatusReport(r) => r.report_id,
            _ => panic!("expected report"),
        };
        assert!(agent
            .provider_jobs
            .read()
            .unwrap()
            .contains_key("inst-exit"));
        agent.on_status_report_acked(&report_id).await;
        assert!(!agent
            .provider_jobs
            .read()
            .unwrap()
            .contains_key("inst-exit"));
    }

    #[tokio::test]
    async fn stop_after_exit_confirmed_is_idempotent() {
        let cfg = NodeConfig::default();
        let agent = NodeAgent::new(cfg, Arc::new(ProviderRegistry::new()));
        agent
            .instance_tombstones
            .write()
            .unwrap()
            .insert("gone".into());
        let replies = agent
            .handle_controller_message(NodeMessage::StopInstance {
                instance_id: "gone".into(),
                command_id: "s1".into(),
            })
            .await;
        assert!(matches!(
            replies[0],
            NodeMessage::CommandAck(CommandAck { ok: true, .. })
        ));
    }
}

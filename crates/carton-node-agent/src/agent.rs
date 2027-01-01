use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use carton_config::NodeConfig;
use carton_node_protocol::{
    CommandAck, InstanceStatusReport, NodeHeartbeat, NodeMessage, StartInstanceCommand,
    StartInstanceResult,
};
use carton_provider::{CreateContext, ProviderJobId, ProviderRegistry};
use carton_wire::ProviderRef;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

#[async_trait::async_trait]
pub trait NodeCommandHandler: Send + Sync {
    fn heartbeat_snapshot(&self, cfg: &NodeConfig) -> NodeHeartbeat;
    async fn handle_controller_message(&self, msg: NodeMessage) -> Vec<NodeMessage>;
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
        }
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
    ) -> Result<StartInstanceResult, String> {
        let lock = self.instance_mutex(&cmd.instance_id);
        let _guard = lock.lock().await;
        if self
            .start_cancel
            .read()
            .ok()
            .and_then(|m| m.get(&cmd.instance_id).copied())
            .unwrap_or(false)
        {
            return Err("start cancelled".into());
        }
        if let Some((job_id, _provider_type)) = self
            .provider_jobs
            .read()
            .ok()
            .and_then(|j| j.get(&cmd.instance_id).cloned())
        {
            return Err(format!(
                "instance {} already has provider job {}",
                cmd.instance_id, job_id.0
            ));
        }
        let token = self.node_token()?;
        let boot = crate::artifacts::resolve_boot_for_command(&self.cfg, &token, cmd).await?;
        if self
            .start_cancel
            .read()
            .ok()
            .and_then(|m| m.get(&cmd.instance_id).copied())
            .unwrap_or(false)
        {
            return Err("start cancelled".into());
        }
        let spec = ProviderRef {
            provider_type: cmd.provider_type.clone(),
            preferences: serde_json::Value::Null,
        };
        let provider = self
            .providers
            .get_for_spec(&spec)
            .map_err(|e| e.to_string())?;
        let ctx = CreateContext {
            tenant: "node".into(),
            name: cmd.instance_id.clone(),
            instance_id: cmd.instance_id.clone(),
            provider: spec,
            expose_port: cmd.expose_port,
            resources: cmd.resources.clone(),
            boot,
        };
        let (job, endpoints) = provider.create(ctx).await.map_err(|e| e.to_string())?;
        if let Ok(mut jobs) = self.provider_jobs.write() {
            jobs.insert(cmd.instance_id.clone(), (job.id, cmd.provider_type.clone()));
        }
        Ok(StartInstanceResult { endpoints })
    }

    async fn stop_or_delete(&self, instance_id: &str) -> Result<(), String> {
        if let Ok(mut cancel) = self.start_cancel.write() {
            cancel.insert(instance_id.to_string(), true);
        }
        let lock = self.instance_mutex(instance_id);
        let _guard = lock.lock().await;
        let Some((job_id, provider_type)) = self
            .provider_jobs
            .read()
            .ok()
            .and_then(|jobs| jobs.get(instance_id).cloned())
        else {
            return Err(format!(
                "instance {instance_id} not tracked on node; reconcile required"
            ));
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
        if let Ok(mut cancel) = self.start_cancel.write() {
            cancel.remove(instance_id);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl NodeCommandHandler for NodeAgent {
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
                if let Ok(mut cancel) = self.start_cancel.write() {
                    cancel.remove(&cmd.instance_id);
                }
                match self.start_instance(&cmd).await {
                    Ok(result) => {
                        if let Ok(mut guard) = self.active_instances.write() {
                            guard.insert(cmd.instance_id.clone());
                        }
                        vec![
                            NodeMessage::InstanceStatusReport(InstanceStatusReport {
                                instance_id: cmd.instance_id.clone(),
                                status: "ready".into(),
                                endpoints: result.endpoints,
                                provider_job_id: self.provider_jobs.read().ok().and_then(|j| {
                                    j.get(&cmd.instance_id).map(|(id, _)| id.0.clone())
                                }),
                                message: None,
                            }),
                            NodeMessage::CommandAck(CommandAck {
                                command_id: cmd.command_id,
                                ok: true,
                                error: None,
                            }),
                        ]
                    }
                    Err(e) => {
                        vec![
                            NodeMessage::InstanceStatusReport(InstanceStatusReport {
                                instance_id: cmd.instance_id.clone(),
                                status: "failed".into(),
                                endpoints: vec![],
                                provider_job_id: None,
                                message: Some(e.clone()),
                            }),
                            NodeMessage::CommandAck(CommandAck {
                                command_id: cmd.command_id,
                                ok: false,
                                error: Some(e),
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
            } => match self.stop_or_delete(&instance_id).await {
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
            },
            _ => vec![],
        }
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
}

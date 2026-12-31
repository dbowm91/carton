use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use carton_config::NodeConfig;
use carton_node_protocol::{
    CommandAck, InstanceStatusReport, NodeHeartbeat, NodeMessage, StartInstanceCommand,
    StartInstanceResult,
};
use carton_provider::{CreateContext, ProviderJobId, ProviderRegistry};
use carton_wire::ProviderRef;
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
        }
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
        if let Some((job_id, provider_type)) = self
            .provider_jobs
            .read()
            .ok()
            .and_then(|j| j.get(&cmd.instance_id).cloned())
        {
            let spec = ProviderRef {
                provider_type,
                preferences: serde_json::Value::Null,
            };
            if let Ok(provider) = self.providers.get_for_spec(&spec) {
                if let Ok(endpoints) = provider.endpoints(&job_id).await {
                    return Ok(StartInstanceResult { endpoints });
                }
            }
            return Ok(StartInstanceResult { endpoints: vec![] });
        }
        let token = self.node_token()?;
        let boot = crate::artifacts::resolve_boot_for_command(&self.cfg, &token, cmd).await?;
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
        let removed = self
            .provider_jobs
            .write()
            .ok()
            .and_then(|mut jobs| jobs.remove(instance_id));
        if let Ok(mut active) = self.active_instances.write() {
            active.remove(instance_id);
        }
        let Some((job_id, provider_type)) = removed else {
            return Ok(());
        };
        let spec = ProviderRef {
            provider_type,
            preferences: serde_json::Value::Null,
        };
        if let Ok(provider) = self.providers.get_for_spec(&spec) {
            let _ = provider.delete(&job_id).await;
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
            } => {
                let ok = self.stop_or_delete(&instance_id).await.is_ok();
                vec![NodeMessage::CommandAck(CommandAck {
                    command_id,
                    ok,
                    error: None,
                })]
            }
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

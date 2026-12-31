use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use carton_config::NodeConfig;
use carton_node_protocol::{NodeHeartbeat, NodeMessage, StartInstanceCommand, StartInstanceResult};
use carton_provider::CreateContext;
use carton_provider::ProviderRegistry;
use carton_wire::ProviderRef;
use tokio::task::JoinHandle;

#[async_trait::async_trait]
pub trait NodeCommandHandler: Send + Sync {
    fn heartbeat_snapshot(&self, cfg: &NodeConfig) -> NodeHeartbeat;
    async fn handle_controller_message(&self, msg: NodeMessage);
}

#[derive(Clone)]
pub struct NodeAgent {
    cfg: NodeConfig,
    providers: Arc<ProviderRegistry>,
    /// Instance ids this node agent started successfully (heartbeat reports len).
    active_instances: Arc<RwLock<HashSet<String>>>,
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
        }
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

    pub async fn start_instance(
        &self,
        cmd: StartInstanceCommand,
    ) -> Result<StartInstanceResult, String> {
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
            resources: Default::default(),
            boot: None,
        };
        let (_, endpoints) = provider.create(ctx).await.map_err(|e| e.to_string())?;
        Ok(StartInstanceResult { endpoints })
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

    async fn handle_controller_message(&self, msg: NodeMessage) {
        match msg {
            NodeMessage::StartInstance(cmd) => {
                tracing::info!(instance_id = %cmd.instance_id, "start instance command");
                if self.start_instance(cmd.clone()).await.is_ok() {
                    if let Ok(mut guard) = self.active_instances.write() {
                        guard.insert(cmd.instance_id);
                    }
                }
            }
            NodeMessage::StopInstance { instance_id, .. }
            | NodeMessage::DeleteInstance { instance_id, .. } => {
                if let Ok(mut guard) = self.active_instances.write() {
                    guard.remove(&instance_id);
                }
            }
            _ => {}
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

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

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
    instances_running: Arc<AtomicU32>,
}

pub struct NodeAgentHandle {
    pub heartbeat: JoinHandle<()>,
}

impl NodeAgent {
    pub fn new(cfg: NodeConfig, providers: Arc<ProviderRegistry>) -> Self {
        Self {
            cfg,
            providers,
            instances_running: Arc::new(AtomicU32::new(0)),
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
        self.instances_running.fetch_add(1, Ordering::Relaxed);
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
            instances_running: self.instances_running.load(Ordering::Relaxed),
        }
    }

    async fn handle_controller_message(&self, msg: NodeMessage) {
        if let NodeMessage::StartInstance(cmd) = msg {
            tracing::info!(instance_id = %cmd.instance_id, "start instance command (stub)");
            let _ = self.start_instance(cmd).await;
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

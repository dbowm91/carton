use std::sync::Arc;
use std::time::Duration;

use carton_config::NodeConfig;
use carton_node_protocol::{NodeHeartbeat, StartInstanceCommand, StartInstanceResult};
use carton_provider::CreateContext;
use carton_provider::ProviderRegistry;
use carton_wire::ProviderRef;
use tokio::task::JoinHandle;

#[derive(Clone)]
pub struct NodeAgent {
    cfg: NodeConfig,
    providers: Arc<ProviderRegistry>,
}

pub struct NodeAgentHandle {
    pub heartbeat: JoinHandle<()>,
}

impl NodeAgent {
    pub fn new(cfg: NodeConfig, providers: Arc<ProviderRegistry>) -> Self {
        Self { cfg, providers }
    }

    pub fn spawn_heartbeat(self) -> NodeAgentHandle {
        let handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            loop {
                interval.tick().await;
                let hb = self.heartbeat_snapshot();
                tracing::debug!(?hb, "node heartbeat");
            }
        });
        NodeAgentHandle { heartbeat: handle }
    }

    pub fn heartbeat_snapshot(&self) -> NodeHeartbeat {
        NodeHeartbeat {
            host_id: self.cfg.host_id.clone(),
            kvm: kvm_available(),
            vcpu_free: 8,
            mem_mb_free: 16_384,
            instances_running: 0,
        }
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

fn kvm_available() -> bool {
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

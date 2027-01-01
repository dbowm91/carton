use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

use carton_config::{NodeWsSection, RuntimeSection};
use carton_object_store::ObjectStorage;
use carton_provider::ProviderRegistry;
use carton_store::SharedStore;

use crate::node::lifecycle::{run_starting_timeout_watchdog, StartingTracker};
use crate::node::{lifecycle, run_node_watchdog, NodeCommandTracker, NodeHub};

pub type SharedObjectStorage = Arc<dyn ObjectStorage>;

#[derive(Clone)]
pub struct ControllerState {
    pub store: SharedStore,
    pub object_store: SharedObjectStorage,
    pub providers: Arc<ProviderRegistry>,
    pub nodes: Arc<NodeHub>,
    pub api_key: String,
    pub binder_api_key: String,
    pub allow_process_local: bool,
    pub untrusted_requires_microvm: bool,
    pub max_instances_per_tenant: u32,
    pub runtime: RuntimeSection,
    pub node_ws: NodeWsSection,
    pub node_commands: Arc<NodeCommandTracker>,
    pub instance_starting_since: StartingTracker,
    /// Serialize status reports and command acks per instance.
    pub instance_lifecycle_locks: Arc<RwLock<HashMap<String, Arc<Mutex<()>>>>>,
}

impl ControllerState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: SharedStore,
        object_store: SharedObjectStorage,
        providers: Arc<ProviderRegistry>,
        api_key: String,
        binder_api_key: String,
        allow_process_local: bool,
        untrusted_requires_microvm: bool,
        max_instances_per_tenant: u32,
        runtime: RuntimeSection,
        node_ws: NodeWsSection,
    ) -> Self {
        let node_commands = lifecycle::new_node_command_tracker(store.clone());
        Self {
            store,
            object_store,
            providers,
            nodes: Arc::new(NodeHub::new()),
            api_key,
            binder_api_key,
            allow_process_local,
            untrusted_requires_microvm,
            max_instances_per_tenant,
            runtime,
            node_ws,
            node_commands,
            instance_starting_since: Arc::new(RwLock::new(std::collections::HashMap::new())),
            instance_lifecycle_locks: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn spawn_background_tasks(self: &Arc<Self>) {
        let hydrate = self.clone();
        tokio::spawn(async move {
            lifecycle::hydrate_starting_markers(&hydrate).await;
        });
        let watchdog = self.clone();
        tokio::spawn(async move {
            run_node_watchdog((*watchdog).clone()).await;
        });
        let starting = self.clone();
        tokio::spawn(async move {
            run_starting_timeout_watchdog((*starting).clone()).await;
        });
        let retries = self.clone();
        tokio::spawn(async move {
            lifecycle::run_pending_command_retry_loop((*retries).clone()).await;
        });
    }
}

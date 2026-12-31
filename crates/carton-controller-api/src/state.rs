use std::sync::Arc;

use carton_config::RuntimeSection;
use carton_provider::ProviderRegistry;
use carton_store::InMemoryStore;

#[derive(Clone)]
pub struct ControllerState {
    pub store: Arc<InMemoryStore>,
    pub providers: Arc<ProviderRegistry>,
    pub api_key: String,
    pub binder_api_key: String,
    pub allow_process_local: bool,
    pub untrusted_requires_microvm: bool,
    pub runtime: RuntimeSection,
}

impl ControllerState {
    pub fn new(
        store: Arc<InMemoryStore>,
        providers: Arc<ProviderRegistry>,
        api_key: String,
        binder_api_key: String,
        allow_process_local: bool,
        untrusted_requires_microvm: bool,
        runtime: RuntimeSection,
    ) -> Self {
        Self {
            store,
            providers,
            api_key,
            binder_api_key,
            allow_process_local,
            untrusted_requires_microvm,
            runtime,
        }
    }
}

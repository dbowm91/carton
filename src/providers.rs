use std::sync::Arc;

use carton_provider::ProviderRegistry;

pub fn build_default_registry(allow_process: bool) -> ProviderRegistry {
    let mut registry = ProviderRegistry::new();

    #[cfg(feature = "local-firecracker")]
    {
        registry.register(Arc::new(
            carton_provider_firecracker::FirecrackerProvider::new("/run/firecracker.socket"),
        ));
    }

    #[cfg(feature = "dev-process")]
    if allow_process {
        registry.register(Arc::new(carton_provider_process::ProcessLocalProvider));
    }

    registry
}

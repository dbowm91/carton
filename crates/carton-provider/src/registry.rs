use std::collections::HashMap;
use std::sync::Arc;

use carton_core::AppError;
use carton_wire::ProviderRef;

use crate::context::ProviderRefKind;
use crate::traits::{Provider, ProviderError};

pub struct ProviderRegistry {
    providers: HashMap<ProviderRefKind, Arc<dyn Provider>>,
}

impl ProviderRegistry {
    pub fn new() -> Self {
        Self {
            providers: HashMap::new(),
        }
    }

    pub fn register(&mut self, provider: Arc<dyn Provider>) {
        self.providers.insert(provider.kind(), provider);
    }

    pub fn get_for_spec(&self, spec: &ProviderRef) -> Result<Arc<dyn Provider>, AppError> {
        let kind = ProviderRefKind::parse(&spec.provider_type);
        self.providers.get(&kind).cloned().ok_or_else(|| {
            AppError::InvalidInput(format!("unknown provider type {}", spec.provider_type))
        })
    }

    pub fn validate(&self, spec: &ProviderRef) -> Result<(), ProviderError> {
        let provider = self
            .providers
            .get(&ProviderRefKind::parse(&spec.provider_type))
            .ok_or_else(|| ProviderError::Validation(format!("unknown {}", spec.provider_type)))?;
        provider.validate(spec)
    }
}

impl Default for ProviderRegistry {
    fn default() -> Self {
        Self::new()
    }
}

use carton_wire::CreateInstanceRequest;

#[derive(Debug, Clone)]
pub struct PlacementDecision {
    pub node_id: String,
}

pub fn place_instance(req: &CreateInstanceRequest) -> PlacementDecision {
    let preferred = req
        .provider
        .preferences
        .get("node")
        .and_then(|v| v.as_str())
        .unwrap_or("origin-1");
    PlacementDecision {
        node_id: preferred.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_wire::ProviderRef;

    #[test]
    fn honors_preferred_node_label() {
        let req = CreateInstanceRequest {
            name: "x".into(),
            tenant: "t".into(),
            artifact_id: "art".into(),
            kernel_artifact_id: String::new(),
            resources: Default::default(),
            network: Default::default(),
            env: Default::default(),
            provider: ProviderRef {
                provider_type: "process-local".into(),
                preferences: serde_json::json!({ "node": "origin-7" }),
            },
            labels: Default::default(),
        };
        assert_eq!(place_instance(&req).node_id, "origin-7");
    }
}

use carton_config::BinderConfig;
use carton_synvoid::{AgentSiteUpsert, SynvoidAgentClient};

pub struct BinderRuntime {
    cfg: BinderConfig,
    client: SynvoidAgentClient,
}

impl BinderRuntime {
    pub fn new(cfg: BinderConfig, agent_token: String) -> Self {
        let client = SynvoidAgentClient::new(cfg.synvoid.admin_url.clone(), agent_token);
        Self { cfg, client }
    }

    pub async fn bind_instance_ready(
        &self,
        site_id: &str,
        upstream: &str,
        domains: Vec<String>,
    ) -> Result<(), carton_synvoid::SynvoidError> {
        if self.cfg.synvoid.upstream_allowlist_check {
            let ok = SynvoidAgentClient::validate_upstream_allowlist(
                upstream,
                &["http://127.0.0.1", "http://10.42."],
            );
            if !ok {
                tracing::warn!(upstream, "upstream failed allowlist pre-check");
                return Err(carton_synvoid::SynvoidError::Api {
                    status: 400,
                    body: "upstream not allowlisted".into(),
                });
            }
        }
        let site = AgentSiteUpsert {
            site_id: site_id.to_string(),
            domains,
            default_upstream: upstream.to_string(),
            ownership_agent_id: "carton-binder".into(),
        };
        self.client.upsert_site(&site).await?;
        self.client.apply_reload().await
    }

    pub fn config(&self) -> &BinderConfig {
        &self.cfg
    }
}

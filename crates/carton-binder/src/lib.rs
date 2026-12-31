mod carton_client;
mod sse;
mod synvoid_fleet;

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::Duration;

use carton_config::BinderConfig;
use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_synvoid::{
    synvoid_admin_http_client, validate_synvoid_ca_cert_env, AgentSiteUpsert, HttpClientError,
    SynvoidAgentClient,
};
use carton_wire::{Endpoint, EndpointScope};
use reqwest::Client;
use tracing::{info, warn};

pub use carton_client::CartonControllerClient;
pub use sse::{run_sse_once, BinderLoopState, SseSessionParams};

use synvoid_fleet::SynvoidFleet;

pub struct BinderRuntime {
    cfg: BinderConfig,
    synvoid: SynvoidFleet,
}

#[derive(Debug, thiserror::Error)]
pub enum BindError {
    #[error("missing label {0}")]
    MissingLabel(String),
    #[error("missing internal upstream endpoint")]
    MissingUpstream,
    #[error("invalid synvoid.domains json: {0}")]
    InvalidDomains(String),
    #[error("synvoid: {0}")]
    Synvoid(#[from] carton_synvoid::SynvoidError),
    #[error("carton: {0}")]
    Carton(#[from] carton_client::CartonClientError),
    #[error("data plane not applied: {0}")]
    DataPlaneNotApplied(String),
    #[error("upstream check failed: {0}")]
    UpstreamUnhealthy(String),
    #[error("fleet rehash failed")]
    FleetRehashFailed,
    #[error("synvoid site delete failed: {0}")]
    DeleteFailed(String),
    #[error("instance not eligible for bind")]
    NotEligible,
}

impl BinderRuntime {
    pub fn new(cfg: BinderConfig, agent_token: String) -> Result<Self, HttpClientError> {
        validate_synvoid_ca_cert_env()?;
        let http = synvoid_admin_http_client()?;
        Ok(Self::new_with_synvoid_http(cfg, agent_token, Some(http)))
    }

    pub fn new_with_synvoid_http(
        cfg: BinderConfig,
        agent_token: String,
        synvoid_http: Option<Client>,
    ) -> Self {
        let urls = cfg.synvoid_admin_urls();
        let synvoid = match synvoid_http {
            None => SynvoidFleet::new(&urls, &agent_token),
            Some(http) => SynvoidFleet::new_with_http(&urls, &agent_token, Some(http)),
        };
        Self { cfg, synvoid }
    }

    pub fn config(&self) -> &BinderConfig {
        &self.cfg
    }

    pub async fn handle_carton_event(
        &self,
        carton: &CartonControllerClient,
        event: &CartonEvent,
    ) -> Result<(), BindError> {
        match event {
            CartonEvent::InstanceReady {
                instance_id,
                endpoints,
                labels,
                ..
            } => {
                self.bind_instance_ready(carton, instance_id, endpoints, labels)
                    .await
            }
            CartonEvent::InstanceDeleted {
                instance_id,
                labels,
                ..
            } => {
                let site_id = site_id_from_labels(labels, &self.cfg.behavior.site_id_from_label);
                self.bind_instance_deleted(carton, instance_id, site_id.as_deref())
                    .await
            }
            _ => Ok(()),
        }
    }

    pub async fn bind_instance_ready(
        &self,
        carton: &CartonControllerClient,
        instance_id: &InstanceId,
        endpoints: &[Endpoint],
        labels: &BTreeMap<String, String>,
    ) -> Result<(), BindError> {
        let instance = carton.get_instance(instance_id).await?;
        if !CartonControllerClient::instance_ready_for_bind(&instance) {
            return Err(BindError::NotEligible);
        }

        let site_id = labels
            .get(&self.cfg.behavior.site_id_from_label)
            .ok_or_else(|| BindError::MissingLabel(self.cfg.behavior.site_id_from_label.clone()))?
            .clone();

        let upstream = primary_internal_upstream(endpoints).ok_or(BindError::MissingUpstream)?;
        let domains = domains_from_labels(labels, &site_id, &self.cfg.behavior.domains_from_label)?;

        if self.cfg.synvoid.upstream_allowlist_check
            && !SynvoidAgentClient::validate_upstream_allowlist(&upstream)
        {
            warn!(upstream, %site_id, "upstream failed allowlist pre-check");
            let reason = "upstream not allowlisted".to_string();
            self.fail_closed(carton, instance_id, &reason).await?;
            return Err(BindError::Synvoid(carton_synvoid::SynvoidError::Api {
                status: 400,
                body: reason,
            }));
        }

        let site = AgentSiteUpsert {
            site_id: site_id.clone(),
            domains,
            default_upstream: upstream,
        };

        let priors = self.synvoid.prior_configs(&site_id).await?;
        let bind_result = self
            .apply_site_and_mark_live(carton, instance_id, &site, &priors)
            .await;
        if let Err(err) = bind_result {
            let reason = err.to_string();
            let _ = self.fail_closed(carton, instance_id, &reason).await;
            return Err(err);
        }
        Ok(())
    }

    async fn apply_site_and_mark_live(
        &self,
        carton: &CartonControllerClient,
        instance_id: &InstanceId,
        site: &AgentSiteUpsert,
        priors: &[Option<serde_json::Value>],
    ) -> Result<(), BindError> {
        if let Err(err) = self.synvoid.upsert_site_all(site, priors).await {
            // `upsert_site_all` already rolls back POPs that succeeded before the failure.
            return Err(BindError::Synvoid(err));
        }

        if self.cfg.behavior.check_upstream_before_live {
            if let Err(err) = self.synvoid.check_upstream_all(&site.site_id).await {
                self.synvoid.rollback_site(&site.site_id, priors).await;
                return Err(BindError::UpstreamUnhealthy(err.to_string()));
            }
        }

        if self.cfg.fleet.multi_worker_rehash {
            self.run_fleet_rehash().await?;
        }

        if let Err(err) = carton.set_live(instance_id, true).await {
            self.synvoid.rollback_site(&site.site_id, priors).await;
            let _ = carton.set_live(instance_id, false).await;
            return Err(BindError::Carton(err));
        }

        info!(%site.site_id, %instance_id, pops = self.cfg.synvoid_admin_urls().len(), "instance marked live after SynVoid apply");
        Ok(())
    }

    pub async fn bind_instance_deleted(
        &self,
        carton: &CartonControllerClient,
        instance_id: &InstanceId,
        site_id: Option<&str>,
    ) -> Result<(), BindError> {
        let _ = carton.set_live(instance_id, false).await;

        let Some(site_id) = site_id else {
            let reason = "delete missing synvoid.site_id label on event".to_string();
            carton.report_apply_failed(instance_id, &reason).await?;
            return Err(BindError::DeleteFailed(reason));
        };

        match self.synvoid.delete_site_all_with_retry(site_id).await {
            Ok(()) => Ok(()),
            Err(err) => {
                let reason = format!("synvoid delete failed: {err}");
                carton.report_apply_failed(instance_id, &reason).await?;
                Err(BindError::DeleteFailed(reason))
            }
        }
    }

    pub async fn reconcile_instances(
        &self,
        carton: &CartonControllerClient,
        state: &mut BinderLoopState,
    ) -> Result<(), carton_client::CartonClientError> {
        let instances = carton.list_instances().await?;
        state.site_by_instance.clear();
        for instance in &instances {
            if let Some(site_id) =
                site_id_from_labels(&instance.labels, &self.cfg.behavior.site_id_from_label)
            {
                state.site_by_instance.insert(instance.id.clone(), site_id);
            }
            if CartonControllerClient::instance_ready_for_bind(instance) {
                if let Err(err) = self
                    .bind_instance_ready(
                        carton,
                        &instance.id,
                        &instance.endpoints,
                        &instance.labels,
                    )
                    .await
                {
                    if !matches!(err, BindError::NotEligible) {
                        warn!(instance_id = %instance.id, %err, "reconcile bind failed");
                    }
                }
            }
        }
        Ok(())
    }

    async fn fail_closed(
        &self,
        carton: &CartonControllerClient,
        instance_id: &InstanceId,
        reason: &str,
    ) -> Result<(), BindError> {
        warn!(%instance_id, reason, "binder apply failed (fail-closed)");
        carton.report_apply_failed(instance_id, reason).await?;
        let _ = carton.set_live(instance_id, false).await;
        Ok(())
    }

    async fn run_fleet_rehash(&self) -> Result<(), BindError> {
        let Some(argv) = self.cfg.fleet_rehash_argv() else {
            warn!("multi_worker_rehash enabled but fleet_rehash_argv unset");
            return Err(BindError::FleetRehashFailed);
        };
        let (program, args) = argv.split_first().ok_or(BindError::FleetRehashFailed)?;

        let status = tokio::time::timeout(
            Duration::from_secs(60),
            tokio::process::Command::new(program)
                .args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .status(),
        )
        .await
        .map_err(|_| BindError::FleetRehashFailed)?
        .map_err(|_| BindError::FleetRehashFailed)?;

        if status.success() {
            info!("fleet_rehash_argv succeeded");
            Ok(())
        } else {
            warn!(?status, "fleet_rehash_argv exited non-zero");
            Err(BindError::FleetRehashFailed)
        }
    }
}

fn primary_internal_upstream(endpoints: &[Endpoint]) -> Option<String> {
    endpoints
        .iter()
        .find(|e| e.scope == EndpointScope::Internal)
        .map(|e| e.url.clone())
}

fn domains_from_labels(
    labels: &BTreeMap<String, String>,
    site_id: &str,
    domains_label: &str,
) -> Result<Vec<String>, BindError> {
    if let Some(raw) = labels.get(domains_label) {
        let parsed: Vec<String> =
            serde_json::from_str(raw).map_err(|e| BindError::InvalidDomains(e.to_string()))?;
        if parsed.is_empty() {
            return Err(BindError::InvalidDomains("empty domains array".into()));
        }
        let mut domains = parsed;
        if domains.first().map(String::as_str) != Some(site_id) {
            domains.insert(0, site_id.to_string());
        }
        Ok(domains)
    } else {
        Ok(vec![site_id.to_string()])
    }
}

fn site_id_from_labels(labels: &BTreeMap<String, String>, label_key: &str) -> Option<String> {
    labels.get(label_key).cloned()
}

pub fn warn_insecure_http(label: &str, url: &str) {
    let Ok(parsed) = url::Url::parse(url) else {
        return;
    };
    if parsed.scheme() != "http" {
        return;
    }
    let Some(host) = parsed.host() else {
        return;
    };
    let loopback = match host {
        url::Host::Domain(d) => d == "localhost",
        url::Host::Ipv4(ip) => ip.is_loopback(),
        url::Host::Ipv6(ip) => ip.is_loopback(),
    };
    if !loopback {
        warn!(%label, %url, "plain http against a non-loopback host");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primary_internal_upstream_requires_internal_scope() {
        let endpoints = vec![
            Endpoint {
                scheme: "http".into(),
                host: "public".into(),
                port: 80,
                url: "http://public".into(),
                scope: EndpointScope::Public,
            },
            Endpoint {
                scheme: "http".into(),
                host: "10.42.0.1".into(),
                port: 8080,
                url: "http://10.42.0.1:8080".into(),
                scope: EndpointScope::Internal,
            },
        ];
        assert_eq!(
            primary_internal_upstream(&endpoints).as_deref(),
            Some("http://10.42.0.1:8080")
        );
        assert!(primary_internal_upstream(&endpoints[..1]).is_none());
    }
}

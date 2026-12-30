mod carton_client;

use std::collections::BTreeMap;
use std::process::Stdio;

use carton_config::BinderConfig;
use carton_core::InstanceId;
use carton_events::CartonEvent;
use carton_synvoid::{AgentSiteUpsert, SiteRoutingApplyOutcome, SynvoidAgentClient};
use carton_wire::{Endpoint, EndpointScope};
use tracing::{info, warn};

pub use carton_client::CartonControllerClient;

pub struct BinderRuntime {
    cfg: BinderConfig,
    synvoid: SynvoidAgentClient,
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
}

impl BinderRuntime {
    pub fn new(cfg: BinderConfig, agent_token: String) -> Self {
        let synvoid = SynvoidAgentClient::new(cfg.synvoid.admin_url.clone(), agent_token);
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
            CartonEvent::InstanceDeleted { instance_id, .. } => {
                self.bind_instance_deleted(carton, instance_id, None).await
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
        let site_id = labels
            .get(&self.cfg.behavior.site_id_from_label)
            .ok_or_else(|| BindError::MissingLabel(self.cfg.behavior.site_id_from_label.clone()))?
            .clone();

        let upstream = primary_internal_upstream(endpoints).ok_or(BindError::MissingUpstream)?;
        let domains = domains_from_labels(labels, &site_id, &self.cfg.behavior.domains_from_label)?;

        if self.cfg.synvoid.upstream_allowlist_check {
            let ok = SynvoidAgentClient::validate_upstream_allowlist(
                &upstream,
                &["http://127.0.0.1", "http://10.42."],
            );
            if !ok {
                warn!(upstream, %site_id, "upstream failed allowlist pre-check");
                let reason = "upstream not allowlisted".to_string();
                self.fail_closed(carton, instance_id, &reason).await?;
                return Err(BindError::Synvoid(carton_synvoid::SynvoidError::Api {
                    status: 400,
                    body: reason,
                }));
            }
        }

        let site = AgentSiteUpsert {
            site_id: site_id.clone(),
            domains,
            default_upstream: upstream,
            ownership_agent_id: self.cfg.synvoid.ownership_agent_id.clone(),
        };

        let bind_result = self
            .apply_site_and_mark_live(carton, instance_id, &site)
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
    ) -> Result<(), BindError> {
        let mut outcome = self.synvoid.upsert_site(site).await?;
        if !data_plane_ok(&outcome) {
            outcome = self.synvoid.apply_agent_data_plane().await?;
        }
        if !data_plane_ok(&outcome) {
            let detail = outcome
                .skipped_reason
                .unwrap_or_else(|| "explicit apply did not apply".into());
            return Err(BindError::DataPlaneNotApplied(detail));
        }

        if self.cfg.behavior.check_upstream_before_live {
            let check = self.synvoid.check_upstream(&site.site_id).await?;
            if check.status != "healthy" {
                return Err(BindError::UpstreamUnhealthy(check.message));
            }
        }

        if self.cfg.fleet.multi_worker_rehash {
            self.run_fleet_rehash().await;
        }

        carton.set_live(instance_id, true).await?;
        info!(%site.site_id, %instance_id, "instance marked live after SynVoid apply");
        Ok(())
    }

    pub async fn bind_instance_deleted(
        &self,
        carton: &CartonControllerClient,
        instance_id: &InstanceId,
        site_id: Option<&str>,
    ) -> Result<(), BindError> {
        if let Some(site_id) = site_id {
            if let Err(err) = self.synvoid.delete_site(site_id).await {
                warn!(%site_id, %err, "synvoid site delete failed");
            }
        }
        if let Err(err) = carton.set_live(instance_id, false).await {
            warn!(%instance_id, %err, "could not clear live on delete (instance may be gone)");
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
        Ok(())
    }

    async fn run_fleet_rehash(&self) {
        let Some(cmd) = &self.cfg.fleet.fleet_rehash_command else {
            warn!("multi_worker_rehash enabled but fleet_rehash_command unset");
            return;
        };
        match tokio::process::Command::new("sh")
            .arg("-c")
            .arg(cmd)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
        {
            Ok(status) if status.success() => info!("fleet_rehash_command succeeded"),
            Ok(status) => warn!(?status, "fleet_rehash_command exited non-zero"),
            Err(err) => warn!(%err, "fleet_rehash_command failed to start"),
        }
    }
}

fn data_plane_ok(outcome: &SiteRoutingApplyOutcome) -> bool {
    outcome.applied
}

fn primary_internal_upstream(endpoints: &[Endpoint]) -> Option<String> {
    endpoints
        .iter()
        .find(|e| e.scope == EndpointScope::Internal)
        .map(|e| e.url.clone())
        .or_else(|| endpoints.first().map(|e| e.url.clone()))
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

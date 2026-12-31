use reqwest::Client;
use serde_json::Value;
use tracing::warn;

use carton_synvoid::{AgentSiteUpsert, SynvoidAgentClient, SynvoidError};

#[derive(Clone)]
pub struct SynvoidFleet {
    clients: Vec<(String, SynvoidAgentClient)>,
}

impl SynvoidFleet {
    pub fn new(admin_urls: &[String], token: &str) -> Self {
        Self::new_with_http(admin_urls, token, None)
    }

    pub fn new_with_http(admin_urls: &[String], token: &str, http: Option<Client>) -> Self {
        let clients = admin_urls
            .iter()
            .map(|base| {
                let trimmed = base.trim_end_matches('/').to_string();
                let client = match &http {
                    Some(h) => SynvoidAgentClient::with_http(trimmed.clone(), token, h.clone()),
                    None => SynvoidAgentClient::new(trimmed.clone(), token.to_string()).expect(
                        "synvoid HTTP client (validate CARTON_SYNVOID_CA_CERT at binder startup)",
                    ),
                };
                (trimmed, client)
            })
            .collect();
        Self { clients }
    }

    pub async fn prior_configs(&self, site_id: &str) -> Result<Vec<Option<Value>>, SynvoidError> {
        let mut out = Vec::with_capacity(self.clients.len());
        for (_, client) in &self.clients {
            out.push(client.get_site_config(site_id).await?);
        }
        Ok(out)
    }

    pub async fn upsert_site_all(
        &self,
        site: &AgentSiteUpsert,
        priors: &[Option<Value>],
    ) -> Result<(), SynvoidError> {
        let mut applied = 0usize;
        for (label, client) in &self.clients {
            match apply_site_on_pop(client, site).await {
                Ok(()) => applied += 1,
                Err(err) => {
                    self.rollback_indices(site.site_id.as_str(), priors, applied)
                        .await;
                    return Err(SynvoidError::Api {
                        status: 502,
                        body: format!("{label}: {err}"),
                    });
                }
            }
        }
        Ok(())
    }

    pub async fn check_upstream_all(&self, site_id: &str) -> Result<(), SynvoidError> {
        for (label, client) in &self.clients {
            let check = client.check_upstream(site_id).await?;
            if check.status != "healthy" {
                return Err(SynvoidError::Api {
                    status: 503,
                    body: format!("{label}: {}", check.message),
                });
            }
        }
        Ok(())
    }

    pub async fn delete_site_all_with_retry(&self, site_id: &str) -> Result<(), SynvoidError> {
        let mut last_err = None;
        for (label, client) in &self.clients {
            match delete_with_retry(client, site_id).await {
                Ok(()) => {}
                Err(err) => {
                    warn!(pop = %label, %site_id, %err, "synvoid delete failed");
                    last_err = Some(err);
                }
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(())
    }

    pub async fn rollback_site(&self, site_id: &str, priors: &[Option<Value>]) {
        self.rollback_indices(site_id, priors, self.clients.len())
            .await;
    }

    async fn rollback_indices(&self, site_id: &str, priors: &[Option<Value>], count: usize) {
        for i in 0..count.min(self.clients.len()) {
            let (label, client) = &self.clients[i];
            let prior = priors.get(i).and_then(|p| p.as_ref());
            match prior {
                None => {
                    if let Err(err) = client.delete_site(site_id).await {
                        warn!(pop = %label, %site_id, %err, "rollback delete failed");
                    }
                }
                Some(config) => {
                    if let Err(err) = client.put_site_config(site_id, config).await {
                        warn!(pop = %label, %site_id, %err, "rollback restore failed");
                    }
                }
            }
        }
    }
}

async fn apply_site_on_pop(
    client: &SynvoidAgentClient,
    site: &AgentSiteUpsert,
) -> Result<(), SynvoidError> {
    let mut outcome = client.upsert_site(site).await?;
    if !outcome.applied {
        outcome = client.apply_agent_data_plane().await?;
    }
    if !outcome.applied {
        let detail = outcome
            .skipped_reason
            .unwrap_or_else(|| "data plane not applied".into());
        return Err(SynvoidError::Api {
            status: 502,
            body: detail,
        });
    }
    Ok(())
}

async fn delete_with_retry(client: &SynvoidAgentClient, site_id: &str) -> Result<(), SynvoidError> {
    const ATTEMPTS: u32 = 3;
    let mut last = None;
    for attempt in 1..=ATTEMPTS {
        match client.delete_site(site_id).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                last = Some(err);
                if attempt < ATTEMPTS {
                    tokio::time::sleep(std::time::Duration::from_millis(200 * u64::from(attempt)))
                        .await;
                }
            }
        }
    }
    Err(last.expect("last error"))
}

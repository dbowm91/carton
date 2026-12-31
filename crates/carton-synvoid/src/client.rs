use std::net::IpAddr;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use url::Url;

use crate::http::{synvoid_admin_http_client, validate_site_id, HttpClientError};

#[derive(Debug, thiserror::Error)]
pub enum SynvoidError {
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    #[error("api error {status}: {body}")]
    Api { status: u16, body: String },
    #[error("invalid site id")]
    InvalidSiteId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSiteUpsert {
    pub site_id: String,
    pub domains: Vec<String>,
    pub default_upstream: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SiteRoutingApplyOutcome {
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub router_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped_reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct AgentSiteMutationResponse {
    data_plane: SiteRoutingApplyOutcome,
}

#[derive(Debug, Clone, Deserialize)]
struct AgentApplyResponse {
    data_plane: SiteRoutingApplyOutcome,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AgentUpstreamCheckResponse {
    pub site_id: String,
    pub status: String,
    pub message: String,
}

#[derive(Clone)]
pub struct SynvoidAgentClient {
    base: String,
    token: String,
    http: Client,
}

impl SynvoidAgentClient {
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Result<Self, HttpClientError> {
        Ok(Self {
            base: base.into(),
            token: token.into(),
            http: synvoid_admin_http_client()?,
        })
    }

    pub fn with_http(base: impl Into<String>, token: impl Into<String>, http: Client) -> Self {
        Self {
            base: base.into(),
            token: token.into(),
            http,
        }
    }

    fn api_root(&self) -> String {
        self.base.trim_end_matches('/').to_string()
    }

    fn site_path(&self, site_id: &str) -> Result<String, SynvoidError> {
        if !validate_site_id(site_id) {
            return Err(SynvoidError::InvalidSiteId);
        }
        Ok(format!("{}/api/agent/sites/{}", self.api_root(), site_id))
    }

    pub async fn get_site_config(&self, site_id: &str) -> Result<Option<Value>, SynvoidError> {
        let get_url = self.site_path(site_id)?;
        let get_resp = self
            .http
            .get(&get_url)
            .bearer_auth(&self.token)
            .send()
            .await?;

        if get_resp.status().as_u16() == 404 {
            return Ok(None);
        }
        if !get_resp.status().is_success() {
            let status = get_resp.status().as_u16();
            let body = get_resp.text().await.unwrap_or_default();
            return Err(SynvoidError::Api { status, body });
        }
        let existing: Value = get_resp.json().await?;
        Ok(existing.get("config").cloned())
    }

    pub async fn upsert_site(
        &self,
        site: &AgentSiteUpsert,
    ) -> Result<SiteRoutingApplyOutcome, SynvoidError> {
        let site_id = &site.site_id;
        if !validate_site_id(site_id) {
            return Err(SynvoidError::InvalidSiteId);
        }
        let get_url = self.site_path(site_id)?;
        let get_resp = self
            .http
            .get(&get_url)
            .bearer_auth(&self.token)
            .send()
            .await?;

        if get_resp.status().is_success() {
            let existing: Value = get_resp.json().await?;
            let mut config = existing
                .get("config")
                .cloned()
                .unwrap_or_else(|| json!({ "site": {}, "ownership": {} }));
            if let Some(site_obj) = config.get_mut("site").and_then(|v| v.as_object_mut()) {
                site_obj.insert("domains".into(), json!(site.domains));
                if !site_obj.contains_key("upstream") {
                    site_obj.insert("upstream".into(), json!({}));
                }
            }
            if let Some(upstream) = config
                .get_mut("site")
                .and_then(|s| s.get_mut("upstream"))
                .and_then(|u| u.as_object_mut())
            {
                upstream.insert("default".into(), json!(site.default_upstream));
            }
            return self.put_site_config(site_id, &config).await;
        }

        if get_resp.status().as_u16() != 404 {
            let status = get_resp.status().as_u16();
            let body = get_resp.text().await.unwrap_or_default();
            return Err(SynvoidError::Api { status, body });
        }

        let create_url = format!("{}/api/agent/sites", self.api_root());
        let body = json!({
            "domains": site.domains,
            "default_upstream": site.default_upstream,
        });
        let resp = self
            .http
            .post(create_url)
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await?;
        parse_mutation_response(resp).await.map(|r| r.data_plane)
    }

    pub async fn put_site_config(
        &self,
        site_id: &str,
        config: &Value,
    ) -> Result<SiteRoutingApplyOutcome, SynvoidError> {
        let url = self.site_path(site_id)?;
        let resp = self
            .http
            .put(url)
            .bearer_auth(&self.token)
            .json(&json!({ "config": config }))
            .send()
            .await?;
        parse_mutation_response(resp).await.map(|r| r.data_plane)
    }

    pub async fn delete_site(&self, site_id: &str) -> Result<(), SynvoidError> {
        let url = self.site_path(site_id)?;
        let resp = self
            .http
            .delete(url)
            .bearer_auth(&self.token)
            .send()
            .await?;
        let status = resp.status();
        if status.is_success() || status.as_u16() == 404 {
            Ok(())
        } else {
            Err(SynvoidError::Api {
                status: status.as_u16(),
                body: resp.text().await.unwrap_or_default(),
            })
        }
    }

    pub async fn apply_agent_data_plane(&self) -> Result<SiteRoutingApplyOutcome, SynvoidError> {
        let url = format!("{}/api/agent/apply", self.api_root());
        let resp = self
            .http
            .post(url)
            .bearer_auth(&self.token)
            .json(&json!({}))
            .send()
            .await?;
        let parsed: AgentApplyResponse = parse_json_response(resp).await?;
        Ok(parsed.data_plane)
    }

    pub async fn check_upstream(
        &self,
        site_id: &str,
    ) -> Result<AgentUpstreamCheckResponse, SynvoidError> {
        let url = format!(
            "{}/api/agent/sites/{}/check-upstream",
            self.api_root(),
            site_id
        );
        if !validate_site_id(site_id) {
            return Err(SynvoidError::InvalidSiteId);
        }
        let resp = self.http.post(url).bearer_auth(&self.token).send().await?;
        parse_json_response(resp).await
    }

    /// Parse upstream URL and ensure host is loopback or on the 10.42.0.0/16 overlay.
    pub fn validate_upstream_allowlist(url: &str) -> bool {
        let parsed = match Url::parse(url) {
            Ok(u) => u,
            Err(_) => return false,
        };
        let host = match parsed.host() {
            Some(h) => h,
            None => return false,
        };
        match host {
            url::Host::Domain("localhost") => true,
            url::Host::Ipv4(ip) => upstream_host_allowed_ip(IpAddr::V4(ip)),
            url::Host::Ipv6(ip) => ip.is_loopback(),
            _ => false,
        }
    }

    pub fn preview_site_payload(site: &AgentSiteUpsert) -> Value {
        serde_json::to_value(site).unwrap_or(Value::Null)
    }
}

fn upstream_host_allowed_ip(ip: IpAddr) -> bool {
    if ip.is_loopback() {
        return true;
    }
    let IpAddr::V4(v4) = ip else {
        return false;
    };
    let octets = v4.octets();
    octets[0] == 10 && octets[1] == 42
}

async fn parse_mutation_response(
    resp: reqwest::Response,
) -> Result<AgentSiteMutationResponse, SynvoidError> {
    parse_json_response(resp).await
}

async fn parse_json_response<T: for<'de> Deserialize<'de>>(
    resp: reqwest::Response,
) -> Result<T, SynvoidError> {
    if resp.status().is_success() {
        Ok(resp.json().await?)
    } else {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        Err(SynvoidError::Api { status, body })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowlist_rejects_evil_loopback_prefix() {
        assert!(SynvoidAgentClient::validate_upstream_allowlist(
            "http://127.0.0.1:8080"
        ));
        assert!(!SynvoidAgentClient::validate_upstream_allowlist(
            "http://127.0.0.1.evil:8080"
        ));
        assert!(SynvoidAgentClient::validate_upstream_allowlist(
            "http://10.42.7.12:8080"
        ));
        assert!(!SynvoidAgentClient::validate_upstream_allowlist(
            "http://evil.example:8080"
        ));
    }
}

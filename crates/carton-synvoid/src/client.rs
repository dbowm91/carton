use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, thiserror::Error)]
pub enum SynvoidError {
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    #[error("api error {status}: {body}")]
    Api { status: u16, body: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSiteUpsert {
    pub site_id: String,
    pub domains: Vec<String>,
    pub default_upstream: String,
    pub ownership_agent_id: String,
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
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            token: token.into(),
            http: Client::new(),
        }
    }

    fn api_root(&self) -> String {
        self.base.trim_end_matches('/').to_string()
    }

    pub async fn upsert_site(
        &self,
        site: &AgentSiteUpsert,
    ) -> Result<SiteRoutingApplyOutcome, SynvoidError> {
        let site_id = &site.site_id;
        let get_url = format!("{}/api/agent/sites/{}", self.api_root(), site_id);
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
            return self
                .put_site_config(site_id, &config)
                .await
                .map(|r| r.data_plane);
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

    async fn put_site_config(
        &self,
        site_id: &str,
        config: &Value,
    ) -> Result<AgentSiteMutationResponse, SynvoidError> {
        let url = format!("{}/api/agent/sites/{}", self.api_root(), site_id);
        let resp = self
            .http
            .put(url)
            .bearer_auth(&self.token)
            .json(&json!({ "config": config }))
            .send()
            .await?;
        parse_mutation_response(resp).await
    }

    pub async fn delete_site(&self, site_id: &str) -> Result<(), SynvoidError> {
        let url = format!("{}/api/agent/sites/{}", self.api_root(), site_id);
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
        let resp = self.http.post(url).bearer_auth(&self.token).send().await?;
        parse_json_response(resp).await
    }

    pub fn validate_upstream_allowlist(url: &str, prefixes: &[&str]) -> bool {
        prefixes.iter().any(|p| url.starts_with(p))
    }

    pub fn preview_site_payload(site: &AgentSiteUpsert) -> Value {
        serde_json::to_value(site).unwrap_or(Value::Null)
    }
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
    fn allowlist_prefixes_match_overlay_and_loopback() {
        assert!(SynvoidAgentClient::validate_upstream_allowlist(
            "http://10.42.7.12:8080",
            &["http://127.0.0.1", "http://10.42."]
        ));
        assert!(!SynvoidAgentClient::validate_upstream_allowlist(
            "http://evil.example:8080",
            &["http://127.0.0.1", "http://10.42."]
        ));
    }
}

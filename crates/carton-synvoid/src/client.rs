use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;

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

    pub async fn upsert_site(&self, site: &AgentSiteUpsert) -> Result<(), SynvoidError> {
        let url = format!("{}/api/agent/sites", self.base.trim_end_matches('/'));
        let resp = self
            .http
            .post(url)
            .bearer_auth(&self.token)
            .json(site)
            .send()
            .await?;
        if resp.status().is_success() {
            Ok(())
        } else {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            Err(SynvoidError::Api { status, body })
        }
    }

    pub async fn apply_reload(&self) -> Result<(), SynvoidError> {
        let url = format!("{}/api/config/reload", self.base.trim_end_matches('/'));
        let resp = self
            .http
            .post(url)
            .bearer_auth(&self.token)
            .json(&serde_json::json!({}))
            .send()
            .await?;
        if resp.status().is_success() {
            Ok(())
        } else {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            Err(SynvoidError::Api { status, body })
        }
    }

    pub fn validate_upstream_allowlist(url: &str, prefixes: &[&str]) -> bool {
        prefixes.iter().any(|p| url.starts_with(p))
    }

    pub fn preview_site_payload(site: &AgentSiteUpsert) -> Value {
        serde_json::to_value(site).unwrap_or(Value::Null)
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

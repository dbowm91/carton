use carton_core::InstanceId;
use carton_wire::PatchInstanceRequest;
use reqwest::Client;

#[derive(Debug, thiserror::Error)]
pub enum CartonClientError {
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    #[error("carton api {status}: {body}")]
    Api { status: u16, body: String },
}

#[derive(Clone)]
pub struct CartonControllerClient {
    base: String,
    binder_key: String,
    http: Client,
}

impl CartonControllerClient {
    pub fn new(
        base: impl Into<String>,
        _api_key: impl Into<String>,
        binder_key: impl Into<String>,
    ) -> Self {
        Self {
            base: base.into().trim_end_matches('/').to_string(),
            binder_key: binder_key.into(),
            http: Client::new(),
        }
    }

    pub async fn set_live(
        &self,
        instance_id: &InstanceId,
        live: bool,
    ) -> Result<(), CartonClientError> {
        let url = format!("{}/v1/instances/{}", self.base, instance_id);
        let resp = self
            .http
            .patch(&url)
            .bearer_auth(&self.binder_key)
            .json(&PatchInstanceRequest { live: Some(live) })
            .send()
            .await?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(CartonClientError::Api {
                status: resp.status().as_u16(),
                body: resp.text().await.unwrap_or_default(),
            })
        }
    }

    pub async fn report_apply_failed(
        &self,
        instance_id: &InstanceId,
        reason: &str,
    ) -> Result<(), CartonClientError> {
        let url = format!("{}/v1/binder/apply-failed", self.base);
        let resp = self
            .http
            .post(url)
            .bearer_auth(&self.binder_key)
            .json(&serde_json::json!({
                "instance_id": instance_id,
                "reason": reason,
            }))
            .send()
            .await?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(CartonClientError::Api {
                status: resp.status().as_u16(),
                body: resp.text().await.unwrap_or_default(),
            })
        }
    }
}

use carton_core::InstanceId;
use carton_wire::{InstanceResponse, InstanceStatus, PatchInstanceRequest};
use reqwest::Client;

use carton_synvoid::{carton_api_http_client, HttpClientError};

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
    api_key: String,
    binder_key: String,
    http: Client,
}

impl CartonControllerClient {
    pub fn new(
        base: impl Into<String>,
        api_key: impl Into<String>,
        binder_key: impl Into<String>,
    ) -> Result<Self, HttpClientError> {
        Ok(Self {
            base: base.into().trim_end_matches('/').to_string(),
            api_key: api_key.into(),
            binder_key: binder_key.into(),
            http: carton_api_http_client()?,
        })
    }

    pub fn with_http(
        base: impl Into<String>,
        api_key: impl Into<String>,
        binder_key: impl Into<String>,
        http: Client,
    ) -> Self {
        Self {
            base: base.into().trim_end_matches('/').to_string(),
            api_key: api_key.into(),
            binder_key: binder_key.into(),
            http,
        }
    }

    pub async fn get_instance(
        &self,
        instance_id: &InstanceId,
    ) -> Result<InstanceResponse, CartonClientError> {
        let url = format!("{}/v1/instances/{}", self.base, instance_id);
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.api_key)
            .send()
            .await?;
        parse_json(resp).await
    }

    pub async fn list_instances(&self) -> Result<Vec<InstanceResponse>, CartonClientError> {
        let url = format!("{}/v1/instances", self.base);
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.api_key)
            .send()
            .await?;
        parse_json(resp).await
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

    pub fn instance_ready_for_bind(instance: &InstanceResponse) -> bool {
        instance.status == InstanceStatus::Ready && !instance.live
    }
}

async fn parse_json<T: serde::de::DeserializeOwned>(
    resp: reqwest::Response,
) -> Result<T, CartonClientError> {
    if resp.status().is_success() {
        Ok(resp.json().await?)
    } else {
        Err(CartonClientError::Api {
            status: resp.status().as_u16(),
            body: resp.text().await.unwrap_or_default(),
        })
    }
}

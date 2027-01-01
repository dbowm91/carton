use std::fmt;
use std::time::Duration;

use carton_wire::{
    CreateInstanceRequest, CreateRunRequest, CreateSessionRequest, InstanceResponse,
    InstanceStatus, RunResponse, RunStatus, SessionResponse,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

pub const DEFAULT_BASE_URL: &str = "http://127.0.0.1:7443";
pub const BASE_URL_ENV: &str = "CARTON_API_URL";
pub const CONTROLLER_KEY_ENV: &str = "CARTON_CONTROLLER_KEY";
pub const API_KEY_ENV: &str = "CARTON_API_KEY";
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug)]
pub enum ClientError {
    MissingApiKey,
    Transport {
        operation: &'static str,
        message: String,
    },
    Http {
        operation: &'static str,
        status: u16,
        body: String,
    },
    Decode {
        operation: &'static str,
        message: String,
    },
    WaitTimeout {
        instance_id: String,
        last_status: String,
    },
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingApiKey => write!(
                f,
                "missing controller API key: set {CONTROLLER_KEY_ENV} (or {API_KEY_ENV})"
            ),
            Self::Transport { operation, message } => {
                write!(f, "{operation} failed: {message}")
            }
            Self::Http {
                operation,
                status,
                body,
            } => {
                if body.is_empty() {
                    write!(f, "{operation} failed with HTTP {status}")
                } else {
                    write!(f, "{operation} failed with HTTP {status}: {body}")
                }
            }
            Self::Decode { operation, message } => {
                write!(f, "{operation} response could not be decoded: {message}")
            }
            Self::WaitTimeout {
                instance_id,
                last_status,
            } => write!(
                f,
                "timed out waiting for instance {instance_id} to reach a terminal state (last status: {last_status})"
            ),
        }
    }
}

impl std::error::Error for ClientError {}

#[derive(Debug, Clone)]
pub struct CartonApiClient {
    base_url: String,
    api_key: String,
    http: reqwest::Client,
}

impl CartonApiClient {
    pub fn new(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Result<Self, ClientError> {
        let api_key = api_key.into();
        if api_key.trim().is_empty() {
            return Err(ClientError::MissingApiKey);
        }
        let base_url = base_url.into();
        let base_url = base_url.trim_end_matches('/').to_string();
        if base_url.is_empty() {
            return Err(ClientError::Transport {
                operation: "client configuration",
                message: "base URL is empty".into(),
            });
        }
        Ok(Self {
            base_url,
            api_key,
            http: reqwest::Client::new(),
        })
    }

    /// Build from `CARTON_API_URL` (default `http://127.0.0.1:7443`) and
    /// `CARTON_CONTROLLER_KEY`, falling back to `CARTON_API_KEY`.
    pub fn from_env() -> Result<Self, ClientError> {
        let base_url = std::env::var(BASE_URL_ENV).unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());
        let api_key = std::env::var(CONTROLLER_KEY_ENV)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| std::env::var(API_KEY_ENV).ok())
            .unwrap_or_default();
        Self::new(base_url, api_key)
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    async fn decode<T: DeserializeOwned>(
        operation: &'static str,
        resp: reqwest::Response,
    ) -> Result<T, ClientError> {
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::Http {
                operation,
                status: status.as_u16(),
                body: truncate_body(body),
            });
        }
        resp.json::<T>().await.map_err(|e| ClientError::Decode {
            operation,
            message: e.to_string(),
        })
    }

    async fn post_json<T: DeserializeOwned>(
        &self,
        operation: &'static str,
        path: &str,
        body: &impl Serialize,
    ) -> Result<T, ClientError> {
        let resp = self
            .http
            .post(self.url(path))
            .bearer_auth(&self.api_key)
            .json(body)
            .send()
            .await
            .map_err(|e| ClientError::Transport {
                operation,
                message: e.to_string(),
            })?;
        Self::decode(operation, resp).await
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        operation: &'static str,
        path: &str,
    ) -> Result<T, ClientError> {
        let resp = self
            .http
            .get(self.url(path))
            .bearer_auth(&self.api_key)
            .send()
            .await
            .map_err(|e| ClientError::Transport {
                operation,
                message: e.to_string(),
            })?;
        Self::decode(operation, resp).await
    }

    pub async fn create_instance(
        &self,
        request: &CreateInstanceRequest,
    ) -> Result<InstanceResponse, ClientError> {
        self.post_json("create instance", "/v1/instances", request)
            .await
    }

    pub async fn get_instance(&self, instance_id: &str) -> Result<InstanceResponse, ClientError> {
        self.get_json("get instance", &format!("/v1/instances/{instance_id}"))
            .await
    }

    /// Poll until the instance reaches a terminal state (`ready`, `failed`,
    /// or `stopped`) or `timeout` elapses. The final response is returned
    /// even for `failed`/`stopped` so callers can print it and decide on
    /// the exit code.
    pub async fn wait_for_instance_terminal(
        &self,
        instance_id: &str,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<InstanceResponse, ClientError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let current = self.get_instance(instance_id).await?;
            match current.status {
                InstanceStatus::Ready | InstanceStatus::Failed | InstanceStatus::Stopped => {
                    return Ok(current)
                }
                InstanceStatus::Pending | InstanceStatus::Scheduling | InstanceStatus::Starting => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ClientError::WaitTimeout {
                            instance_id: instance_id.to_string(),
                            last_status: format!("{:?}", current.status),
                        });
                    }
                    tokio::time::sleep(poll_interval).await;
                }
            }
        }
    }

    pub async fn create_session(
        &self,
        request: &CreateSessionRequest,
    ) -> Result<SessionResponse, ClientError> {
        self.post_json("create session", "/v1/sessions", request)
            .await
    }

    /// DELETE an instance. The controller answers `204 No Content` for
    /// locally-created instances and `202 Accepted` when the delete was
    /// dispatched to a node, so any 2xx without a JSON body is success.
    pub async fn delete_instance(&self, instance_id: &str) -> Result<(), ClientError> {
        let operation = "delete instance";
        let resp = self
            .http
            .delete(self.url(&format!("/v1/instances/{instance_id}")))
            .bearer_auth(&self.api_key)
            .send()
            .await
            .map_err(|e| ClientError::Transport {
                operation,
                message: e.to_string(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::Http {
                operation,
                status: status.as_u16(),
                body: truncate_body(body),
            });
        }
        Ok(())
    }

    pub async fn create_run(&self, request: &CreateRunRequest) -> Result<RunResponse, ClientError> {
        self.post_json("create run", "/v1/runs", request).await
    }

    pub async fn get_run(&self, run_id: &str) -> Result<RunResponse, ClientError> {
        self.get_json("get run", &format!("/v1/runs/{run_id}"))
            .await
    }

    /// Poll until the run reaches a terminal state (`succeeded`, `failed`,
    /// or `expired`) or `timeout` elapses.
    pub async fn wait_for_run_terminal(
        &self,
        run_id: &str,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<RunResponse, ClientError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let current = self.get_run(run_id).await?;
            match current.status {
                RunStatus::Succeeded | RunStatus::Failed | RunStatus::Expired => {
                    return Ok(current)
                }
                RunStatus::Pending | RunStatus::Running => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ClientError::WaitTimeout {
                            instance_id: run_id.to_string(),
                            last_status: format!("{:?}", current.status),
                        });
                    }
                    tokio::time::sleep(poll_interval).await;
                }
            }
        }
    }
}

fn truncate_body(body: String) -> String {
    const MAX_BODY: usize = 4096;
    if body.len() <= MAX_BODY {
        body
    } else {
        let mut truncated = body[..MAX_BODY].to_string();
        truncated.push_str("... (truncated)");
        truncated
    }
}

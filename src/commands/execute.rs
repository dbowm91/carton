use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use carton_cli::{export_openapi_json, CartonApiClient, ClientError, DEFAULT_POLL_INTERVAL};
use carton_config::{load_binder_toml, load_controller_toml, load_node_toml};
use carton_core::{AppError, AppResult};
use carton_wire::{
    CreateInstanceRequest, CreateSessionRequest, InstanceNetwork, InstanceStatus, ProviderRef,
};

use crate::commands::plan::PlannedAction;

pub async fn execute(action: PlannedAction, config_path: Option<&str>) -> AppResult<()> {
    match action {
        PlannedAction::ConfigTest { role } => configtest(role, config_path),
        PlannedAction::ExportOpenapi => {
            let doc = export_openapi_json().map_err(AppError::Internal)?;
            println!("{doc}");
            Ok(())
        }
        PlannedAction::Deploy {
            provider,
            name,
            tenant,
            artifact_id,
            kernel_artifact_id,
            expose_port,
            wait_ready,
            wait_timeout_secs,
        } => {
            let request = CreateInstanceRequest {
                name,
                tenant,
                artifact_id,
                kernel_artifact_id,
                resources: Default::default(),
                network: InstanceNetwork { expose_port },
                env: BTreeMap::new(),
                provider: ProviderRef {
                    provider_type: provider,
                    preferences: serde_json::Value::Null,
                },
                labels: BTreeMap::new(),
            };
            deploy(&request, wait_ready, Duration::from_secs(wait_timeout_secs)).await
        }
        PlannedAction::SessionStart {
            repo_url,
            tenant,
            provider,
        } => session_start(repo_url, tenant, provider).await,
        PlannedAction::McpServe => {
            let config = carton_mcp::McpServerConfig::from_env();
            carton_mcp::run_stdio(&config)
                .await
                .map_err(|e| AppError::Internal(e.to_string()))
        }
        PlannedAction::ServeController | PlannedAction::ServeNode | PlannedAction::ServeBinder => {
            Err(AppError::Internal(
                "serve actions must go through runtime_launch".into(),
            ))
        }
    }
}

fn client() -> AppResult<CartonApiClient> {
    CartonApiClient::from_env().map_err(|e| match e {
        ClientError::MissingApiKey => AppError::Config(e.to_string()),
        other => AppError::Internal(other.to_string()),
    })
}

fn print_json<T: serde::Serialize>(value: &T) -> AppResult<()> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| AppError::Internal(format!("response could not be serialized: {e}")))?;
    println!("{text}");
    Ok(())
}

async fn deploy(
    request: &CreateInstanceRequest,
    wait_ready: bool,
    wait_timeout: Duration,
) -> AppResult<()> {
    let client = client()?;
    let created = client
        .create_instance(request)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    if !wait_ready {
        return print_json(&created);
    }
    let instance_id = created.id.as_str().to_string();
    let final_state = client
        .wait_for_instance_terminal(&instance_id, wait_timeout, DEFAULT_POLL_INTERVAL)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    print_json(&final_state)?;
    match final_state.status {
        InstanceStatus::Ready => Ok(()),
        InstanceStatus::Failed | InstanceStatus::Stopped => Err(AppError::Internal(format!(
            "instance {instance_id} ended in status {:?} instead of ready",
            final_state.status
        ))),
        other => Err(AppError::Internal(format!(
            "instance {instance_id} ended in unexpected status {other:?}"
        ))),
    }
}

async fn session_start(repo_url: String, tenant: String, provider: String) -> AppResult<()> {
    let request = CreateSessionRequest {
        tenant,
        repo_url,
        base_branch: String::new(),
        resources: Default::default(),
        provider: ProviderRef {
            provider_type: provider,
            preferences: serde_json::Value::Null,
        },
        labels: BTreeMap::new(),
        idle_timeout_seconds: 900,
        max_duration_seconds: 86_400,
    };
    let client = client()?;
    let session = client
        .create_session(&request)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;
    print_json(&session)
}

fn configtest(role: String, config_path: Option<&str>) -> AppResult<()> {
    let dir = config_path
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./config"));
    match role.as_str() {
        "controller" => {
            let bytes = fs::read(dir.join("controller.toml"))
                .map_err(|e| AppError::Config(e.to_string()))?;
            load_controller_toml(&bytes)?;
        }
        "node" => {
            let bytes =
                fs::read(dir.join("node.toml")).map_err(|e| AppError::Config(e.to_string()))?;
            load_node_toml(&bytes)?;
        }
        "binder" => {
            let bytes =
                fs::read(dir.join("binder.toml")).map_err(|e| AppError::Config(e.to_string()))?;
            load_binder_toml(&bytes)?;
        }
        _ => return Err(AppError::Config(format!("unknown role {role}"))),
    }
    println!("configtest ok ({role})");
    Ok(())
}

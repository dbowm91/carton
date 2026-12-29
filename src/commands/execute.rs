use std::fs;
use std::path::PathBuf;

use carton_config::{load_binder_toml, load_controller_toml, load_node_toml};
use carton_core::{AppError, AppResult};

use crate::commands::plan::PlannedAction;

pub fn execute(action: PlannedAction, config_path: Option<&str>) -> AppResult<()> {
    match action {
        PlannedAction::ConfigTest { role } => configtest(role, config_path),
        PlannedAction::ExportOpenapi => {
            println!(
                "{{\"openapi\":\"3.1.0\",\"info\":{{\"title\":\"Carton\",\"version\":\"0.1.0\"}}}}"
            );
            Ok(())
        }
        PlannedAction::Deploy { provider } => {
            println!(
                "deploy stub (P0): would create instance with provider {:?}",
                provider.unwrap_or_else(|| "process-local".into())
            );
            Ok(())
        }
        PlannedAction::SessionStart { repo_url } => {
            println!("session start stub for repo {repo_url}");
            Ok(())
        }
        PlannedAction::McpServe => {
            carton_mcp::run_stdio_skeleton().map_err(|e| AppError::Internal(e.to_string()))
        }
        PlannedAction::ServeController | PlannedAction::ServeNode | PlannedAction::ServeBinder => {
            Err(AppError::Internal(
                "serve actions must go through runtime_launch".into(),
            ))
        }
    }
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

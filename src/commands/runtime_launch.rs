use std::path::PathBuf;
use std::sync::Arc;

use carton_config::{load_binder_toml, load_controller_toml, load_node_toml};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_core::{AppError, AppResult};
use carton_object_store::FileObjectStorage;
use carton_store::{open_store, EventRetention};
use std::time::Duration;

use crate::binder;
use crate::commands::plan::PlannedAction;
use crate::controller;
use crate::node;
use crate::providers::build_default_registry;

pub async fn launch(action: PlannedAction, config_path: Option<&str>) -> AppResult<()> {
    match action {
        PlannedAction::ServeController => launch_controller(config_path).await,
        PlannedAction::ServeNode => launch_node(config_path).await,
        PlannedAction::ServeBinder => launch_binder(config_path).await,
        other => crate::commands::execute::execute(other, config_path).await,
    }
}

async fn launch_controller(config_path: Option<&str>) -> AppResult<()> {
    let dir = config_dir(config_path);
    let bytes =
        std::fs::read(dir.join("controller.toml")).map_err(|e| AppError::Config(e.to_string()))?;
    let cfg = load_controller_toml(&bytes)?;

    let api_key = match std::env::var(&cfg.server.api_key_env) {
        Ok(k) if k.is_empty() => {
            return Err(AppError::Config(format!(
                "env {} must not be empty",
                cfg.server.api_key_env
            )));
        }
        Ok(k) => k,
        Err(_) if cfg.server.allow_dev_api_key_fallback => "dev-key".into(),
        Err(_) => {
            return Err(AppError::Config(format!(
                "missing env {} (set server.allow_dev_api_key_fallback = true only for local dev)",
                cfg.server.api_key_env
            )));
        }
    };
    let binder_api_key =
        std::env::var(&cfg.server.binder_api_key_env).unwrap_or_else(|_| String::new());
    let retention = EventRetention {
        max_age: Duration::from_secs(u64::from(cfg.events.retention_hours) * 3600),
        max_count: cfg.events.retention_max,
    };
    let database_url = std::env::var(&cfg.store.database_url_env).ok();
    let store = open_store(&cfg.store.backend, database_url.as_deref(), retention)
        .await
        .map_err(AppError::Config)?;
    let mut runtime = cfg.runtime.clone();
    if runtime.overlay_cidr.is_empty() {
        runtime.overlay_cidr = cfg.scheduler.overlay_cidr.clone();
    }
    let object_store: SharedObjectStorage = Arc::new(
        FileObjectStorage::with_limits(
            &runtime.object_store_dir,
            runtime.object_store_max_ingest_bytes,
        )
        .map_err(|e| AppError::Config(e.to_string()))?,
    );
    let providers = Arc::new(
        build_default_registry(cfg.policy.allow_process_local, &runtime)
            .map_err(AppError::Config)?,
    );
    let state = Arc::new(ControllerState::new(
        store,
        object_store,
        providers,
        api_key,
        binder_api_key,
        cfg.policy.allow_process_local,
        cfg.policy.untrusted_code_requires_microvm,
        cfg.policy.max_instances_per_tenant,
        runtime,
        cfg.node_ws.clone(),
    ));
    state.spawn_background_tasks();
    let app = build_router((*state).clone());
    controller::serve(app, &cfg.server.listen).await
}

async fn launch_node(config_path: Option<&str>) -> AppResult<()> {
    let dir = config_dir(config_path);
    let bytes =
        std::fs::read(dir.join("node.toml")).map_err(|e| AppError::Config(e.to_string()))?;
    let cfg = load_node_toml(&bytes)?;
    let runtime = carton_config::RuntimeSection::from_node(&cfg);
    let providers = Arc::new(build_default_registry(true, &runtime).map_err(AppError::Config)?);
    node::serve(cfg, providers).await
}

async fn launch_binder(config_path: Option<&str>) -> AppResult<()> {
    let dir = config_dir(config_path);
    let bytes =
        std::fs::read(dir.join("binder.toml")).map_err(|e| AppError::Config(e.to_string()))?;
    let cfg = load_binder_toml(&bytes)?;
    let token = std::env::var(&cfg.synvoid.agent_token_env)
        .map_err(|_| AppError::Config(format!("missing env {}", cfg.synvoid.agent_token_env)))?;
    binder::serve(cfg, token).await
}

fn config_dir(config_path: Option<&str>) -> PathBuf {
    config_path
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./config"))
}

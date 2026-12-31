use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use carton_artifact::{register, validate_boot_artifacts, ArtifactError};
use carton_core::{ArtifactId, InstanceId, RunId, SessionId};
use carton_events::CartonEvent;
use carton_provider::CreateContext;
use carton_scheduler::place_instance;
use carton_store::{ArtifactRecord, InstanceRecord, RunRecord, SessionRecord};
use carton_wire::{
    ArtifactResponse, BinderApplyFailedRequest, CreateInstanceRequest, CreateRunRequest,
    CreateSessionRequest, InstanceResponse, InstanceStatus, PatchInstanceRequest,
    RegisterArtifactRequest, RunResponse, RunStatus, SessionResponse, SessionStatus,
};
use chrono::Utc;
use tower_http::trace::TraceLayer;

use crate::auth::verify_api_key;
use crate::events::{events_sse, require_binder_auth};
use crate::state::ControllerState;

pub fn build_router(state: ControllerState) -> Router {
    Router::new()
        .route("/v1/artifacts", post(create_artifact))
        .route("/v1/artifacts/{id}", get(get_artifact))
        .route("/v1/instances", post(create_instance).get(list_instances))
        .route(
            "/v1/instances/{id}",
            get(get_instance)
                .patch(patch_instance)
                .delete(delete_instance),
        )
        .route("/v1/instances/{id}/stop", post(stop_instance))
        .route("/v1/runs", post(create_run))
        .route("/v1/runs/{id}", get(get_run))
        .route("/v1/sessions", post(create_session))
        .route("/v1/sessions/{id}", get(get_session))
        .route("/v1/sessions/{id}", delete(delete_session))
        .route("/v1/events", get(events_sse))
        .route("/v1/binder/apply-failed", post(binder_apply_failed))
        .route("/health", get(|| async { "ok" }))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn require_auth(
    State(state): State<ControllerState>,
    headers: &HeaderMap,
) -> Result<(), StatusCode> {
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    if verify_api_key(provided, &state.api_key) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn create_artifact(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<RegisterArtifactRequest>,
) -> Result<Json<ArtifactResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let resp = register(body).map_err(artifact_status)?;
    state
        .store
        .insert_artifact(ArtifactRecord(resp.clone()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(resp))
}

async fn get_artifact(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<ArtifactResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = ArtifactId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let rec = state
        .store
        .get_artifact(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(rec.0))
}

async fn create_instance(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<CreateInstanceRequest>,
) -> Result<Json<InstanceResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    enforce_policy(&state, &body.provider.provider_type)?;

    let placement = place_instance(&body);
    let _ = placement;

    let id = InstanceId::new_random();
    let mut status = InstanceStatus::Pending;
    let mut endpoints = vec![];
    let mut provider_job_id = None;

    let boot = resolve_boot_artifacts(&state, &body).await?;
    let mut labels = body.labels.clone();
    labels.insert(
        "carton.provider_type".into(),
        body.provider.provider_type.clone(),
    );

    if let Ok(provider) = state.providers.get_for_spec(&body.provider) {
        if provider.validate(&body.provider).is_ok() {
            let ctx = CreateContext {
                tenant: body.tenant.clone(),
                name: body.name.clone(),
                instance_id: id.as_str().to_string(),
                provider: body.provider.clone(),
                expose_port: body.network.expose_port,
                resources: body.resources.clone(),
                boot,
            };
            if let Ok((job, eps)) = provider.create(ctx).await {
                status = InstanceStatus::Ready;
                endpoints = eps;
                provider_job_id = Some(job.id.0);
            } else {
                status = InstanceStatus::Failed;
            }
        } else {
            status = InstanceStatus::Failed;
        }
    }

    let resp = InstanceResponse {
        id: id.clone(),
        tenant: body.tenant.clone(),
        node_id: None,
        status,
        live: false,
        endpoints,
        health: None,
        labels,
        provider_job_id,
    };
    state
        .store
        .insert_instance(InstanceRecord(resp.clone()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if resp.status == InstanceStatus::Ready {
        emit_event(
            &state,
            CartonEvent::InstanceReady {
                instance_id: id,
                endpoints: resp.endpoints.clone(),
                labels: resp.labels.clone(),
                at: Utc::now(),
            },
        )
        .await;
    }

    Ok(Json(resp))
}

async fn list_instances(
    State(state): State<ControllerState>,
    headers: HeaderMap,
) -> Result<Json<Vec<InstanceResponse>>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let records = state
        .store
        .list_instances()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(records.into_iter().map(|r| r.0).collect()))
}

async fn get_instance(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<InstanceResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = InstanceId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(rec.0))
}

async fn stop_instance(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = InstanceId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let mut rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    teardown_provider_job(&state, &rec.0).await;
    rec.0.status = InstanceStatus::Stopped;
    state
        .store
        .update_instance(rec)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(StatusCode::ACCEPTED)
}

async fn delete_instance(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = InstanceId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let mut rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let labels = rec.0.labels.clone();
    teardown_provider_job(&state, &rec.0).await;
    rec.0.live = false;
    rec.0.status = InstanceStatus::Stopped;
    state
        .store
        .update_instance(rec)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    emit_event(
        &state,
        CartonEvent::InstanceDeleted {
            instance_id: id,
            labels,
            at: Utc::now(),
        },
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

async fn patch_instance(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<PatchInstanceRequest>,
) -> Result<Json<InstanceResponse>, StatusCode> {
    require_binder_auth(&state, &headers).await?;
    let id = InstanceId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let mut rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;

    let Some(live) = body.live else {
        return Err(StatusCode::BAD_REQUEST);
    };
    if live {
        if rec.0.status != InstanceStatus::Ready {
            return Err(StatusCode::CONFLICT);
        }
        rec.0.live = true;
        state
            .store
            .update_instance(rec.clone())
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        emit_event(
            &state,
            CartonEvent::InstanceLive {
                instance_id: id.clone(),
                at: Utc::now(),
            },
        )
        .await;
    } else {
        rec.0.live = false;
        state
            .store
            .update_instance(rec.clone())
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    Ok(Json(rec.0))
}

async fn create_run(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<CreateRunRequest>,
) -> Result<Json<RunResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    enforce_policy(&state, &body.provider.provider_type)?;

    let id = RunId::new_random();
    let resp = RunResponse {
        id: id.clone(),
        status: RunStatus::Pending,
        endpoints: vec![],
        exit_code: None,
    };
    let _ = body;
    state
        .store
        .insert_run(RunRecord(resp.clone()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(resp))
}

async fn get_run(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<RunResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = RunId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let rec = state
        .store
        .get_run(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(rec.0))
}

async fn create_session(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<CreateSessionRequest>,
) -> Result<Json<SessionResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    enforce_policy(&state, &body.provider.provider_type)?;

    let id = SessionId::new_random();
    let resp = SessionResponse {
        id: id.clone(),
        status: SessionStatus::Pending,
        live: false,
        endpoints: vec![],
        labels: body.labels.clone(),
    };
    let _ = body;
    state
        .store
        .insert_session(SessionRecord(resp.clone()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(resp))
}

async fn get_session(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<SessionResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = SessionId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let rec = state
        .store
        .get_session(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(rec.0))
}

async fn delete_session(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = SessionId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    state
        .store
        .delete_session(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn binder_apply_failed(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<BinderApplyFailedRequest>,
) -> Result<StatusCode, StatusCode> {
    require_binder_auth(&state, &headers).await?;
    emit_event(
        &state,
        CartonEvent::BinderApplyFailed {
            instance_id: Some(body.instance_id),
            reason: body.reason,
            at: Utc::now(),
        },
    )
    .await;
    Ok(StatusCode::ACCEPTED)
}

async fn emit_event(state: &ControllerState, event: CartonEvent) {
    if let Err(err) = state.store.append_event(event).await {
        tracing::warn!(%err, "failed to append lifecycle event");
    }
}

fn artifact_status(err: ArtifactError) -> StatusCode {
    match err {
        ArtifactError::Validation(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::BAD_REQUEST,
    }
}

async fn resolve_boot_artifacts(
    state: &ControllerState,
    body: &CreateInstanceRequest,
) -> Result<Option<carton_provider::BootArtifactPaths>, StatusCode> {
    if body.provider.provider_type != "local-firecracker" {
        return Ok(None);
    }
    if body.kernel_artifact_id.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let root_id = ArtifactId::parse(&body.artifact_id).ok_or(StatusCode::BAD_REQUEST)?;
    let kernel_id = ArtifactId::parse(&body.kernel_artifact_id).ok_or(StatusCode::BAD_REQUEST)?;
    let root_rec = state
        .store
        .get_artifact(&root_id)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let kernel_rec = state
        .store
        .get_artifact(&kernel_id)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    validate_boot_artifacts(&root_rec.0, &kernel_rec.0).map_err(|_| StatusCode::BAD_REQUEST)?;

    let cache = state.runtime.artifact_cache_dir.clone();
    let root_artifact = root_rec.0.clone();
    let root_path =
        tokio::task::spawn_blocking(move || carton_artifact::ensure_cached(&cache, &root_artifact))
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .map_err(|_| StatusCode::FAILED_DEPENDENCY)?;
    let cache = state.runtime.artifact_cache_dir.clone();
    let kernel_artifact = kernel_rec.0.clone();
    let kernel_path = tokio::task::spawn_blocking(move || {
        carton_artifact::ensure_cached(&cache, &kernel_artifact)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::FAILED_DEPENDENCY)?;

    Ok(Some(carton_provider::BootArtifactPaths {
        kernel: kernel_path,
        rootfs: root_path,
    }))
}

async fn teardown_provider_job(state: &ControllerState, inst: &InstanceResponse) {
    let Some(job_id) = inst.provider_job_id.as_ref() else {
        return;
    };
    let provider_type = inst
        .labels
        .get("carton.provider_type")
        .cloned()
        .unwrap_or_else(|| "local-firecracker".into());
    let spec = carton_wire::ProviderRef {
        provider_type,
        preferences: serde_json::Value::Null,
    };
    if let Ok(provider) = state.providers.get_for_spec(&spec) {
        let job = carton_provider::ProviderJobId(job_id.clone());
        if let Err(err) = provider.delete(&job).await {
            tracing::warn!(%err, job_id, "provider delete failed");
        }
    }
}

fn enforce_policy(state: &ControllerState, provider_type: &str) -> Result<(), StatusCode> {
    if provider_type == "process-local" {
        if !state.allow_process_local {
            return Err(StatusCode::FORBIDDEN);
        }
    } else if state.untrusted_requires_microvm && provider_type != "local-firecracker" {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
}

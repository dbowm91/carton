use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use carton_artifact::{register, validate_boot_artifacts, ArtifactError};
use carton_core::{ArtifactId, InstanceId, RunId, SessionId};
use carton_events::CartonEvent;
use carton_object_store::ObjectStoreError;
use carton_provider::CreateContext;
use carton_scheduler::{place_instance, PlacementError, SchedulerNode};
use carton_store::{
    ArtifactRecord, InstanceLivePatch, InstanceRecord, InstanceWriteGuard, NodeRecord, RunRecord,
    SessionRecord, StoreError, INSTANCE_DELETED_LABEL,
};
use carton_wire::{
    ArtifactResponse, BinderApplyFailedRequest, CreateInstanceRequest, CreateRunRequest,
    CreateSessionRequest, EnrollNodeRequest, EnrollNodeResponse, InstanceResponse, InstanceStatus,
    PatchInstanceRequest, RegisterArtifactRequest, RunResponse, RunStatus, SessionResponse,
    SessionStatus,
};
use chrono::Utc;
use tokio_util::io::ReaderStream;
use tower_http::trace::TraceLayer;

use crate::auth::verify_api_key;
use crate::events::{events_sse, require_binder_auth};
use crate::node::node_connect_ws;
use crate::node_token::{generate_node_token, token_fingerprint, token_matches_enrolled};
use crate::state::ControllerState;

pub fn build_router(state: ControllerState) -> Router {
    Router::new()
        .route("/v1/artifacts", post(create_artifact))
        .route("/v1/artifacts/{id}", get(get_artifact))
        .route("/v1/artifacts/{id}/blob", get(get_artifact_blob))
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
        .route("/v1/node/connect", get(node_connect_ws))
        .route("/v1/nodes", get(list_nodes).post(enroll_node))
        .route("/v1/nodes/{host_id}/rotate-token", post(rotate_node_token))
        .route("/health", get(|| async { "ok" }))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
}

async fn require_auth(
    State(state): State<ControllerState>,
    headers: &HeaderMap,
) -> Result<(), StatusCode> {
    if verify_api_key(bearer_token(headers), &state.api_key) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn require_operator_or_node_token(
    state: &ControllerState,
    headers: &HeaderMap,
) -> Result<(), StatusCode> {
    if verify_api_key(bearer_token(headers), &state.api_key) {
        return Ok(());
    }
    let Some(token) = bearer_token(headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if node_token_enrolled(state, token).await {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn node_token_enrolled(state: &ControllerState, token: &str) -> bool {
    let Ok(nodes) = state.store.list_nodes().await else {
        return false;
    };
    let hashes: Vec<Option<String>> = nodes.into_iter().map(|n| n.token_hash).collect();
    token_matches_enrolled(token, &hashes)
}

async fn enroll_node(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<EnrollNodeRequest>,
) -> Result<Json<EnrollNodeResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    if body.host_id.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    if state.store.get_node(&body.host_id).await.is_ok() {
        return Err(StatusCode::CONFLICT);
    }
    let token = generate_node_token();
    let fp = token_fingerprint(&token);
    let record = NodeRecord {
        host_id: body.host_id.clone(),
        kvm: false,
        vcpu_free: 0,
        mem_mb_free: 0,
        instances_running: 0,
        schedulable: false,
        last_seen: Utc::now(),
        token_hash: Some(fp),
    };
    state
        .store
        .upsert_node(record)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(EnrollNodeResponse {
        host_id: body.host_id,
        token,
    }))
}

async fn rotate_node_token(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(host_id): Path<String>,
) -> Result<Json<EnrollNodeResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let mut node = state
        .store
        .get_node(&host_id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let token = generate_node_token();
    node.token_hash = Some(token_fingerprint(&token));
    node.schedulable = false;
    node.last_seen = Utc::now();
    state
        .store
        .upsert_node(node)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(EnrollNodeResponse { host_id, token }))
}

async fn list_nodes(
    State(state): State<ControllerState>,
    headers: HeaderMap,
) -> Result<Json<Vec<carton_wire::NodeStatusResponse>>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let nodes = state
        .store
        .list_nodes()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let connected = state.nodes.connected_host_ids().await;
    let out: Vec<carton_wire::NodeStatusResponse> = nodes
        .into_iter()
        .map(|n| {
            let host_id = n.host_id.clone();
            carton_wire::NodeStatusResponse {
                host_id,
                kvm: n.kvm,
                vcpu_free: n.vcpu_free,
                mem_mb_free: n.mem_mb_free,
                instances_running: n.instances_running,
                schedulable: n.schedulable,
                connected: connected.contains(&n.host_id),
                last_seen: n.last_seen,
            }
        })
        .collect();
    Ok(Json(out))
}

async fn create_artifact(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Json(body): Json<RegisterArtifactRequest>,
) -> Result<Json<ArtifactResponse>, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let mut resp = register(body).map_err(artifact_status)?;
    if let Some(file) = resp
        .source
        .get("file")
        .and_then(|v| v.as_str())
        .map(std::path::Path::new)
    {
        validate_import_file(&state, file)?;
        state
            .object_store
            .put_file_verified(&resp.digest, file)
            .await
            .map_err(object_store_status)?;
        resp.replication_status = "available".into();
    }
    state
        .store
        .insert_artifact(ArtifactRecord(resp.clone()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(resp))
}

async fn get_artifact_blob(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, StatusCode> {
    require_operator_or_node_token(&state, &headers).await?;
    let id = ArtifactId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let rec = state
        .store
        .get_artifact(&id)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let file = state
        .object_store
        .open_reader(&rec.0.digest)
        .await
        .map_err(object_store_status)?;
    let stream = ReaderStream::new(file);
    let mut resp = Response::new(Body::from_stream(stream));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-carton-digest"),
        HeaderValue::from_str(&rec.0.digest).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
    );
    Ok(resp)
}

fn validate_import_file(state: &ControllerState, file: &std::path::Path) -> Result<(), StatusCode> {
    let meta = std::fs::metadata(file).map_err(|_| StatusCode::BAD_REQUEST)?;
    if !meta.is_file() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let import_root = &state.runtime.artifact_import_dir;
    std::fs::create_dir_all(import_root).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let root = std::fs::canonicalize(import_root).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let canon = std::fs::canonicalize(file).map_err(|_| StatusCode::BAD_REQUEST)?;
    if !canon.starts_with(&root) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
}

fn object_store_status(err: ObjectStoreError) -> StatusCode {
    match err {
        ObjectStoreError::NotFound => StatusCode::NOT_FOUND,
        ObjectStoreError::DigestMismatch { .. } | ObjectStoreError::InvalidDigest(_) => {
            StatusCode::BAD_REQUEST
        }
        ObjectStoreError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        ObjectStoreError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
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
    enforce_tenant_limit(&state, &body.tenant).await?;

    let node_id = resolve_placement(&state, &body).await?;

    let id = InstanceId::new_random();
    let boot = resolve_boot_artifacts(&state, &body).await?;
    let mut labels = body.labels.clone();
    labels.remove(INSTANCE_DELETED_LABEL);
    labels.insert(
        "carton.provider_type".into(),
        body.provider.provider_type.clone(),
    );

    let pending = InstanceResponse {
        id: id.clone(),
        tenant: body.tenant.clone(),
        node_id: Some(node_id),
        status: InstanceStatus::Pending,
        live: false,
        endpoints: vec![],
        health: None,
        labels: labels.clone(),
        provider_job_id: None,
    };
    state
        .store
        .insert_instance(InstanceRecord(pending.clone()))
        .await
        .map_err(store_err_status)?;

    let mut resp = pending;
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
                resp.status = InstanceStatus::Ready;
                resp.endpoints = eps;
                resp.provider_job_id = Some(job.id.0);
            } else {
                resp.status = InstanceStatus::Failed;
            }
        } else {
            resp.status = InstanceStatus::Failed;
        }
    }

    let ready_event = if resp.status == InstanceStatus::Ready {
        Some(CartonEvent::InstanceReady {
            instance_id: id.clone(),
            endpoints: resp.endpoints.clone(),
            labels: resp.labels.clone(),
            at: Utc::now(),
        })
    } else {
        None
    };

    if state
        .store
        .replace_instance_guarded(
            InstanceWriteGuard::NotStopped,
            InstanceRecord(resp.clone()),
            ready_event,
        )
        .await
        .is_err()
    {
        if resp.provider_job_id.is_some() {
            teardown_provider_job(&state, &resp).await;
        }
        resp.status = InstanceStatus::Failed;
        let _ = state
            .store
            .replace_instance_guarded(InstanceWriteGuard::NotStopped, InstanceRecord(resp), None)
            .await;
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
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
    let rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(store_err_status)?;
    teardown_provider_job(&state, &rec.0).await;
    state
        .store
        .stop_instance_row(&id, None)
        .await
        .map_err(store_err_status)?;
    Ok(StatusCode::ACCEPTED)
}

async fn delete_instance(
    State(state): State<ControllerState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    require_auth(State(state.clone()), &headers).await?;
    let id = InstanceId::parse(&id).ok_or(StatusCode::BAD_REQUEST)?;
    let rec = state
        .store
        .get_instance(&id)
        .await
        .map_err(store_err_status)?;
    let labels = rec.0.labels.clone();
    teardown_provider_job(&state, &rec.0).await;
    state
        .store
        .delete_instance_row(
            &id,
            CartonEvent::InstanceDeleted {
                instance_id: id.clone(),
                labels,
                at: Utc::now(),
            },
        )
        .await
        .map_err(store_err_status)?;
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
    let Some(live) = body.live else {
        return Err(StatusCode::BAD_REQUEST);
    };
    let rec = if live {
        state
            .store
            .patch_instance_live(
                InstanceLivePatch {
                    instance_id: id.clone(),
                    live: true,
                },
                Some(CartonEvent::InstanceLive {
                    instance_id: id.clone(),
                    at: Utc::now(),
                }),
            )
            .await
            .map_err(store_err_status)?
    } else {
        state
            .store
            .patch_instance_live(
                InstanceLivePatch {
                    instance_id: id.clone(),
                    live: false,
                },
                None,
            )
            .await
            .map_err(store_err_status)?
    };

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

fn store_err_status(err: StoreError) -> StatusCode {
    match err {
        StoreError::NotFound => StatusCode::NOT_FOUND,
        StoreError::Conflict(_) => StatusCode::CONFLICT,
        StoreError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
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

async fn enforce_tenant_limit(state: &ControllerState, tenant: &str) -> Result<(), StatusCode> {
    if state.max_instances_per_tenant == 0 {
        return Ok(());
    }
    let count = state
        .store
        .count_instances_for_tenant(tenant)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if count >= state.max_instances_per_tenant {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
}

async fn resolve_placement(
    state: &ControllerState,
    body: &CreateInstanceRequest,
) -> Result<String, StatusCode> {
    let nodes = state
        .store
        .list_nodes()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let connected: std::collections::HashSet<String> =
        state.nodes.connected_host_ids().await.into_iter().collect();
    let schedulable_nodes: Vec<SchedulerNode> = nodes
        .into_iter()
        .map(|n| {
            let host_id = n.host_id.clone();
            SchedulerNode {
                connected: connected.contains(&host_id),
                host_id,
                kvm: n.kvm,
                vcpu_free: n.vcpu_free,
                mem_mb_free: n.mem_mb_free,
                schedulable: n.schedulable,
            }
        })
        .collect();

    match place_instance(body, &schedulable_nodes) {
        Ok(decision) => Ok(decision.node_id),
        Err(PlacementError::PreferredNodeUnavailable(_)) => Err(StatusCode::CONFLICT),
        Err(PlacementError::NoEligibleNode)
            if body.provider.provider_type == "process-local" && state.allow_process_local =>
        {
            Ok("process-local".into())
        }
        Err(PlacementError::NoEligibleNode) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

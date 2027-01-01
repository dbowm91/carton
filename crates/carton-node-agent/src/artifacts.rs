use std::path::PathBuf;

use carton_config::NodeConfig;
use carton_core::ArtifactId;
use carton_node_protocol::StartInstanceCommand;
use carton_provider::BootArtifactPaths;
use carton_wire::ArtifactResponse;
use futures_util::StreamExt;
use reqwest::Client;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

pub async fn resolve_boot_for_command(
    cfg: &NodeConfig,
    node_token: &str,
    cmd: &StartInstanceCommand,
) -> Result<Option<BootArtifactPaths>, String> {
    if cmd.provider_type != "local-firecracker" {
        return Ok(None);
    }
    if cmd.kernel_artifact_id.is_empty() {
        return Err("local-firecracker requires kernel_artifact_id".into());
    }
    let base = cfg.controller.url.trim_end_matches('/');
    let client = Client::new();
    let root_id = ArtifactId::parse(&cmd.artifact_id)
        .ok_or_else(|| format!("invalid artifact_id {}", cmd.artifact_id))?;
    let kernel_id = ArtifactId::parse(&cmd.kernel_artifact_id)
        .ok_or_else(|| format!("invalid kernel_artifact_id {}", cmd.kernel_artifact_id))?;
    let root = fetch_artifact(&client, base, node_token, &root_id).await?;
    let kernel = fetch_artifact(&client, base, node_token, &kernel_id).await?;
    let cache = PathBuf::from(&cfg.network.artifact_cache_dir);
    let root_path = ensure_cached_artifact(&client, base, node_token, &cache, &root).await?;
    let kernel_path = ensure_cached_artifact(&client, base, node_token, &cache, &kernel).await?;
    Ok(Some(BootArtifactPaths {
        kernel: kernel_path,
        rootfs: root_path,
    }))
}

async fn ensure_cached_artifact(
    client: &Client,
    base: &str,
    token: &str,
    cache: &std::path::Path,
    artifact: &ArtifactResponse,
) -> Result<PathBuf, String> {
    let cache_owned = cache.to_path_buf();
    let artifact_owned = artifact.clone();
    if let Ok(path) = tokio::task::spawn_blocking(move || {
        carton_artifact::ensure_cached(&cache_owned, &artifact_owned)
    })
    .await
    .map_err(|e| e.to_string())?
    {
        return Ok(path);
    }
    let url = format!("{base}/v1/artifacts/{}/blob", artifact.id);
    let resp = client
        .get(&url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!(
            "artifact blob GET {} status {}",
            artifact.id,
            resp.status()
        ));
    }
    stream_blob_to_cache(cache, artifact, resp).await
}

async fn stream_blob_to_cache(
    cache: &std::path::Path,
    artifact: &ArtifactResponse,
    resp: reqwest::Response,
) -> Result<PathBuf, String> {
    let expected =
        carton_artifact::parse_sha256_digest(&artifact.digest).map_err(|e| e.to_string())?;
    let digest_key = hex::encode(expected);
    let dest = cache.join(&digest_key);
    if dest.is_file() {
        let cache = cache.to_path_buf();
        let artifact = artifact.clone();
        return tokio::task::spawn_blocking(move || {
            carton_artifact::ensure_cached(&cache, &artifact).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| e.to_string())?;
    }
    std::fs::create_dir_all(cache).map_err(|e| e.to_string())?;
    let staging = cache.join(format!(
        "{digest_key}.{}.partial",
        uuid::Uuid::new_v4().as_simple()
    ));
    let mut file = tokio::fs::File::create(&staging)
        .await
        .map_err(|e| e.to_string())?;
    let mut hasher = Sha256::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        hasher.update(&chunk);
        file.write_all(&chunk).await.map_err(|e| e.to_string())?;
    }
    file.flush().await.map_err(|e| e.to_string())?;
    if hasher.finalize().as_slice() != expected {
        let _ = tokio::fs::remove_file(&staging).await;
        return Err(format!("digest mismatch for artifact {}", artifact.id));
    }
    tokio::fs::rename(&staging, &dest)
        .await
        .map_err(|e| e.to_string())?;
    Ok(dest)
}

async fn fetch_artifact(
    client: &Client,
    base: &str,
    token: &str,
    id: &ArtifactId,
) -> Result<ArtifactResponse, String> {
    let url = format!("{base}/v1/artifacts/{id}");
    let resp = client
        .get(&url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("artifact GET {} status {}", id, resp.status()));
    }
    resp.json().await.map_err(|e| e.to_string())
}

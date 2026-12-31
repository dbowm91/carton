use std::path::PathBuf;

use carton_config::NodeConfig;
use carton_core::ArtifactId;
use carton_node_protocol::StartInstanceCommand;
use carton_provider::BootArtifactPaths;
use carton_wire::ArtifactResponse;
use reqwest::Client;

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
    let root_artifact = root.clone();
    let root_path = tokio::task::spawn_blocking(move || {
        carton_artifact::ensure_cached(&cache, &root_artifact).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())??;
    let cache = PathBuf::from(&cfg.network.artifact_cache_dir);
    let kernel_path = tokio::task::spawn_blocking(move || {
        carton_artifact::ensure_cached(&cache, &kernel).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())??;
    Ok(Some(BootArtifactPaths {
        kernel: kernel_path,
        rootfs: root_path,
    }))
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

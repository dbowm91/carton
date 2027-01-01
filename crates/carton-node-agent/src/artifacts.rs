use std::path::{Path, PathBuf};
use std::time::Duration;

use carton_config::NodeConfig;
use carton_core::ArtifactId;
use carton_node_protocol::StartInstanceCommand;
use carton_provider::BootArtifactPaths;
use carton_wire::ArtifactResponse;
use futures_util::StreamExt;
use reqwest::Client;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

// Match the existing HTTPS artifact pull ceiling.
const MAX_CONTROLLER_BLOB_BYTES: u64 = 20 * 1024 * 1024 * 1024;
const BLOB_TIMEOUT: Duration = Duration::from_secs(600);

struct BlobStaging(PathBuf);

impl BlobStaging {
    fn create(cache: &Path, digest_key: &str) -> std::io::Result<(Self, std::fs::File)> {
        let path = cache.join(format!(
            "{digest_key}.{}.partial",
            uuid::Uuid::new_v4().as_simple()
        ));
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok((Self(path), file))
    }
}

impl Drop for BlobStaging {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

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
        .timeout(BLOB_TIMEOUT)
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
    stream_blob_to_cache(cache, artifact, resp, MAX_CONTROLLER_BLOB_BYTES).await
}

async fn stream_blob_to_cache(
    cache: &std::path::Path,
    artifact: &ArtifactResponse,
    resp: reqwest::Response,
    max_bytes: u64,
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
    if resp.content_length().is_some_and(|len| len > max_bytes) {
        return Err("artifact blob exceeds size cap".into());
    }
    std::fs::create_dir_all(cache).map_err(|e| e.to_string())?;
    let (staging, file) = BlobStaging::create(cache, &digest_key).map_err(|e| e.to_string())?;
    let mut file = tokio::fs::File::from_std(file);
    let mut hasher = Sha256::new();
    let mut stream = resp.bytes_stream();
    let mut total = 0u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        total = total
            .checked_add(chunk.len() as u64)
            .filter(|len| *len <= max_bytes)
            .ok_or("artifact blob exceeds size cap")?;
        hasher.update(&chunk);
        file.write_all(&chunk).await.map_err(|e| e.to_string())?;
    }
    if hasher.finalize().as_slice() != expected {
        return Err(format!("digest mismatch for artifact {}", artifact.id));
    }
    file.flush().await.map_err(|e| e.to_string())?;
    file.sync_all().await.map_err(|e| e.to_string())?;
    drop(file);
    // Atomically publish without replacing a concurrent writer's cache entry.
    match std::fs::hard_link(&staging.0, &dest) {
        Ok(()) => Ok(dest),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && dest.is_file() => {
            let cache = cache.to_path_buf();
            let artifact = artifact.clone();
            tokio::task::spawn_blocking(move || {
                carton_artifact::ensure_cached(&cache, &artifact).map_err(|e| e.to_string())
            })
            .await
            .map_err(|e| e.to_string())?
        }
        Err(err) => Err(err.to_string()),
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use carton_wire::ArtifactKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct Cache(PathBuf);

    impl Cache {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "carton-blob-test-{}",
                uuid::Uuid::new_v4().as_simple()
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn assert_empty(&self) {
            assert_eq!(std::fs::read_dir(&self.0).unwrap().count(), 0);
        }
    }

    impl Drop for Cache {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn artifact(bytes: &[u8]) -> ArtifactResponse {
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        ArtifactResponse {
            id: ArtifactId::from_sha256_digest(&digest).unwrap(),
            kind: ArtifactKind::RootfsSnapshot,
            digest,
            replication_status: "available".into(),
            source: serde_json::json!({"controller": true}),
        }
    }

    async fn response(
        wire: &'static [u8],
        hold: bool,
    ) -> (reqwest::Response, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            socket.write_all(wire).await.unwrap();
            if hold {
                std::future::pending::<()>().await;
            }
        });
        let resp = Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("http://{addr}"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .unwrap();
        (resp, server)
    }

    #[tokio::test]
    async fn resolve_boot_downloads_and_reuses_controller_blobs_with_node_auth() {
        let cache = Cache::new();
        let root = artifact(b"root");
        let mut kernel = artifact(b"kernel");
        kernel.kind = ArtifactKind::GuestKernel;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut cfg = NodeConfig::default();
        cfg.controller.url = format!("http://{addr}");
        cfg.network.artifact_cache_dir = cache.0.to_string_lossy().into_owned();
        let command = StartInstanceCommand {
            command_id: "cmd-test".into(),
            instance_id: "inst-test".into(),
            provider_type: "local-firecracker".into(),
            expose_port: 18080,
            artifact_id: root.id.to_string(),
            kernel_artifact_id: kernel.id.to_string(),
            resources: Default::default(),
        };
        let server = tokio::spawn(async move {
            // Cold boot fetches two metadata records and two blobs; warm boot only metadata.
            for (path, body) in [
                (
                    format!("/v1/artifacts/{}", root.id),
                    serde_json::to_vec(&root).unwrap(),
                ),
                (
                    format!("/v1/artifacts/{}", kernel.id),
                    serde_json::to_vec(&kernel).unwrap(),
                ),
                (format!("/v1/artifacts/{}/blob", root.id), b"root".to_vec()),
                (
                    format!("/v1/artifacts/{}/blob", kernel.id),
                    b"kernel".to_vec(),
                ),
                (
                    format!("/v1/artifacts/{}", root.id),
                    serde_json::to_vec(&root).unwrap(),
                ),
                (
                    format!("/v1/artifacts/{}", kernel.id),
                    serde_json::to_vec(&kernel).unwrap(),
                ),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = std::str::from_utf8(&request).unwrap();
                assert!(request.starts_with(&format!("GET {path} HTTP/1.1\r\n")));
                assert!(request
                    .lines()
                    .any(|line| line == "authorization: Bearer synthetic-node-token"));
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(&body).await.unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            for _ in 0..2 {
                let paths = resolve_boot_for_command(&cfg, "synthetic-node-token", &command)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(std::fs::read(paths.rootfs).unwrap(), b"root");
                assert_eq!(std::fs::read(paths.kernel).unwrap(), b"kernel");
                assert_eq!(std::fs::read_dir(&cache.0).unwrap().count(), 2);
            }
            server.await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn controller_blob_exact_cap_publishes_and_cache_hit_verifies() {
        let cache = Cache::new();
        let art = artifact(b"abcd");
        let (resp, task) = response(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n",
            false,
        )
        .await;
        let path = stream_blob_to_cache(&cache.0, &art, resp, 4).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"abcd");
        assert_eq!(std::fs::read_dir(&cache.0).unwrap().count(), 1);
        task.await.unwrap();
        // A cache hit does not accept corrupted bytes.
        std::fs::write(&path, b"bad").unwrap();
        let (resp, task) =
            response(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabcd", false).await;
        assert!(stream_blob_to_cache(&cache.0, &art, resp, 4)
            .await
            .unwrap_err()
            .contains("digest mismatch"));
        assert_eq!(std::fs::read(&path).unwrap(), b"bad");
        task.await.unwrap();
    }

    #[tokio::test]
    async fn controller_blob_declared_and_observed_size_caps_leave_no_partial() {
        let cache = Cache::new();
        let art = artifact(b"abcde");
        for wire in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nabcde"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"[..],
        ] {
            let (resp, task) = response(wire, false).await;
            assert!(stream_blob_to_cache(&cache.0, &art, resp, 4)
                .await
                .unwrap_err()
                .contains("exceeds size cap"));
            cache.assert_empty();
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn controller_blob_truncation_digest_and_publish_failures_clean_up() {
        let cache = Cache::new();
        let art = artifact(b"abcd");
        for wire in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab"[..],
            &b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nbad!"[..],
        ] {
            let (resp, task) = response(wire, false).await;
            assert!(stream_blob_to_cache(&cache.0, &art, resp, 4).await.is_err());
            cache.assert_empty();
            task.await.unwrap();
        }
        // Publication cannot overwrite an existing directory.
        let dest = cache.0.join(hex::encode(Sha256::digest(b"abcd")));
        std::fs::create_dir(&dest).unwrap();
        let (resp, task) =
            response(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabcd", false).await;
        assert!(stream_blob_to_cache(&cache.0, &art, resp, 4).await.is_err());
        assert!(dest.is_dir());
        assert_eq!(std::fs::read_dir(&cache.0).unwrap().count(), 1);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn controller_blob_publication_never_replaces_concurrent_entry() {
        use std::os::unix::fs::MetadataExt;

        for winner in [&b"abcd"[..], &b"bad!"[..]] {
            let cache = Cache::new();
            let art = artifact(b"abcd");
            let dest = cache.0.join(hex::encode(Sha256::digest(b"abcd")));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (finish, gate) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab")
                    .await
                    .unwrap();
                gate.await.unwrap();
                socket.write_all(b"cd").await.unwrap();
            });
            let resp = Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(format!("http://{addr}"))
                .timeout(Duration::from_secs(5))
                .send()
                .await
                .unwrap();
            let path = cache.0.clone();
            let download =
                tokio::spawn(async move { stream_blob_to_cache(&path, &art, resp, 4).await });
            tokio::time::timeout(Duration::from_secs(2), async {
                while std::fs::read_dir(&cache.0).unwrap().count() != 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            std::fs::write(&dest, winner).unwrap();
            let inode = std::fs::metadata(&dest).unwrap().ino();
            finish.send(()).unwrap();
            let result = download.await.unwrap();
            if winner == b"abcd" {
                assert_eq!(result.unwrap(), dest);
            } else {
                assert!(result.unwrap_err().contains("digest mismatch"));
            }
            server.await.unwrap();
            assert_eq!(std::fs::metadata(&dest).unwrap().ino(), inode);
            assert_eq!(std::fs::read(&dest).unwrap(), winner);
            assert_eq!(std::fs::read_dir(&cache.0).unwrap().count(), 1);
        }
    }

    #[tokio::test]
    async fn cancelled_controller_blob_download_unlinks_only_owned_partial() {
        let cache = Cache::new();
        let art = artifact(b"abcd");
        let other = cache.0.join("unrelated.partial");
        std::fs::write(&other, b"keep").unwrap();
        let (resp, server) =
            response(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab", true).await;
        let path = cache.0.clone();
        let download =
            tokio::spawn(async move { stream_blob_to_cache(&path, &art, resp, 4).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if std::fs::read_dir(&cache.0).unwrap().count() == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        download.abort();
        assert!(download.await.unwrap_err().is_cancelled());
        assert_eq!(std::fs::read_dir(&cache.0).unwrap().count(), 1);
        assert_eq!(std::fs::read(&other).unwrap(), b"keep");
        server.abort();
        let _ = server.await;
    }
}

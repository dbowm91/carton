use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use carton_wire::ArtifactResponse;

use crate::digest::{parse_sha256_digest, sha256_file};

#[derive(Debug, thiserror::Error)]
pub enum PullError {
    #[error("digest: {0}")]
    Digest(#[from] crate::digest::DigestError),
    #[error("{0}")]
    Validation(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("https pull failed: {0}")]
    Http(String),
}

const MAX_HTTPS_ARTIFACT_BYTES: u64 = 20 * 1024 * 1024 * 1024;

/// Return a verified local path for this artifact (cache by digest).
pub fn ensure_cached(cache_dir: &Path, artifact: &ArtifactResponse) -> Result<PathBuf, PullError> {
    std::fs::create_dir_all(cache_dir)?;
    let digest_key = digest_hex_key(&artifact.digest)?;
    let dest = cache_dir.join(&digest_key);
    if dest.is_file() {
        verify_file(&dest, &artifact.digest)?;
        return Ok(dest);
    }

    let staging = cache_dir.join(format!(
        "{digest_key}.{}.partial",
        uuid::Uuid::new_v4().as_simple()
    ));

    if let Some(path) = artifact.source.get("file").and_then(|v| v.as_str()) {
        let src = PathBuf::from(path);
        if !src.is_file() {
            return Err(PullError::Validation(format!(
                "source file missing: {}",
                src.display()
            )));
        }
        std::fs::copy(&src, &staging)?;
    } else if let Some(url) = artifact.source.get("https").and_then(|v| v.as_str()) {
        pull_https(url, &staging)?;
    } else if artifact.source.get("controller").and_then(|v| v.as_bool()) == Some(true) {
        return Err(PullError::Validation(
            "controller artifact requires blob download fetch".into(),
        ));
    } else {
        return Err(PullError::Validation(
            "artifact source missing file, https, or controller blob".into(),
        ));
    }

    verify_file(&staging, &artifact.digest)?;
    std::fs::rename(&staging, &dest)?;
    Ok(dest)
}

fn digest_hex_key(digest: &str) -> Result<String, PullError> {
    let bytes = parse_sha256_digest(digest)?;
    Ok(hex::encode(bytes))
}

fn verify_file(path: &Path, digest: &str) -> Result<(), PullError> {
    let expected = parse_sha256_digest(digest)?;
    let actual = sha256_file(path)?;
    if expected != actual {
        return Err(PullError::Validation(format!(
            "digest mismatch for {}",
            path.display()
        )));
    }
    Ok(())
}

/// Stream bytes into the cache staging file while hashing (no full buffering).
pub fn ensure_cached_from_blob_stream<R: Read>(
    cache_dir: &Path,
    artifact: &ArtifactResponse,
    mut reader: R,
) -> Result<PathBuf, PullError> {
    use sha2::{Digest, Sha256};

    std::fs::create_dir_all(cache_dir)?;
    let digest_key = digest_hex_key(&artifact.digest)?;
    let dest = cache_dir.join(&digest_key);
    if dest.is_file() {
        verify_file(&dest, &artifact.digest)?;
        return Ok(dest);
    }
    let staging = cache_dir.join(format!(
        "{digest_key}.{}.partial",
        uuid::Uuid::new_v4().as_simple()
    ));
    let mut file = std::fs::File::create(&staging)?;
    let expected = parse_sha256_digest(&artifact.digest)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        file.write_all(&buf[..n])?;
    }
    file.sync_all()?;
    if hasher.finalize().as_slice() != expected {
        let _ = std::fs::remove_file(&staging);
        return Err(PullError::Validation(
            "digest mismatch for streamed blob".into(),
        ));
    }
    std::fs::rename(&staging, &dest)?;
    Ok(dest)
}

pub fn ensure_cached_from_blob_bytes(
    cache_dir: &Path,
    artifact: &ArtifactResponse,
    bytes: &[u8],
) -> Result<PathBuf, PullError> {
    ensure_cached_from_blob_stream(cache_dir, artifact, bytes)
}

fn pull_https(url: &str, dest: &Path) -> Result<(), PullError> {
    if !url.starts_with("https://") {
        return Err(PullError::Validation(
            "https source must use an https:// URL".into(),
        ));
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(600))
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.url().scheme() != "https" {
                return attempt.stop();
            }
            attempt.follow()
        }))
        .build()
        .map_err(|e| PullError::Http(e.to_string()))?;
    let mut response = client
        .get(url)
        .send()
        .map_err(|e| PullError::Http(e.to_string()))?;
    if !response.status().is_success() {
        return Err(PullError::Http(format!(
            "GET {} returned {}",
            url,
            response.status()
        )));
    }
    let mut file = std::fs::File::create(dest)?;
    let mut total: u64 = 0;
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = response
            .read(&mut buf)
            .map_err(|e| PullError::Http(e.to_string()))?;
        if n == 0 {
            break;
        }
        total += n as u64;
        if total > MAX_HTTPS_ARTIFACT_BYTES {
            return Err(PullError::Http("artifact exceeds size cap".into()));
        }
        file.write_all(&buf[..n])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_core::ArtifactId;
    use carton_wire::ArtifactKind;
    use sha2::{Digest, Sha256};
    use tempfile::TempDir;

    #[test]
    fn cache_verifies_digest() {
        let dir = TempDir::new().unwrap();
        let mut hasher = Sha256::new();
        hasher.update(b"hello rootfs");
        let hex = hex::encode(hasher.finalize());
        let digest = format!("sha256:{hex}");
        let src = dir.path().join("src.ext4");
        std::fs::write(&src, b"hello rootfs").unwrap();

        let artifact = ArtifactResponse {
            id: ArtifactId::from_sha256_digest(&digest).unwrap(),
            kind: ArtifactKind::RootfsSnapshot,
            digest: digest.clone(),
            replication_status: "pending".into(),
            source: serde_json::json!({ "file": src.to_string_lossy() }),
        };
        let cached = ensure_cached(dir.path().join("cache").as_path(), &artifact).unwrap();
        assert_eq!(cached, dir.path().join("cache").join(&hex));
        let again = ensure_cached(dir.path().join("cache").as_path(), &artifact).unwrap();
        assert_eq!(again, cached);
    }

    #[test]
    fn digest_mismatch_rejected() {
        let dir = TempDir::new().unwrap();
        let digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let src = dir.path().join("src.ext4");
        std::fs::write(&src, b"wrong bytes").unwrap();
        let artifact = ArtifactResponse {
            id: ArtifactId::from_sha256_digest(digest).unwrap(),
            kind: ArtifactKind::RootfsSnapshot,
            digest: digest.into(),
            replication_status: "pending".into(),
            source: serde_json::json!({ "file": src.to_string_lossy() }),
        };
        let err = ensure_cached(dir.path().join("cache").as_path(), &artifact).unwrap_err();
        assert!(matches!(err, PullError::Validation(_)));
    }

    #[test]
    fn rejects_non_https_url() {
        let dir = TempDir::new().unwrap();
        let staging = dir.path().join("x.partial");
        let err = pull_https("http://example.com/x", &staging).unwrap_err();
        assert!(matches!(err, PullError::Validation(_)));
    }
}

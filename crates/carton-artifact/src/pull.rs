use std::path::{Path, PathBuf};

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

/// Return a verified local path for this artifact (cache by digest).
pub fn ensure_cached(cache_dir: &Path, artifact: &ArtifactResponse) -> Result<PathBuf, PullError> {
    std::fs::create_dir_all(cache_dir)?;
    let digest_key = artifact
        .digest
        .strip_prefix("sha256:")
        .ok_or_else(|| PullError::Validation("digest must be sha256:".into()))?;
    let dest = cache_dir.join(digest_key);
    if dest.is_file() {
        verify_file(&dest, &artifact.digest)?;
        return Ok(dest);
    }

    let staging = cache_dir.join(format!("{digest_key}.partial"));
    if staging.exists() {
        let _ = std::fs::remove_file(&staging);
    }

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
    } else {
        return Err(PullError::Validation(
            "artifact source missing file or https".into(),
        ));
    }

    verify_file(&staging, &artifact.digest)?;
    std::fs::rename(&staging, &dest)?;
    Ok(dest)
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

fn pull_https(url: &str, dest: &Path) -> Result<(), PullError> {
    // Blocking HTTP for v1; called from spawn_blocking in the provider.
    let response = reqwest::blocking::get(url).map_err(|e| PullError::Http(e.to_string()))?;
    if !response.status().is_success() {
        return Err(PullError::Http(format!(
            "GET {} returned {}",
            url,
            response.status()
        )));
    }
    let mut file = std::fs::File::create(dest)?;
    let bytes = response
        .bytes()
        .map_err(|e| PullError::Http(e.to_string()))?;
    use std::io::Write;
    file.write_all(&bytes)?;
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
}

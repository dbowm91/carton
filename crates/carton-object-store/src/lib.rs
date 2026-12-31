mod file;

use std::path::Path;

use async_trait::async_trait;
use thiserror::Error;

pub use file::FileObjectStorage;

#[derive(Debug, Error)]
pub enum ObjectStoreError {
    #[error("not found")]
    NotFound,
    #[error("digest mismatch: expected {expected}, got {actual}")]
    DigestMismatch { expected: String, actual: String },
    #[error("invalid digest: {0}")]
    InvalidDigest(String),
    #[error("ingest exceeds limit ({max_bytes} bytes)")]
    TooLarge { max_bytes: u64 },
    #[error("{0}")]
    Io(String),
}

/// Phase-2 filesystem backend; phase-3 will add S3-compatible (Garage) implementation.
#[async_trait]
pub trait ObjectStorage: Send + Sync {
    /// True when the blob for this sha256 digest is present locally.
    async fn exists(&self, digest: &str) -> Result<bool, ObjectStoreError>;

    /// Copy `src` into the store after verifying it matches `expected_digest` (`sha256:<hex>`).
    async fn put_file_verified(
        &self,
        expected_digest: &str,
        src: &Path,
    ) -> Result<(), ObjectStoreError>;

    /// Stream stored bytes (preferred for HTTP download).
    async fn open_reader(&self, digest: &str) -> Result<tokio::fs::File, ObjectStoreError>;

    /// Absolute path to the stored blob (filesystem backend only; phase-3 backends use streams).
    async fn blob_path(&self, digest: &str) -> Result<std::path::PathBuf, ObjectStoreError>;
}

pub fn object_key_from_digest(digest: &str) -> Result<String, ObjectStoreError> {
    let hex = digest
        .strip_prefix("sha256:")
        .ok_or_else(|| ObjectStoreError::InvalidDigest(digest.to_string()))?;
    if hex.len() != 64 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ObjectStoreError::InvalidDigest(digest.to_string()));
    }
    let hex = hex.to_ascii_lowercase();
    Ok(format!("{}.{}", &hex[..2], &hex[2..]))
}

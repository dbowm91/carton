use std::path::{Path, PathBuf};

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

use crate::{object_key_from_digest, ObjectStorage, ObjectStoreError};

#[derive(Debug, Clone)]
pub struct FileObjectStorage {
    root: PathBuf,
    max_ingest_bytes: u64,
}

impl FileObjectStorage {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, ObjectStoreError> {
        Self::with_limits(root, default_max_ingest_bytes())
    }

    pub fn with_limits(
        root: impl Into<PathBuf>,
        max_ingest_bytes: u64,
    ) -> Result<Self, ObjectStoreError> {
        let root = root.into();
        std::fs::create_dir_all(&root).map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        Ok(Self {
            root,
            max_ingest_bytes,
        })
    }

    pub fn max_ingest_bytes(&self) -> u64 {
        self.max_ingest_bytes
    }

    fn path_for_digest(&self, digest: &str) -> Result<PathBuf, ObjectStoreError> {
        let key = object_key_from_digest(digest)?;
        Ok(self.root.join(key))
    }
}

fn default_max_ingest_bytes() -> u64 {
    5 * 1024 * 1024 * 1024
}

async fn copy_verify_ingest(
    src: &Path,
    dest: &Path,
    expected_digest: &str,
    max_bytes: u64,
) -> Result<(), ObjectStoreError> {
    let mut reader = tokio::fs::File::open(src)
        .await
        .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
    }
    let tmp = dest.with_file_name(format!(
        "{}.{}.part",
        dest.file_name().and_then(|n| n.to_str()).unwrap_or("blob"),
        Uuid::new_v4().simple()
    ));
    let mut writer = tokio::fs::File::create(&tmp)
        .await
        .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        if n == 0 {
            break;
        }
        total += n as u64;
        if total > max_bytes {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(ObjectStoreError::TooLarge { max_bytes });
        }
        hasher.update(&buf[..n]);
        writer
            .write_all(&buf[..n])
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
    }
    writer
        .sync_all()
        .await
        .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
    drop(writer);
    let actual = format!("sha256:{}", hex::encode(hasher.finalize()));
    if actual != expected_digest {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(ObjectStoreError::DigestMismatch {
            expected: expected_digest.to_string(),
            actual,
        });
    }
    tokio::fs::rename(&tmp, dest)
        .await
        .map_err(|e| ObjectStoreError::Io(e.to_string()))
}

#[async_trait]
impl ObjectStorage for FileObjectStorage {
    async fn exists(&self, digest: &str) -> Result<bool, ObjectStoreError> {
        let path = self.path_for_digest(digest)?;
        Ok(path.is_file())
    }

    async fn put_file_verified(
        &self,
        expected_digest: &str,
        src: &Path,
    ) -> Result<(), ObjectStoreError> {
        let dest = self.path_for_digest(expected_digest)?;
        if dest.is_file() {
            return Ok(());
        }
        copy_verify_ingest(src, &dest, expected_digest, self.max_ingest_bytes).await
    }

    async fn open_reader(&self, digest: &str) -> Result<tokio::fs::File, ObjectStoreError> {
        let path = self.path_for_digest(digest)?;
        if !path.is_file() {
            return Err(ObjectStoreError::NotFound);
        }
        tokio::fs::File::open(path)
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))
    }

    async fn blob_path(&self, digest: &str) -> Result<PathBuf, ObjectStoreError> {
        let path = self.path_for_digest(digest)?;
        if path.is_file() {
            Ok(path)
        } else {
            Err(ObjectStoreError::NotFound)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn put_and_open_reader_roundtrip() {
        let dir = TempDir::new().unwrap();
        let store = FileObjectStorage::open(dir.path()).unwrap();
        let src = dir.path().join("input.bin");
        tokio::fs::write(&src, b"hello-carton").await.unwrap();
        let digest = {
            let mut h = Sha256::new();
            h.update(b"hello-carton");
            format!("sha256:{}", hex::encode(h.finalize()))
        };
        store.put_file_verified(&digest, &src).await.unwrap();
        assert!(store.exists(&digest).await.unwrap());
        let mut f = store.open_reader(&digest).await.unwrap();
        let mut out = Vec::new();
        f.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"hello-carton");
    }

    #[tokio::test]
    async fn rejects_digest_mismatch() {
        let dir = TempDir::new().unwrap();
        let store = FileObjectStorage::open(dir.path()).unwrap();
        let src = dir.path().join("input.bin");
        tokio::fs::write(&src, b"x").await.unwrap();
        let err = store
            .put_file_verified(
                "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                &src,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ObjectStoreError::DigestMismatch { .. }));
    }

    #[tokio::test]
    async fn rejects_oversized_ingest() {
        let dir = TempDir::new().unwrap();
        let store = FileObjectStorage::with_limits(dir.path(), 8).unwrap();
        let src = dir.path().join("big.bin");
        tokio::fs::write(&src, vec![0u8; 16]).await.unwrap();
        let digest = {
            let mut h = Sha256::new();
            h.update(&vec![0u8; 16]);
            format!("sha256:{}", hex::encode(h.finalize()))
        };
        let err = store.put_file_verified(&digest, &src).await.unwrap_err();
        assert!(matches!(err, ObjectStoreError::TooLarge { .. }));
    }

    #[tokio::test]
    async fn concurrent_ingests_use_unique_temps() {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(FileObjectStorage::open(dir.path()).unwrap());
        let src_a = dir.path().join("a.bin");
        let src_b = dir.path().join("b.bin");
        tokio::fs::write(&src_a, b"aaa").await.unwrap();
        tokio::fs::write(&src_b, b"bbb").await.unwrap();
        let digest_a = {
            let mut h = Sha256::new();
            h.update(b"aaa");
            format!("sha256:{}", hex::encode(h.finalize()))
        };
        let digest_b = {
            let mut h = Sha256::new();
            h.update(b"bbb");
            format!("sha256:{}", hex::encode(h.finalize()))
        };
        let (a, b) = tokio::join!(
            store.put_file_verified(&digest_a, &src_a),
            store.put_file_verified(&digest_b, &src_b),
        );
        a.unwrap();
        b.unwrap();
    }
}

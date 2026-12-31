use std::path::{Path, PathBuf};

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use crate::{object_key_from_digest, ObjectStorage, ObjectStoreError};

#[derive(Debug, Clone)]
pub struct FileObjectStorage {
    root: PathBuf,
}

impl FileObjectStorage {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, ObjectStoreError> {
        let root = root.into();
        std::fs::create_dir_all(&root).map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        Ok(Self { root })
    }

    fn path_for_digest(&self, digest: &str) -> Result<PathBuf, ObjectStoreError> {
        let key = object_key_from_digest(digest)?;
        Ok(self.root.join(key))
    }
}

async fn sha256_file(path: &Path) -> Result<String, ObjectStoreError> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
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
        let actual = sha256_file(src).await?;
        if actual != expected_digest {
            return Err(ObjectStoreError::DigestMismatch {
                expected: expected_digest.to_string(),
                actual,
            });
        }
        let dest = self.path_for_digest(expected_digest)?;
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        }
        let tmp = dest.with_extension("part");
        tokio::fs::copy(src, &tmp)
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        tokio::fs::rename(&tmp, &dest)
            .await
            .map_err(|e| ObjectStoreError::Io(e.to_string()))?;
        Ok(())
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
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn put_and_exists_roundtrip() {
        let dir = TempDir::new().unwrap();
        let store = FileObjectStorage::open(dir.path()).unwrap();
        let src = dir.path().join("input.bin");
        tokio::fs::write(&src, b"hello-carton").await.unwrap();
        let digest = sha256_file(&src).await.unwrap();
        store.put_file_verified(&digest, &src).await.unwrap();
        assert!(store.exists(&digest).await.unwrap());
        let path = store.blob_path(&digest).await.unwrap();
        let bytes = tokio::fs::read(path).await.unwrap();
        assert_eq!(bytes, b"hello-carton");
    }
}

use carton_core::ArtifactId;
use carton_wire::{ArtifactKind, ArtifactResponse, RegisterArtifactRequest};

use crate::digest::parse_sha256_digest;

#[derive(Debug, thiserror::Error)]
pub enum ArtifactError {
    #[error("invalid digest: {0}")]
    Digest(#[from] crate::digest::DigestError),
    #[error("{0}")]
    Validation(String),
}

pub fn register(req: RegisterArtifactRequest) -> Result<ArtifactResponse, ArtifactError> {
    parse_sha256_digest(&req.digest)?;
    let id = ArtifactId::from_sha256_digest(&req.digest)
        .ok_or_else(|| ArtifactError::Validation("could not derive artifact id".into()))?;

    validate_source(&req.kind, &req.source)?;

    Ok(ArtifactResponse {
        id,
        kind: req.kind,
        digest: req.digest,
        replication_status: "pending".into(),
        source: req.source,
    })
}

fn validate_source(kind: &ArtifactKind, source: &serde_json::Value) -> Result<(), ArtifactError> {
    match kind {
        ArtifactKind::RootfsSnapshot | ArtifactKind::GuestKernel => {}
        ArtifactKind::OciImage => {
            return Err(ArtifactError::Validation(
                "oci-image registration not implemented in M1".into(),
            ));
        }
        ArtifactKind::WasmModule => {
            return Err(ArtifactError::Validation(
                "wasm-module registration not implemented in M1".into(),
            ));
        }
    }
    if source.get("file").and_then(|v| v.as_str()).is_some() {
        return Ok(());
    }
    if source.get("https").and_then(|v| v.as_str()).is_some() {
        return Ok(());
    }
    Err(ArtifactError::Validation(
        "source must include `file` or `https` pull hint".into(),
    ))
}

pub fn validate_boot_artifacts(
    rootfs: &ArtifactResponse,
    kernel: &ArtifactResponse,
) -> Result<(), ArtifactError> {
    if rootfs.kind != ArtifactKind::RootfsSnapshot {
        return Err(ArtifactError::Validation(
            "artifact_id must reference a RootfsSnapshot".into(),
        ));
    }
    if kernel.kind != ArtifactKind::GuestKernel {
        return Err(ArtifactError::Validation(
            "kernel_artifact_id must reference a GuestKernel".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use carton_wire::ArtifactKind;

    #[test]
    fn register_derives_id_from_digest() {
        let digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let req = RegisterArtifactRequest {
            kind: ArtifactKind::GuestKernel,
            digest: digest.into(),
            source: serde_json::json!({ "file": "/tmp/vmlinux" }),
        };
        let resp = register(req).expect("register");
        assert_eq!(
            resp.id.as_str(),
            "art_sha256_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
    }
}

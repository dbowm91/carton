mod digest;
mod pull;
mod register;

pub use digest::{parse_sha256_digest, DigestError};
pub use pull::{ensure_cached, ensure_cached_from_blob_bytes, PullError};
pub use register::{register, validate_boot_artifacts, ArtifactError};

use carton_wire::{ArtifactKind, ArtifactResponse, RegisterArtifactRequest};

pub fn kind_name(kind: &ArtifactKind) -> &'static str {
    match kind {
        ArtifactKind::RootfsSnapshot => "rootfs-snapshot",
        ArtifactKind::GuestKernel => "guest-kernel",
        ArtifactKind::OciImage => "oci-image",
        ArtifactKind::WasmModule => "wasm-module",
    }
}

pub fn is_boot_kind(kind: &ArtifactKind) -> bool {
    matches!(
        kind,
        ArtifactKind::RootfsSnapshot | ArtifactKind::GuestKernel
    )
}

/// Random-id registration for legacy tests (non content-addressed).
pub fn register_stub(req: RegisterArtifactRequest) -> ArtifactResponse {
    let kind = req.kind.clone();
    register(req).unwrap_or_else(|_| ArtifactResponse {
        id: carton_core::ArtifactId::new_random(),
        kind,
        digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        replication_status: "stub".into(),
        source: serde_json::Value::Null,
    })
}

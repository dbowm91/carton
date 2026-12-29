use carton_core::ArtifactId;
use carton_wire::{ArtifactKind, ArtifactResponse, RegisterArtifactRequest};

pub fn register_stub(req: RegisterArtifactRequest) -> ArtifactResponse {
    ArtifactResponse {
        id: ArtifactId::new_random(),
        kind: req.kind,
        digest: req.digest,
        replication_status: "pending".into(),
    }
}

pub fn kind_name(kind: &ArtifactKind) -> &'static str {
    match kind {
        ArtifactKind::RootfsSnapshot => "rootfs-snapshot",
        ArtifactKind::OciImage => "oci-image",
        ArtifactKind::WasmModule => "wasm-module",
    }
}

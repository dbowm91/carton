use carton_core::ArtifactId;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    RootfsSnapshot,
    /// Pinned guest kernel (vmlinux) for Firecracker boot.
    GuestKernel,
    OciImage,
    WasmModule,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RegisterArtifactRequest {
    pub kind: ArtifactKind,
    pub digest: String,
    #[serde(default)]
    pub source: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ArtifactResponse {
    #[schema(value_type = String)]
    pub id: ArtifactId,
    pub kind: ArtifactKind,
    pub digest: String,
    pub replication_status: String,
    /// Pull hint: `{ "file": "/path" }` or `{ "https": "https://..." }` (v1).
    #[serde(default)]
    pub source: serde_json::Value,
}

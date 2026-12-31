use serde::{Deserialize, Serialize};
use uuid::Uuid;

macro_rules! id_newtype {
    ($name:ident, $prefix:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new_random() -> Self {
                Self(format!("{}{}", $prefix, Uuid::new_v4().simple()))
            }

            /// Content-addressed id from a `sha256:<hex>` digest string.
            pub fn from_sha256_digest(digest: &str) -> Option<Self> {
                let hex = digest.strip_prefix("sha256:")?;
                if hex.len() != 64 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
                    return None;
                }
                Some(Self(format!(
                    concat!($prefix, "sha256_{}"),
                    hex.to_ascii_lowercase()
                )))
            }

            pub fn parse(raw: &str) -> Option<Self> {
                raw.strip_prefix($prefix)
                    .filter(|s| !s.is_empty())
                    .map(|_| Self(raw.to_string()))
            }

            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

id_newtype!(ArtifactId, "art_");
id_newtype!(InstanceId, "inst_");
id_newtype!(RunId, "run_");
id_newtype!(SessionId, "sess_");
id_newtype!(TenantId, "tenant_");

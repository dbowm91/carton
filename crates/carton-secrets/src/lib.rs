use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error("secret not found")]
    NotFound,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecretBlob {
    pub name: String,
    pub ciphertext: Vec<u8>,
}

/// P0: placeholder secret resolver (no cryptography yet).
pub fn resolve_for_guest(
    _tenant: &str,
    names: &[String],
) -> Result<Vec<(String, String)>, SecretError> {
    Ok(names
        .iter()
        .map(|n| (n.clone(), format!("unset:{n}")))
        .collect())
}

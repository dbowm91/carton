use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

pub fn generate_node_token() -> String {
    format!("cnt_{}", Uuid::new_v4())
}

pub fn token_fingerprint(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    format!("sha256:{}", hex::encode(digest))
}

pub fn verify_node_token(provided: &str, stored_hash: &str) -> bool {
    let candidate = token_fingerprint(provided);
    candidate.as_bytes().ct_eq(stored_hash.as_bytes()).into()
}

/// Returns whether `token` matches any enrolled node fingerprint (constant-time aggregate).
pub fn token_matches_enrolled(token: &str, stored_hashes: &[Option<String>]) -> bool {
    let candidate = token_fingerprint(token);
    let mut ok = false;
    for h in stored_hashes.iter().flatten() {
        let matches: bool = candidate.as_bytes().ct_eq(h.as_bytes()).into();
        ok |= matches;
    }
    ok
}

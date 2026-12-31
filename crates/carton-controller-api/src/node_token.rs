use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

pub fn token_fingerprint(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    format!("sha256:{}", hex::encode(digest))
}

pub fn verify_node_token(provided: &str, stored_hash: &str) -> bool {
    let candidate = token_fingerprint(provided);
    candidate.as_bytes().ct_eq(stored_hash.as_bytes()).into()
}

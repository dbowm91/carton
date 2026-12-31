use sha2::{Digest, Sha256};
use std::path::Path;

#[derive(Debug, thiserror::Error)]
pub enum DigestError {
    #[error("digest must be sha256:<64 hex chars>")]
    InvalidFormat,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

pub fn parse_sha256_digest(digest: &str) -> Result<[u8; 32], DigestError> {
    let hex = digest
        .strip_prefix("sha256:")
        .ok_or(DigestError::InvalidFormat)?;
    if hex.len() != 64 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(DigestError::InvalidFormat);
    }
    let mut out = [0u8; 32];
    for (i, chunk) in hex.as_bytes().chunks(2).enumerate() {
        let s = std::str::from_utf8(chunk).map_err(|_| DigestError::InvalidFormat)?;
        out[i] = u8::from_str_radix(s, 16).map_err(|_| DigestError::InvalidFormat)?;
    }
    Ok(out)
}

pub fn sha256_file(path: &Path) -> Result<[u8; 32], DigestError> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

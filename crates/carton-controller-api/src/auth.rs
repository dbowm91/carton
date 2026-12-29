use subtle::ConstantTimeEq;

pub fn verify_api_key(provided: Option<&str>, expected: &str) -> bool {
    match provided {
        None => false,
        Some(key) => key.as_bytes().ct_eq(expected.as_bytes()).into(),
    }
}

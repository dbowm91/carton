use subtle::ConstantTimeEq;

pub fn verify_api_key(provided: Option<&str>, expected: &str) -> bool {
    constant_time_key_match(provided, expected)
}

pub fn verify_binder_api_key(provided: Option<&str>, expected: &str) -> bool {
    if expected.is_empty() {
        return false;
    }
    constant_time_key_match(provided, expected)
}

fn constant_time_key_match(provided: Option<&str>, expected: &str) -> bool {
    match provided {
        None => false,
        Some(key) => key.as_bytes().ct_eq(expected.as_bytes()).into(),
    }
}

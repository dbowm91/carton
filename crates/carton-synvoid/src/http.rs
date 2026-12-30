use std::time::Duration;

use reqwest::Client;

/// Default connect timeout for SynVoid and Carton HTTP clients.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Default per-request timeout.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// SSE idle timeout (~3× the controller's 15s heartbeat).
pub const SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(45);

pub fn default_http_client() -> Client {
    http_client_with_request_timeout(REQUEST_TIMEOUT)
}

pub fn http_client_with_request_timeout(request: Duration) -> Client {
    let connect = CONNECT_TIMEOUT.min(request);
    Client::builder()
        .connect_timeout(connect)
        .timeout(request)
        .build()
        .expect("reqwest client")
}

/// Site ids appear in URL paths; restrict to a safe charset.
pub fn validate_site_id(site_id: &str) -> bool {
    !site_id.is_empty()
        && site_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn site_id_charset() {
        assert!(validate_site_id("mock-site"));
        assert!(validate_site_id("a.b_c1"));
        assert!(!validate_site_id("../evil"));
        assert!(!validate_site_id(""));
    }
}

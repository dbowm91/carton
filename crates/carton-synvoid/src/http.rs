use std::time::Duration;

use reqwest::Client;

/// Default connect timeout for SynVoid and Carton HTTP clients.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Default per-request timeout.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// SSE idle timeout (~3× the controller's 15s heartbeat).
pub const SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(45);

/// Optional PEM trust anchor for private SynVoid admin TLS (lab/edge CAs).
/// When set, the certificate is appended to the rustls root store (WebPKI defaults remain).
pub const SYNVOID_CA_CERT_ENV: &str = "CARTON_SYNVOID_CA_CERT";

pub fn default_http_client() -> Client {
    http_client_with_request_timeout(REQUEST_TIMEOUT)
}

pub fn http_client_with_request_timeout(request: Duration) -> Client {
    let connect = CONNECT_TIMEOUT.min(request);
    let mut builder = Client::builder()
        .connect_timeout(connect)
        .timeout(request)
        .http1_only();
    if let Ok(path) = std::env::var(SYNVOID_CA_CERT_ENV) {
        if let Ok(pem) = std::fs::read(&path) {
            if let Ok(cert) = reqwest::Certificate::from_pem(&pem) {
                builder = builder.add_root_certificate(cert);
            }
        }
    }
    builder.build().expect("reqwest client")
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

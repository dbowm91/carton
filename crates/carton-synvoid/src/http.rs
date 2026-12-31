use std::path::PathBuf;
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

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HttpClientError {
    #[error("{env}={path}: {detail}")]
    CaCert {
        env: &'static str,
        path: String,
        detail: String,
    },
    #[error("reqwest client build failed: {0}")]
    Build(String),
}

/// Fail closed when `CARTON_SYNVOID_CA_CERT` is set but the file is missing or not valid PEM.
pub fn validate_synvoid_ca_cert_env() -> Result<(), HttpClientError> {
    match std::env::var(SYNVOID_CA_CERT_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(()),
        Err(err) => Err(HttpClientError::CaCert {
            env: SYNVOID_CA_CERT_ENV,
            path: String::new(),
            detail: format!("invalid {SYNVOID_CA_CERT_ENV} environment variable: {err}"),
        }),
        Ok(path) => validate_ca_pem_file(SYNVOID_CA_CERT_ENV, &path),
    }
}

/// HTTP client for SynVoid admin agent API (TLS + optional private CA).
pub fn synvoid_admin_http_client() -> Result<Client, HttpClientError> {
    http_client_with_request_timeout(REQUEST_TIMEOUT)
}

/// HTTP client for Carton controller SSE (`GET /v1/events` long-lived stream).
pub fn carton_sse_http_client() -> Result<Client, HttpClientError> {
    build_http_client(REQUEST_TIMEOUT, true, false)
}

/// HTTP client for ordinary Carton controller REST (non-SSE).
pub fn carton_api_http_client() -> Result<Client, HttpClientError> {
    build_http_client(REQUEST_TIMEOUT, false, false)
}

/// Same TLS/HTTP behavior as [`synvoid_admin_http_client`] with a custom per-request timeout.
pub fn http_client_with_request_timeout(request: Duration) -> Result<Client, HttpClientError> {
    build_http_client(request, true, true)
}

fn build_http_client(
    request: Duration,
    http1_only: bool,
    apply_synvoid_ca: bool,
) -> Result<Client, HttpClientError> {
    let connect = CONNECT_TIMEOUT.min(request);
    let mut builder = Client::builder().connect_timeout(connect).timeout(request);
    if http1_only {
        // SynVoid admin and Carton SSE use HTTP/1.1-only clients: admin listeners may not
        // negotiate HTTP/2 reliably on loopback lab TLS, and reqwest SSE streaming expects
        // HTTP/1.1 chunked semantics rather than multiplexed h2 streams.
        builder = builder.http1_only();
    }
    if apply_synvoid_ca {
        builder = apply_synvoid_ca_cert(builder)?;
    }
    builder
        .build()
        .map_err(|e| HttpClientError::Build(e.to_string()))
}

fn apply_synvoid_ca_cert(
    builder: reqwest::ClientBuilder,
) -> Result<reqwest::ClientBuilder, HttpClientError> {
    match std::env::var(SYNVOID_CA_CERT_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(builder),
        Err(err) => Err(HttpClientError::CaCert {
            env: SYNVOID_CA_CERT_ENV,
            path: String::new(),
            detail: format!("invalid {SYNVOID_CA_CERT_ENV} environment variable: {err}"),
        }),
        Ok(path) => {
            let cert = load_ca_pem(SYNVOID_CA_CERT_ENV, &path)?;
            Ok(builder.add_root_certificate(cert))
        }
    }
}

fn validate_ca_pem_file(env: &'static str, path: &str) -> Result<(), HttpClientError> {
    load_ca_pem(env, path).map(|_| ())
}

fn load_ca_pem(env: &'static str, path: &str) -> Result<reqwest::Certificate, HttpClientError> {
    let path_buf = PathBuf::from(path);
    let pem = std::fs::read(&path_buf).map_err(|e| HttpClientError::CaCert {
        env,
        path: path.to_string(),
        detail: format!("cannot read CA file: {e}"),
    })?;
    let text = std::str::from_utf8(&pem).map_err(|_| HttpClientError::CaCert {
        env,
        path: path.to_string(),
        detail: "CA file must be UTF-8 PEM text".to_string(),
    })?;
    if !text.contains("-----BEGIN CERTIFICATE-----") {
        return Err(HttpClientError::CaCert {
            env,
            path: path.to_string(),
            detail: "CA file must contain a PEM CERTIFICATE block".to_string(),
        });
    }
    reqwest::Certificate::from_pem(&pem).map_err(|e| HttpClientError::CaCert {
        env,
        path: path.to_string(),
        detail: format!("invalid PEM trust anchor: {e}"),
    })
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
    use std::path::Path;
    use std::sync::{Mutex, MutexGuard};

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct EnvGuard {
        _lock: MutexGuard<'static, ()>,
        prior: Option<String>,
    }

    impl EnvGuard {
        fn set(path: Option<&str>) -> Self {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let prior = std::env::var(SYNVOID_CA_CERT_ENV).ok();
            match path {
                Some(p) => std::env::set_var(SYNVOID_CA_CERT_ENV, p),
                None => std::env::remove_var(SYNVOID_CA_CERT_ENV),
            }
            Self { _lock, prior }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.prior {
                Some(p) => std::env::set_var(SYNVOID_CA_CERT_ENV, p),
                None => std::env::remove_var(SYNVOID_CA_CERT_ENV),
            }
        }
    }

    #[test]
    fn site_id_charset() {
        assert!(validate_site_id("mock-site"));
        assert!(validate_site_id("a.b_c1"));
        assert!(!validate_site_id("../evil"));
        assert!(!validate_site_id(""));
    }

    #[test]
    fn valid_ca_path_builds_synvoid_client() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/test-ca.pem");
        let _env = EnvGuard::set(Some(fixture.to_str().unwrap()));
        validate_synvoid_ca_cert_env().expect("valid fixture");
        synvoid_admin_http_client().expect("build client");
    }

    #[test]
    fn missing_ca_file_errors() {
        let missing = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/no-such-ca.pem");
        let _env = EnvGuard::set(Some(missing.to_str().unwrap()));
        let err = validate_synvoid_ca_cert_env().unwrap_err();
        assert!(matches!(
            &err,
            HttpClientError::CaCert {
                env: SYNVOID_CA_CERT_ENV,
                path,
                detail,
            } if path == &missing.display().to_string()
                && detail.starts_with("cannot read CA file:")
        ));
        assert!(synvoid_admin_http_client().is_err());
    }

    #[test]
    fn invalid_pem_errors() {
        let dir = std::env::temp_dir().join("carton-synvoid-invalid-pem");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("bad.pem");
        std::fs::write(&path, b"plain text, not PEM").unwrap();
        let _env = EnvGuard::set(Some(path.to_str().unwrap()));
        assert_eq!(
            std::env::var(SYNVOID_CA_CERT_ENV).unwrap(),
            path.to_string_lossy()
        );
        let err = validate_synvoid_ca_cert_env().expect_err("invalid PEM must fail validation");
        assert!(matches!(
            &err,
            HttpClientError::CaCert { detail, .. }
                if detail.contains("PEM CERTIFICATE")
                    || detail.starts_with("invalid PEM trust anchor:")
        ));
        assert!(synvoid_admin_http_client().is_err());
    }
}

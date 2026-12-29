use thiserror::Error;

/// Process exit codes mirror HTTP-facing errors at the CLI root.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("policy denied: {0}")]
    PolicyDenied(String),
    #[error("provider unavailable: {0}")]
    ProviderUnavailable(String),
    #[error("configuration: {0}")]
    Config(String),
    #[error("internal: {0}")]
    Internal(String),
}

pub type AppResult<T> = Result<T, AppError>;

impl AppError {
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::InvalidInput(_) => 2,
            Self::NotFound(_) => 3,
            Self::PolicyDenied(_) => 4,
            Self::ProviderUnavailable(_) => 5,
            Self::Config(_) => 6,
            Self::Internal(_) => 1,
        }
    }
}

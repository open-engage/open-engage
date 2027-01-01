use rand::RngCore;

pub type Result<T> = std::result::Result<T, SecurityError>;

#[derive(Debug, thiserror::Error)]
pub enum SecurityError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("user erased")]
    Erased,
    #[error("pii key destroyed")]
    Destroyed,
    #[error("pii decrypt failed")]
    DecryptFailed,
    #[error("key ledger unavailable")]
    KdlUnavailable,
    #[error("crypto: {0}")]
    Crypto(String),
    #[error("storage: {0}")]
    Storage(String),
}

impl From<sqlx::Error> for SecurityError {
    fn from(e: sqlx::Error) -> Self {
        SecurityError::Storage(e.to_string())
    }
}

impl From<open_engage_storage::StorageError> for SecurityError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        match e {
            open_engage_storage::StorageError::Conflict(m) => SecurityError::Conflict(m),
            other => SecurityError::Storage(other.to_string()),
        }
    }
}

impl From<open_engage_storage::erasure::ErasureError> for SecurityError {
    fn from(e: open_engage_storage::erasure::ErasureError) -> Self {
        match e {
            open_engage_storage::erasure::ErasureError::Validation { .. }
            | open_engage_storage::erasure::ErasureError::NotFound { .. } => {
                SecurityError::InvalidInput(e.to_string())
            }
            open_engage_storage::erasure::ErasureError::Conflict { .. }
            | open_engage_storage::erasure::ErasureError::StaleLease { .. } => {
                SecurityError::Conflict(e.to_string())
            }
            other => SecurityError::Storage(other.to_string()),
        }
    }
}

impl From<open_engage_storage::durable::RuntimeError> for SecurityError {
    fn from(e: open_engage_storage::durable::RuntimeError) -> Self {
        SecurityError::Storage(e.to_string())
    }
}

const WRAP_KEY_FALLBACK: &str = "env:v1";

/// Active wrap key id (spec-local: env `OPENENGAGE_MASTER_KEY_ID`).
pub fn wrap_key_id() -> String {
    std::env::var("OPENENGAGE_MASTER_KEY_ID")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| WRAP_KEY_FALLBACK.to_string())
}

pub(super) fn rand_bytes(n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut buf);
    buf
}

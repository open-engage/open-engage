//! Engine use-cases. Each module is owned by one card worker:
//! ingestion (CARD-003), identity (CARD-004), segments (CARD-005),
//! journeys (CARD-006), delivery (CARD-007/008), security (CARD-010),
//! import_engine (CARD-009).

pub mod accounts;
pub mod crypto;
pub mod delivery;
pub mod identity;
pub mod import_engine;
pub mod ingestion;
pub mod journeys;
pub mod maintenance;
pub mod security;
pub mod segments;

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("storage: {0}")]
    Storage(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
}

pub type Result<T> = std::result::Result<T, EngineError>;

impl From<sqlx::Error> for EngineError {
    fn from(e: sqlx::Error) -> Self {
        EngineError::Storage(e.to_string())
    }
}

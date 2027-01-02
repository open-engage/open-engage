//! Engine use-cases. Each module is owned by one card worker:
//! ingestion (CARD-003), identity (CARD-004), segments (CARD-005),
//! journeys (CARD-006), delivery (CARD-007/008), security (CARD-010),
//! import_engine (CARD-009).

pub mod accounts;
pub mod channels;
pub mod connectors;
pub mod crypto;
pub mod delivery;
pub mod identity;
pub mod import_engine;
pub mod ingestion;
pub mod integration;
pub mod journeys;
pub mod maintenance;
pub mod projection;
pub mod search_service;
pub mod security;
pub mod segments;
pub mod workflows;

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("storage: {0}")]
    Storage(#[from] open_engage_storage::StorageError),
    #[error("runtime: {0}")]
    Runtime(#[from] open_engage_storage::durable::RuntimeError),
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("internal: {0}")]
    Internal(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("compaction: {0}")]
    Compaction(#[from] open_engage_storage::compaction::CompactionError),
    #[error("backfill: {0}")]
    Backfill(#[from] open_engage_storage::backfill::BackfillError),
    #[error("lifecycle: {0}")]
    Lifecycle(#[from] open_engage_storage::lifecycle::LifecycleError),
    #[error("projection: {0}")]
    Projection(#[from] open_engage_storage::projection::ProjectionError),
    #[error("retention: {0}")]
    Retention(#[from] open_engage_storage::retention::RetentionError),
}

pub type Result<T> = std::result::Result<T, EngineError>;

impl From<EngineError> for open_engage_contracts::ProblemDetails {
    fn from(error: EngineError) -> Self {
        use open_engage_contracts::codes;
        match error {
            EngineError::InvalidInput(message) => open_engage_contracts::ProblemDetails::new(
                422,
                codes::INVALID_PAYLOAD,
                "Invalid payload",
                &message,
            ),
            EngineError::NotFound(message) => open_engage_contracts::ProblemDetails::new(
                404,
                codes::NOT_FOUND,
                "Not found",
                &message,
            ),
            EngineError::Conflict(message) => open_engage_contracts::ProblemDetails::new(
                409,
                codes::CONFLICT,
                "Conflict",
                &message,
            ),
            EngineError::Storage(open_engage_storage::StorageError::Db(
                sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed,
            ))
            | EngineError::Database(sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed) => {
                tracing::warn!(%error, "database pool saturated");
                open_engage_contracts::ProblemDetails::new(
                    503,
                    "service_unavailable",
                    "Service Unavailable",
                    "database connection pool unavailable",
                )
            }
            EngineError::Storage(_)
            | EngineError::Runtime(_)
            | EngineError::Database(_)
            | EngineError::Io(_)
            | EngineError::Internal(_)
            | EngineError::Compaction(_)
            | EngineError::Backfill(_)
            | EngineError::Lifecycle(_)
            | EngineError::Projection(_)
            | EngineError::Retention(_) => {
                tracing::error!(%error, "engine operation failed");
                open_engage_contracts::ProblemDetails::new(
                    500,
                    "internal_error",
                    "Internal Server Error",
                    "internal error",
                )
            }
        }
    }
}

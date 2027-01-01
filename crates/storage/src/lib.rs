//! PostgreSQL storage layer. SQL lives here (and in `crates/migrators`
//! for DDL only). Engine code calls these repositories; no SQL elsewhere.

use sqlx::postgres::{PgPool, PgPoolOptions};

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    /// Caller-supplied value failed validation (bad identifier, bad cursor).
    #[error("invalid input: {0}")]
    Invalid(String),
    /// A row expected to exist was missing (concurrent delete).
    #[error("not found: {0}")]
    NotFound(String),
    /// Domain conflict (erasure already running, duplicate enqueue).
    #[error("conflict: {0}")]
    Conflict(String),
    /// Durable runtime primitive error (stable problem code).
    #[error("runtime: {0}")]
    Runtime(#[from] crate::durable::RuntimeError),
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// Default pool size when `OPENENGAGE_DB_MAX_CONNECTIONS` is unset/invalid.
pub const DEFAULT_MAX_CONNECTIONS: u32 = 20;

pub fn max_connections_from_env() -> u32 {
    std::env::var("OPENENGAGE_DB_MAX_CONNECTIONS")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(DEFAULT_MAX_CONNECTIONS)
}

pub async fn connect(database_url: &str) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(max_connections_from_env())
        .connect(database_url)
        .await?;
    Ok(pool)
}

/// The schema is ready only when the migration ledger matches this build.
pub async fn schema_ready(pool: &PgPool) -> Result<bool> {
    match open_engage_migrators::MigrationRunner::status(pool).await {
        Ok(status) => Ok(matches!(
            status.state,
            open_engage_migrators::MigrationState::Ready { .. }
        )),
        Err(open_engage_migrators::MigrateError::Db(error)) => Err(StorageError::Db(error)),
        Err(error) => Err(StorageError::Invalid(error.to_string())),
    }
}

pub mod accounts;
pub mod advisory;
pub mod analytics;
pub mod analytics_read;
pub mod backfill;
pub mod backpressure;
pub mod blocks;
pub mod channels;
pub mod checkpoint;
pub mod compaction;
pub mod dashboard;
pub mod dedupe;
pub mod delivery;
pub mod durable;
pub mod erasure;
pub mod event_log;
pub mod hybrid;
pub mod idempotency;
pub mod identity;
pub mod identity_projection;
pub mod imports;
pub mod ingestion;
pub mod integration;
pub mod journeys;
pub mod legacy_drain;
pub mod lifecycle;
pub mod maintenance;
pub mod metrics;
pub mod projection;
pub mod promoted;
pub mod query;
pub mod queue_adapters;
pub mod redaction;
pub mod resources;
pub mod retention;
pub mod scheduler;
pub mod search;
pub mod search_segments;
pub mod sharding;
pub mod security;
pub mod segments;
pub mod stores;
pub mod workflow;
pub mod workflows;

/// Start a repeatable-read transaction snapshot (caller holds `conn` in a tx).
pub async fn set_transaction_repeatable_read(conn: &mut sqlx::PgConnection) -> Result<()> {
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(conn)
        .await?;
    Ok(())
}

pub use dedupe::{
    DedupeConfig, DedupeOutcome, DedupeStore, DEDUPE_CONTENT_CONFLICT_CODE, DEDUPE_WINDOW_ENV,
    DEFAULT_DEDUPE_PURGE_BATCH_ROWS, DEFAULT_DEDUPE_WINDOW_SECONDS, MAX_DEDUPE_PURGE_BATCH_ROWS,
    MAX_DEDUPE_WINDOW_SECONDS, MIN_DEDUPE_WINDOW_SECONDS,
};
pub use event_log::{
    AppendDisposition, AppendError, AppendEventResult, AppendLimits, AppendOutcome,
    AppendRejectCode, EventLogRepo, PgEventLogRepo, PreparedEvent, DEFAULT_MAX_CHUNK_BYTES,
    DEFAULT_MAX_CHUNK_ROWS,
};
pub use stores::{
    BoxFuture, EventReader, EventStore, EventVolumeProjectionStore, NewEvent, ProfileEventQuery,
    ProjectionStore, RowLogEventReader, RowLogEventStore,
};

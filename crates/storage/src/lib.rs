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

pub async fn ping(pool: &PgPool) -> Result<()> {
    sqlx::query("SELECT 1").execute(pool).await?;
    Ok(())
}

/// True when the v0.1 schema has been applied (`app.api_keys` exists).
pub async fn migrated(pool: &PgPool) -> Result<bool> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = 'app' AND table_name = 'api_keys')",
    )
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

pub mod accounts;
pub mod delivery;
pub mod identity;
pub mod imports;
pub mod ingestion;
pub mod journeys;
pub mod maintenance;
pub mod metrics;
pub mod security;
pub mod segments;

//! Schema migrations. The authoritative DDL is
//! `docs/specs/02-database-schema.sql` (embedded at compile time).
//! `up` is transactional under an advisory lock and idempotent via a
//! schema-existence check (the DDL file itself has no IF-NOT-EXISTS guards).

use sqlx::PgPool;

pub const DDL: &str = include_str!("../../../docs/specs/02-database-schema.sql");

#[derive(Debug, thiserror::Error)]
pub enum MigrateError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("storage: {0}")]
    Storage(#[from] open_engage_storage::StorageError),
}

pub type Result<T> = std::result::Result<T, MigrateError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpOutcome {
    Applied,
    AlreadyApplied,
}

pub async fn up(pool: &PgPool) -> Result<UpOutcome> {
    if open_engage_storage::migrated(pool)
        .await
        .map_err(MigrateError::Storage)?
    {
        return Ok(UpOutcome::AlreadyApplied);
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('openengage:migrate', 0))")
        .execute(&mut *tx)
        .await?;
    // Re-check under the lock (a concurrent migrator may have just applied).
    let exists: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = 'app' AND table_name = 'api_keys')",
    )
    .fetch_one(&mut *tx)
    .await?;
    if exists.0 {
        tx.rollback().await?;
        return Ok(UpOutcome::AlreadyApplied);
    }
    sqlx::raw_sql(DDL).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(UpOutcome::Applied)
}

pub async fn down(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('openengage:migrate', 0))")
        .execute(&mut *tx)
        .await?;
    for schema in [
        "app",
        "identity",
        "events",
        "segments",
        "journeys",
        "delivery",
        "analytics",
    ] {
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn status(pool: &PgPool) -> Result<bool> {
    open_engage_storage::migrated(pool)
        .await
        .map_err(MigrateError::Storage)
}

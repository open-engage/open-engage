//! Ordered, checksummed PostgreSQL migrations.
//!
//! SQL lives under `crates/migrators/migrations` and is applied in version
//! order with a checksummed ledger in `app.schema_migrations`. Each run uses a
//! dedicated connection with bounded `lock_timeout` and `statement_timeout`.
//! The project is unreleased, so schema changes are folded into the single
//! baseline migration instead of stacking new numbered migrations.

use sqlx::{Connection, Executor, PgConnection, PgPool};
use std::time::Instant;

const ADVISORY_LOCK_SQL: &str =
    "SELECT pg_advisory_lock(hashtextextended('openengage:migrate', 0))";
const ADVISORY_UNLOCK_SQL: &str =
    "SELECT pg_advisory_unlock(hashtextextended('openengage:migrate', 0))";
const LOCK_TIMEOUT_SQL: &str = "SET lock_timeout = '5s'";
const STATEMENT_TIMEOUT_SQL: &str = "SET statement_timeout = '15min'";
const CREATE_LEDGER_SQL: &str = "CREATE TABLE IF NOT EXISTS app.schema_migrations (
    version BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    execution_ms BIGINT NOT NULL DEFAULT 0
)";

/// One immutable migration file in the ordered chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
    /// Transactional migrations run in one transaction. Nontransactional
    /// migrations run one statement outside a transaction (for example
    /// `CREATE INDEX CONCURRENTLY`) and must be idempotent/resumable after a
    /// partial failure.
    pub transactional: bool,
}

impl Migration {
    /// SHA-256 hex digest of the exact SQL file bytes.
    pub fn checksum(&self) -> String {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(self.sql.as_bytes()))
    }
}

static MIGRATIONS: [Migration; 1] = [Migration {
    version: 1,
    name: "initial_schema",
    sql: include_str!("../migrations/0001_initial_schema.sql"),
    transactional: true,
}];

/// The ordered migration chain compiled into this binary.
pub fn migrations() -> &'static [Migration] {
    &MIGRATIONS
}

fn head_version(chain: &[Migration]) -> i64 {
    chain.last().map_or(0, |migration| migration.version)
}

/// Health of the database schema relative to this binary's migration chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationState {
    Ready {
        version: i64,
    },
    Behind {
        expected: i64,
        applied: i64,
    },
    Newer {
        expected: i64,
        applied: i64,
    },
    ChecksumMismatch {
        version: i64,
        expected: String,
        recorded: String,
    },
    HistoryMismatch {
        detail: String,
    },
}

impl std::fmt::Display for MigrationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MigrationState::Ready { version } => write!(f, "Ready {{ version: {version} }}"),
            MigrationState::Behind { expected, applied } => {
                write!(
                    f,
                    "SchemaMismatch {{ expected: {expected}, applied: {applied} }}"
                )
            }
            MigrationState::Newer { expected, applied } => write!(
                f,
                "SchemaMismatch {{ expected: {expected}, applied: {applied}, database is newer than binary }}"
            ),
            MigrationState::ChecksumMismatch {
                version,
                expected,
                recorded,
            } => write!(
                f,
                "ChecksumMismatch {{ version: {version}, expected: {expected}, recorded: {recorded} }}"
            ),
            MigrationState::HistoryMismatch { detail } => {
                write!(f, "HistoryMismatch {{ detail: {detail} }}")
            }
        }
    }
}

/// Outcome of inspecting or running migrations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationStatus {
    pub state: MigrationState,
    pub current_version: i64,
    pub head_version: i64,
    pub applied: Vec<i64>,
    pub pending: Vec<i64>,
    pub applied_now: Vec<i64>,
}

/// Migration entry point.
#[derive(Debug, Clone, Copy)]
pub struct MigrationRunner;

impl MigrationRunner {
    /// Apply every pending migration under a session advisory lock.
    pub async fn migrate(pool: &PgPool) -> Result<MigrationStatus> {
        migrate_chain(pool, &MIGRATIONS).await
    }

    /// Inspect the ledger without creating or changing anything.
    pub async fn status(pool: &PgPool) -> Result<MigrationStatus> {
        let mut conn = pool.acquire().await?;
        let rows = read_ledger_rows(&mut conn).await?;
        Ok(evaluate_status(&MIGRATIONS, &rows, Vec::new()))
    }
}

/// Run a test-only migration chain through the real runner.
#[doc(hidden)]
pub async fn migrate_with_chain(
    pool: &PgPool,
    chain: &'static [Migration],
) -> Result<MigrationStatus> {
    migrate_chain(pool, chain).await
}

async fn migrate_chain(pool: &PgPool, chain: &'static [Migration]) -> Result<MigrationStatus> {
    let options = pool.connect_options();
    let mut conn = PgConnection::connect_with(options.as_ref()).await?;
    if let Err(source) = configure_session(&mut conn).await {
        close_connection(conn).await;
        return Err(MigrateError::Db(source));
    }
    if let Err(source) = sqlx::query(ADVISORY_LOCK_SQL).execute(&mut conn).await {
        let error = if is_timeout_sqlstate(&source) {
            MigrateError::LockTimeout
        } else {
            MigrateError::Db(source)
        };
        close_connection(conn).await;
        return Err(error);
    }

    let result = migrate_locked(&mut conn, chain).await;
    let unlock = sqlx::query_scalar::<_, bool>(ADVISORY_UNLOCK_SQL)
        .fetch_one(&mut conn)
        .await;
    match &unlock {
        Ok(true) => {}
        Ok(false) => tracing::warn!("migration advisory lock was not held at unlock"),
        Err(error) => {
            tracing::warn!(%error, "failed to release migration advisory lock; closing connection")
        }
    }
    close_connection(conn).await;
    match (result, unlock) {
        (Ok(status), _) => Ok(status),
        (Err(error), _) => Err(error),
    }
}

async fn configure_session(conn: &mut PgConnection) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(LOCK_TIMEOUT_SQL).execute(&mut *conn).await?;
    sqlx::query(STATEMENT_TIMEOUT_SQL)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn close_connection(conn: PgConnection) {
    if let Err(error) = conn.close().await {
        tracing::warn!(%error, "failed to close migration connection");
    }
}

fn is_timeout_sqlstate(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db)
            if matches!(db.code().as_deref(), Some("55P03" | "57014"))
    )
}

async fn scalar_bool(conn: &mut PgConnection, sql: &str) -> std::result::Result<bool, sqlx::Error> {
    sqlx::query_scalar::<_, bool>(sql)
        .fetch_one(&mut *conn)
        .await
}

async fn read_ledger_rows(
    conn: &mut PgConnection,
) -> std::result::Result<Vec<(i64, String, String)>, MigrateError> {
    let exists: bool = scalar_bool(
        &mut *conn,
        "SELECT to_regclass('app.schema_migrations') IS NOT NULL",
    )
    .await?;
    if !exists {
        return Ok(Vec::new());
    }
    sqlx::query_as::<_, (i64, String, String)>(
        "SELECT version, name, checksum FROM app.schema_migrations ORDER BY version",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(MigrateError::Db)
}

fn evaluate_status(
    chain: &[Migration],
    rows: &[(i64, String, String)],
    applied_now: Vec<i64>,
) -> MigrationStatus {
    let head = head_version(chain);
    let mut applied: Vec<i64> = rows
        .iter()
        .map(|row| row.0)
        .filter(|version| *version >= 1 && *version <= head)
        .collect();
    applied.sort_unstable();
    applied.dedup();

    let state = match rows.last() {
        Some((max_version, _, _)) if *max_version > head => MigrationState::Newer {
            expected: head,
            applied: *max_version,
        },
        Some(_) => {
            let mut mismatch = None;
            for (index, (version, name, checksum)) in rows.iter().enumerate() {
                let expected_version = index as i64 + 1;
                if *version != expected_version {
                    mismatch = Some(MigrationState::HistoryMismatch {
                        detail: format!(
                            "expected migration version {expected_version}, found {version}"
                        ),
                    });
                    break;
                }
                let Some(migration) = chain.get(index) else {
                    mismatch = Some(MigrationState::HistoryMismatch {
                        detail: format!("unexpected migration version {version}"),
                    });
                    break;
                };
                let expected_checksum = migration.checksum();
                if *checksum != expected_checksum {
                    mismatch = Some(MigrationState::ChecksumMismatch {
                        version: *version,
                        expected: expected_checksum,
                        recorded: checksum.clone(),
                    });
                    break;
                }
                if name != migration.name {
                    mismatch = Some(MigrationState::HistoryMismatch {
                        detail: format!(
                            "migration {version} recorded as {name:?}, expected {:?}",
                            migration.name
                        ),
                    });
                    break;
                }
            }
            match mismatch {
                Some(state) => state,
                None if rows.len() as i64 == head => MigrationState::Ready { version: head },
                None => MigrationState::Behind {
                    expected: head,
                    applied: rows.len() as i64,
                },
            }
        }
        None => MigrationState::Behind {
            expected: head,
            applied: 0,
        },
    };

    let pending = match &state {
        MigrationState::Behind { applied, expected } => (*applied + 1..=*expected).collect(),
        _ => Vec::new(),
    };
    let current_version = applied.last().copied().unwrap_or(0);

    MigrationStatus {
        state,
        current_version,
        head_version: head,
        applied,
        pending,
        applied_now,
    }
}

async fn migrate_locked(
    conn: &mut PgConnection,
    chain: &'static [Migration],
) -> Result<MigrationStatus> {
    let rows = read_ledger_rows(&mut *conn).await?;

    let mut status = evaluate_status(chain, &rows, Vec::new());
    let applied_count = match &status.state {
        MigrationState::Ready { .. } => return Ok(status),
        MigrationState::Behind { applied, .. } => *applied,
        MigrationState::Newer { applied, .. } => {
            return Err(MigrateError::NewerSchema {
                expected: status.head_version,
                applied: *applied,
            });
        }
        MigrationState::ChecksumMismatch {
            version,
            expected,
            recorded,
        } => {
            return Err(MigrateError::ChecksumMismatch {
                version: *version,
                expected: expected.clone(),
                recorded: recorded.clone(),
            });
        }
        MigrationState::HistoryMismatch { detail } => {
            return Err(MigrateError::HistoryMismatch {
                detail: detail.clone(),
            });
        }
    };

    let pending: Vec<Migration> = chain
        .iter()
        .copied()
        .filter(|migration| migration.version > applied_count)
        .collect();
    let mut applied_now = Vec::new();
    for migration in pending {
        apply_one(conn, &migration).await?;
        applied_now.push(migration.version);
    }

    status.state = MigrationState::Ready {
        version: status.head_version,
    };
    status.current_version = status.head_version;
    status.applied = chain.iter().map(|migration| migration.version).collect();
    status.pending.clear();
    status.applied_now = applied_now;
    Ok(status)
}

const INSERT_LEDGER_SQL: &str = "INSERT INTO app.schema_migrations \
    (version, name, checksum, execution_ms) VALUES ($1, $2, $3, $4)";

fn apply_error(migration: &Migration, source: sqlx::Error) -> MigrateError {
    if is_timeout_sqlstate(&source) {
        MigrateError::MigrationTimeout {
            version: migration.version,
            name: migration.name,
            source,
        }
    } else {
        MigrateError::Apply {
            version: migration.version,
            name: migration.name,
            source,
        }
    }
}

async fn apply_one(conn: &mut PgConnection, migration: &Migration) -> Result<()> {
    let started = Instant::now();
    if migration.transactional {
        let mut tx = conn
            .begin()
            .await
            .map_err(|source| apply_error(migration, source))?;
        if let Err(source) = (&mut *tx).execute(sqlx::raw_sql(migration.sql)).await {
            let _ = tx.rollback().await;
            return Err(apply_error(migration, source));
        }
        if let Err(source) = sqlx::query(CREATE_LEDGER_SQL).execute(&mut *tx).await {
            let _ = tx.rollback().await;
            return Err(apply_error(migration, source));
        }
        let execution_ms = started.elapsed().as_millis() as i64;
        if let Err(source) = sqlx::query(INSERT_LEDGER_SQL)
            .bind(migration.version)
            .bind(migration.name)
            .bind(migration.checksum())
            .bind(execution_ms)
            .execute(&mut *tx)
            .await
        {
            let _ = tx.rollback().await;
            return Err(apply_error(migration, source));
        }
        if let Err(source) = tx.commit().await {
            return Err(apply_error(migration, source));
        }
        return Ok(());
    }

    if let Err(source) = (&mut *conn).execute(sqlx::raw_sql(migration.sql)).await {
        return Err(apply_error(migration, source));
    }
    let execution_ms = started.elapsed().as_millis() as i64;
    record_ledger(conn, migration, execution_ms).await
}

async fn record_ledger(
    conn: &mut PgConnection,
    migration: &Migration,
    execution_ms: i64,
) -> Result<()> {
    let mut tx = conn
        .begin()
        .await
        .map_err(|source| apply_error(migration, source))?;
    if let Err(source) = sqlx::query(CREATE_LEDGER_SQL).execute(&mut *tx).await {
        let _ = tx.rollback().await;
        return Err(apply_error(migration, source));
    }
    if let Err(source) = sqlx::query(INSERT_LEDGER_SQL)
        .bind(migration.version)
        .bind(migration.name)
        .bind(migration.checksum())
        .bind(execution_ms)
        .execute(&mut *tx)
        .await
    {
        let _ = tx.rollback().await;
        return Err(apply_error(migration, source));
    }
    if let Err(source) = tx.commit().await {
        return Err(apply_error(migration, source));
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum MigrateError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("checksum mismatch for migration {version}: expected {expected}, recorded {recorded}")]
    ChecksumMismatch {
        version: i64,
        expected: String,
        recorded: String,
    },
    #[error("schema is newer than this binary: expected {expected}, applied {applied}")]
    NewerSchema { expected: i64, applied: i64 },
    #[error("migration history mismatch: {detail}")]
    HistoryMismatch { detail: String },
    #[error("migration {version} ({name}) failed: {source}")]
    Apply {
        version: i64,
        name: &'static str,
        #[source]
        source: sqlx::Error,
    },
    #[error("migration {version} ({name}) exceeded lock_timeout/statement_timeout: {source}")]
    MigrationTimeout {
        version: i64,
        name: &'static str,
        #[source]
        source: sqlx::Error,
    },
    #[error("could not acquire the migration lock within 5s")]
    LockTimeout,
}

pub type Result<T> = std::result::Result<T, MigrateError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpOutcome {
    Applied,
    AlreadyApplied,
}

pub async fn up(pool: &PgPool) -> Result<UpOutcome> {
    let status = MigrationRunner::migrate(pool).await?;
    if status.applied_now.is_empty() {
        Ok(UpOutcome::AlreadyApplied)
    } else {
        Ok(UpOutcome::Applied)
    }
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
        "ops",
        "workflow",
        "integration",
        "search",
    ] {
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn status(pool: &PgPool) -> Result<bool> {
    Ok(matches!(
        MigrationRunner::status(pool).await?.state,
        MigrationState::Ready { .. }
    ))
}

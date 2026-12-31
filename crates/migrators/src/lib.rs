//! Ordered, checksummed PostgreSQL migrations.
//!
//! Migration files are immutable SQL under `crates/migrators/migrations` and
//! are applied in version order with a checksummed ledger in
//! `app.schema_migrations`. Existing installations created by the previous
//! embedded DDL/upgrade paths are adopted after catalog verification of the
//! prefix their schema actually contains.

use sqlx::{Connection, Executor, PgConnection, PgPool, Postgres, Transaction};
use std::time::Instant;

const ADVISORY_LOCK_SQL: &str =
    "SELECT pg_advisory_lock(hashtextextended('openengage:migrate', 0))";
const ADVISORY_UNLOCK_SQL: &str =
    "SELECT pg_advisory_unlock(hashtextextended('openengage:migrate', 0))";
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
}

impl Migration {
    /// SHA-256 hex digest of the exact SQL file bytes.
    pub fn checksum(&self) -> String {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(self.sql.as_bytes()))
    }
}

static MIGRATIONS: [Migration; 15] = [
    Migration {
        version: 1,
        name: "initial_schema",
        sql: include_str!("../migrations/0001_initial_schema.sql"),
    },
    Migration {
        version: 2,
        name: "journey_webhook",
        sql: include_str!("../migrations/0002_journey_webhook.sql"),
    },
    Migration {
        version: 3,
        name: "sweep_cursor",
        sql: include_str!("../migrations/0003_sweep_cursor.sql"),
    },
    Migration {
        version: 4,
        name: "waiting_sweep_cursor",
        sql: include_str!("../migrations/0004_waiting_sweep_cursor.sql"),
    },
    Migration {
        version: 5,
        name: "scheduled_fanout",
        sql: include_str!("../migrations/0005_scheduled_fanout.sql"),
    },
    Migration {
        version: 6,
        name: "dashboard_parity",
        sql: include_str!("../migrations/0006_dashboard_parity.sql"),
    },
    Migration {
        version: 7,
        name: "stitch_workflows",
        sql: include_str!("../migrations/0007_stitch_workflows.sql"),
    },
    Migration {
        version: 8,
        name: "connector_marketplace",
        sql: include_str!("../migrations/0008_connector_marketplace.sql"),
    },
    Migration {
        version: 9,
        name: "audience_lifecycle",
        sql: include_str!("../migrations/0009_audience_lifecycle.sql"),
    },
    Migration {
        version: 10,
        name: "connector_activation",
        sql: include_str!("../migrations/0010_connector_activation.sql"),
    },
    Migration {
        version: 11,
        name: "governance_roles",
        sql: include_str!("../migrations/0011_governance_roles.sql"),
    },
    Migration {
        version: 12,
        name: "ingest_dedupe_fingerprint",
        sql: include_str!("../migrations/0012_ingest_dedupe_fingerprint.sql"),
    },
    Migration {
        version: 13,
        name: "channel_integrations",
        sql: include_str!("../migrations/0013_channel_integrations.sql"),
    },
    Migration {
        version: 14,
        name: "event_volume",
        sql: include_str!("../migrations/0014_event_volume.sql"),
    },
    Migration {
        version: 15,
        name: "head_reconciliation",
        sql: include_str!("../migrations/0015_head_reconciliation.sql"),
    },
];

/// The ordered migration chain compiled into this binary.
pub fn migrations() -> &'static [Migration] {
    &MIGRATIONS
}

fn head_version() -> i64 {
    MIGRATIONS.last().map_or(0, |migration| migration.version)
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
    pub adopted: Vec<i64>,
}

/// Migration entry point.
#[derive(Debug, Clone, Copy)]
pub struct MigrationRunner;

impl MigrationRunner {
    /// Apply every pending migration under a session advisory lock.
    pub async fn migrate(pool: &PgPool) -> Result<MigrationStatus> {
        let mut conn = pool.acquire().await?;
        sqlx::query("SET lock_timeout = '5s'")
            .execute(&mut *conn)
            .await?;
        if let Err(error) = sqlx::query(ADVISORY_LOCK_SQL).execute(&mut *conn).await {
            let _ = sqlx::query("RESET lock_timeout").execute(&mut *conn).await;
            if is_lock_timeout(&error) {
                return Err(MigrateError::LockTimeout);
            }
            return Err(MigrateError::Db(error));
        }
        if let Err(error) = sqlx::query("RESET lock_timeout").execute(&mut *conn).await {
            let _ = sqlx::query(ADVISORY_UNLOCK_SQL).execute(&mut *conn).await;
            return Err(MigrateError::Db(error));
        }

        let result = migrate_locked(&mut conn).await;
        let unlock = sqlx::query(ADVISORY_UNLOCK_SQL).execute(&mut *conn).await;
        match (result, unlock) {
            (Ok(status), Ok(_)) => Ok(status),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(MigrateError::Db(error)),
        }
    }

    /// Inspect the ledger without creating or changing anything.
    pub async fn status(pool: &PgPool) -> Result<MigrationStatus> {
        let mut conn = pool.acquire().await?;
        let rows = read_ledger_rows(&mut conn).await?;
        Ok(evaluate_status(&rows, Vec::new(), Vec::new()))
    }
}

fn is_lock_timeout(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db) if db.code().as_deref() == Some("55P03")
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
    rows: &[(i64, String, String)],
    adopted: Vec<i64>,
    applied_now: Vec<i64>,
) -> MigrationStatus {
    let head = head_version();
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
                let Some(migration) = MIGRATIONS.get(index) else {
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
        adopted,
    }
}

async fn migrate_locked(conn: &mut PgConnection) -> Result<MigrationStatus> {
    let mut rows = read_ledger_rows(&mut *conn).await?;
    let mut adopted = Vec::new();

    if rows.is_empty() && scalar_bool(&mut *conn, BASELINE_PRESENT_SQL).await? {
        adopted = adopt_legacy(conn).await?;
        rows = read_ledger_rows(&mut *conn).await?;
    }

    let mut status = evaluate_status(&rows, adopted, Vec::new());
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

    let pending: Vec<Migration> = MIGRATIONS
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
    status.applied = MIGRATIONS
        .iter()
        .map(|migration| migration.version)
        .collect();
    status.pending.clear();
    status.applied_now = applied_now;
    Ok(status)
}

async fn apply_one(conn: &mut PgConnection, migration: &Migration) -> Result<()> {
    let started = Instant::now();
    let mut tx = conn.begin().await?;
    if let Err(source) = (&mut *tx).execute(sqlx::raw_sql(migration.sql)).await {
        let _ = tx.rollback().await;
        return Err(MigrateError::Apply {
            version: migration.version,
            name: migration.name,
            source,
        });
    }
    sqlx::query(CREATE_LEDGER_SQL).execute(&mut *tx).await?;
    let execution_ms = started.elapsed().as_millis() as i64;
    if let Err(source) = sqlx::query(
        "INSERT INTO app.schema_migrations (version, name, checksum, execution_ms) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(migration.version)
    .bind(migration.name)
    .bind(migration.checksum())
    .bind(execution_ms)
    .execute(&mut *tx)
    .await
    {
        let _ = tx.rollback().await;
        return Err(MigrateError::Apply {
            version: migration.version,
            name: migration.name,
            source,
        });
    }
    tx.commit().await?;
    Ok(())
}

const BASELINE_PRESENT_SQL: &str = "SELECT to_regclass('app.api_keys') IS NOT NULL";

const BASELINE_TABLES: &[&str] = &[
    "app.users",
    "app.roles",
    "app.api_keys",
    "identity.profiles",
    "identity.consents",
    "events.events",
    "events.ingest_dedupe",
    "segments.segment_defs",
    "segments.segment_membership",
    "segments.segment_snapshots",
    "journeys.journey_defs",
    "journeys.journey_runs",
    "delivery.jobs",
    "delivery.send_ledger",
    "delivery.suppressions",
    "delivery.templates",
    "analytics.export_jobs",
];

#[derive(Clone, Copy)]
struct Probe {
    version: i64,
    sql: &'static str,
}

const PROBES: &[Probe] = &[
    Probe {
        version: 2,
        sql: "SELECT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conrelid = to_regclass('delivery.outbound_webhook_events')
              AND conname = 'outbound_webhook_events_event_type_check'
              AND position('journey.webhook' in pg_get_constraintdef(oid)) > 0
        )",
    },
    Probe {
        version: 3,
        sql: "SELECT to_regclass('segments.sweep_cursor') IS NOT NULL",
    },
    Probe {
        version: 4,
        sql: "SELECT to_regclass('journeys.waiting_sweep_cursor') IS NOT NULL",
    },
    Probe {
        version: 5,
        sql: "SELECT to_regclass('journeys.schedule_fanout_members') IS NOT NULL
            AND to_regclass('journeys.schedule_fanout_progress') IS NOT NULL",
    },
    Probe {
        version: 6,
        sql: "SELECT to_regclass('delivery.operator_dispositions') IS NOT NULL
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'identity' AND table_name = 'profiles' AND column_name = 'tags'
            )
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'app' AND table_name = 'limits' AND column_name = 'version'
            )",
    },
    Probe {
        version: 7,
        sql: "SELECT to_regclass('app.role_permissions') IS NOT NULL
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'delivery' AND table_name = 'templates' AND column_name = 'locale'
            )
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'delivery' AND table_name = 'templates' AND column_name = 'translations'
            )",
    },
    Probe {
        version: 8,
        sql: "SELECT to_regclass('delivery.connector_connections') IS NOT NULL",
    },
    Probe {
        version: 9,
        sql: "SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'segments' AND table_name = 'segment_defs' AND column_name = 'membership_origin'
            )
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'segments' AND table_name = 'segment_defs' AND column_name = 'membership_status'
            )
            AND to_regclass('segments.segment_identity_moves') IS NOT NULL
            AND to_regclass('segments.segment_user_epochs') IS NOT NULL",
    },
    Probe {
        version: 10,
        sql: "SELECT EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'delivery' AND table_name = 'connector_flows' AND column_name = 'last_success_at'
        )",
    },
    Probe {
        version: 11,
        sql: "SELECT EXISTS (
            SELECT 1 FROM app.role_permissions
            WHERE role = 'growth'
              AND NOT (version = 1 AND can_admin = false AND can_author = true
                AND can_read = true AND can_import = true
                AND can_dlq_retry = false AND can_privacy_erase = false)
        )",
    },
    Probe {
        version: 12,
        sql: "SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'events' AND table_name = 'ingest_dedupe' AND column_name = 'content_version'
            )
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'events' AND table_name = 'ingest_dedupe' AND column_name = 'content_hash'
            )
            AND EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conrelid = to_regclass('events.ingest_dedupe')
                  AND conname = 'ingest_dedupe_content_fingerprint_check'
            )",
    },
    Probe {
        version: 13,
        sql: "SELECT to_regclass('delivery.channel_connections') IS NOT NULL
            AND to_regclass('delivery.channel_routes') IS NOT NULL
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'delivery' AND table_name = 'send_ledger' AND column_name = 'connection_id'
            )
            AND EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'identity' AND table_name = 'devices' AND column_name = 'connection_id'
            )",
    },
    Probe {
        version: 14,
        sql: "SELECT to_regclass('analytics.event_volume_hourly') IS NOT NULL
            AND (
                SELECT count(*) FROM pg_trigger
                WHERE tgrelid = to_regclass('events.events')
                  AND NOT tgisinternal
                  AND tgname IN (
                    'events_event_volume_insert',
                    'events_event_volume_delete',
                    'events_event_volume_update'
                  )
            ) = 3",
    },
];

async fn adopt_legacy(conn: &mut PgConnection) -> Result<Vec<i64>> {
    let mut tx = conn.begin().await?;
    match adopt_legacy_in_tx(&mut tx).await {
        Ok(adopted) => {
            tx.commit().await?;
            Ok(adopted)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

async fn adopt_legacy_in_tx(tx: &mut Transaction<'_, Postgres>) -> Result<Vec<i64>> {
    for table in BASELINE_TABLES {
        let sql = format!("SELECT to_regclass('{table}') IS NOT NULL");
        if !scalar_bool(tx, &sql).await? {
            return Err(MigrateError::Adoption {
                detail: format!("legacy schema is missing required baseline table {table}"),
            });
        }
    }

    sqlx::query(CREATE_LEDGER_SQL).execute(&mut **tx).await?;

    let mut adopted = vec![1];
    for probe in PROBES.iter().copied() {
        if scalar_bool(tx, probe.sql).await? {
            adopted.push(probe.version);
        } else {
            break;
        }
    }

    let adopted_migrations: Vec<Migration> = MIGRATIONS
        .iter()
        .copied()
        .filter(|migration| adopted.contains(&migration.version))
        .collect();
    for migration in adopted_migrations {
        sqlx::query(
            "INSERT INTO app.schema_migrations (version, name, checksum) \
             VALUES ($1, $2, $3) ON CONFLICT (version) DO NOTHING",
        )
        .bind(migration.version)
        .bind(migration.name)
        .bind(migration.checksum())
        .execute(&mut **tx)
        .await?;
    }

    sqlx::query("DROP TABLE IF EXISTS public.migrations")
        .execute(&mut **tx)
        .await?;

    Ok(adopted)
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
    #[error("legacy schema adoption failed: {detail}")]
    Adoption { detail: String },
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

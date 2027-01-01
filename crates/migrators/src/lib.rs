//! Ordered, checksummed PostgreSQL migrations.
//!
//! Migration files are immutable SQL under `crates/migrators/migrations` and
//! are applied in version order with a checksummed ledger in
//! `app.schema_migrations`. Each run uses a dedicated connection with bounded
//! `lock_timeout` and `statement_timeout`. Existing installations created by
//! the previous embedded DDL/upgrade paths are adopted only when their catalog
//! probes form a contiguous prefix and any framework history is a known
//! contiguous prefix; otherwise adoption fails closed without changing DDL or
//! history.

use sqlx::{Connection, Executor, PgConnection, PgPool, Postgres, Transaction};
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

static MIGRATIONS: [Migration; 27] = [
    Migration {
        version: 1,
        name: "initial_schema",
        sql: include_str!("../migrations/0001_initial_schema.sql"),
        transactional: true,
    },
    Migration {
        version: 2,
        name: "journey_webhook",
        sql: include_str!("../migrations/0002_journey_webhook.sql"),
        transactional: true,
    },
    Migration {
        version: 3,
        name: "sweep_cursor",
        sql: include_str!("../migrations/0003_sweep_cursor.sql"),
        transactional: true,
    },
    Migration {
        version: 4,
        name: "waiting_sweep_cursor",
        sql: include_str!("../migrations/0004_waiting_sweep_cursor.sql"),
        transactional: true,
    },
    Migration {
        version: 5,
        name: "scheduled_fanout",
        sql: include_str!("../migrations/0005_scheduled_fanout.sql"),
        transactional: true,
    },
    Migration {
        version: 6,
        name: "dashboard_parity",
        sql: include_str!("../migrations/0006_dashboard_parity.sql"),
        transactional: true,
    },
    Migration {
        version: 7,
        name: "stitch_workflows",
        sql: include_str!("../migrations/0007_stitch_workflows.sql"),
        transactional: true,
    },
    Migration {
        version: 8,
        name: "connector_marketplace",
        sql: include_str!("../migrations/0008_connector_marketplace.sql"),
        transactional: true,
    },
    Migration {
        version: 9,
        name: "audience_lifecycle",
        sql: include_str!("../migrations/0009_audience_lifecycle.sql"),
        transactional: true,
    },
    Migration {
        version: 10,
        name: "connector_activation",
        sql: include_str!("../migrations/0010_connector_activation.sql"),
        transactional: true,
    },
    Migration {
        version: 11,
        name: "governance_roles",
        sql: include_str!("../migrations/0011_governance_roles.sql"),
        transactional: true,
    },
    Migration {
        version: 12,
        name: "ingest_dedupe_fingerprint",
        sql: include_str!("../migrations/0012_ingest_dedupe_fingerprint.sql"),
        transactional: true,
    },
    Migration {
        version: 13,
        name: "channel_integrations",
        sql: include_str!("../migrations/0013_channel_integrations.sql"),
        transactional: true,
    },
    Migration {
        version: 14,
        name: "event_volume",
        sql: include_str!("../migrations/0014_event_volume.sql"),
        transactional: true,
    },
    Migration {
        version: 15,
        name: "head_reconciliation",
        sql: include_str!("../migrations/0015_head_reconciliation.sql"),
        transactional: true,
    },
    Migration {
        version: 16,
        name: "row_log_partition_policy",
        sql: include_str!("../migrations/0016_row_log_partition_policy.sql"),
        transactional: true,
    },
    Migration {
        version: 17,
        name: "durable_runtime_primitives",
        sql: include_str!("../migrations/0017_durable_runtime_primitives.sql"),
        transactional: true,
    },
    Migration {
        version: 18,
        name: "entity_search_indexes",
        sql: include_str!("../migrations/0018_entity_search_indexes.sql"),
        transactional: true,
    },
    Migration {
        version: 19,
        name: "checkpoint_protocol",
        sql: include_str!("../migrations/0019_checkpoint_protocol.sql"),
        transactional: true,
    },
    Migration {
        version: 20,
        name: "block_manifest",
        sql: include_str!("../migrations/0020_block_manifest.sql"),
        transactional: true,
    },
    Migration {
        version: 21,
        name: "promoted_properties",
        sql: include_str!("../migrations/0021_promoted_properties.sql"),
        transactional: true,
    },
    Migration {
        version: 22,
        name: "segment_planner_mode",
        sql: include_str!("../migrations/0022_segment_planner_mode.sql"),
        transactional: true,
    },
    Migration {
        version: 23,
        name: "workflow_runtime",
        sql: include_str!("../migrations/0023_workflow_runtime.sql"),
        transactional: true,
    },
    Migration {
        version: 24,
        name: "compaction",
        sql: include_str!("../migrations/0024_compaction.sql"),
        transactional: true,
    },
    Migration {
        version: 25,
        name: "compaction_leveled",
        sql: include_str!("../migrations/0025_compaction_leveled.sql"),
        transactional: true,
    },
    Migration {
        version: 26,
        name: "identity_core",
        sql: include_str!("../migrations/0026_identity_core.sql"),
        transactional: true,
    },
    Migration {
        version: 27,
        name: "backfill",
        sql: include_str!("../migrations/0027_backfill.sql"),
        transactional: true,
    },
];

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
    pub adopted: Vec<i64>,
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
        Ok(evaluate_status(&MIGRATIONS, &rows, Vec::new(), Vec::new()))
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
    adopted: Vec<i64>,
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
        adopted,
    }
}

async fn migrate_locked(
    conn: &mut PgConnection,
    chain: &'static [Migration],
) -> Result<MigrationStatus> {
    let mut rows = read_ledger_rows(&mut *conn).await?;
    let mut adopted = Vec::new();

    if rows.is_empty() && scalar_bool(&mut *conn, BASELINE_PRESENT_SQL).await? {
        adopted = adopt_legacy(conn, chain).await?;
        rows = read_ledger_rows(&mut *conn).await?;
    }

    let mut status = evaluate_status(chain, &rows, adopted, Vec::new());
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
    // Version 11 is a data-only governance update that is a no-op on the
    // normal legacy seed; it has no structural marker and is therefore not
    // probed. Structural continuity covers every schema-changing version.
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

const FRAMEWORK_MIGRATIONS: &[(&str, i64)] = &[
    ("0001_01_01_000000_create_openengage_schema", 1),
    ("2026_12_28_000001_upgrade_background_workers", 3),
    ("2026_12_28_000002_journey_waiting_sweep_cursor", 4),
    ("2026_12_28_000003_journey_scheduled_fanout", 5),
    ("2026_12_29_000001_dashboard_parity", 6),
    ("2026_12_29_000002_stitch_workflows", 7),
    ("2026_12_29_000003_third_party_connectors", 8),
    ("2026_12_29_000004_audience_lifecycle", 9),
    ("2026_12_29_000005_connector_activation", 10),
    // 0011_governance_roles.sql is data-only and unprobed. History through this
    // row implies structural version 10; adoption records 1..=10 and re-runs
    // idempotent 0011 as pending.
    ("2026_12_29_000006_governance_roles", 10),
    ("2026_12_30_000001_ingest_dedupe_fingerprint", 12),
    ("2026_12_30_000002_channel_integrations", 13),
];

async fn adopt_legacy(conn: &mut PgConnection, chain: &'static [Migration]) -> Result<Vec<i64>> {
    let mut tx = conn.begin().await?;
    match adopt_legacy_in_tx(&mut tx, chain).await {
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

async fn adopt_legacy_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    chain: &'static [Migration],
) -> Result<Vec<i64>> {
    for table in BASELINE_TABLES {
        let sql = format!("SELECT to_regclass('{table}') IS NOT NULL");
        if !scalar_bool(tx, &sql).await? {
            return Err(MigrateError::Adoption {
                detail: format!("legacy schema is missing required baseline table {table}"),
            });
        }
    }

    let mut prefix = 1;
    let mut first_missing = None;
    for probe in PROBES.iter().copied() {
        if scalar_bool(tx, probe.sql).await? {
            if let Some(missing) = first_missing {
                return Err(MigrateError::Adoption {
                    detail: format!(
                        "non-contiguous legacy schema: version {missing} is missing but version {} is present",
                        probe.version
                    ),
                });
            }
            prefix = probe.version;
        } else if first_missing.is_none() {
            first_missing = Some(probe.version);
        }
    }

    validate_framework_history(tx, prefix).await?;

    sqlx::query(CREATE_LEDGER_SQL).execute(&mut **tx).await?;
    let adopted: Vec<Migration> = chain
        .iter()
        .copied()
        .filter(|migration| migration.version <= prefix)
        .collect();
    for migration in &adopted {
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

    Ok(adopted.iter().map(|migration| migration.version).collect())
}

async fn validate_framework_history(
    tx: &mut Transaction<'_, Postgres>,
    schema_prefix: i64,
) -> Result<()> {
    let exists: bool =
        scalar_bool(tx, "SELECT to_regclass('public.migrations') IS NOT NULL").await?;
    if !exists {
        return Ok(());
    }
    let rows =
        sqlx::query_scalar::<_, String>("SELECT migration FROM public.migrations ORDER BY id")
            .fetch_all(&mut **tx)
            .await
            .map_err(|source| MigrateError::Adoption {
                detail: format!("could not read public.migrations: {source}"),
            })?;
    if rows.is_empty() {
        return Err(MigrateError::Adoption {
            detail: "public.migrations exists but has no rows; refusing to adopt unknown framework history"
                .to_string(),
        });
    }
    if rows.len() > FRAMEWORK_MIGRATIONS.len() {
        return Err(MigrateError::Adoption {
            detail: format!(
                "public.migrations has {} rows but only {} framework migrations are known",
                rows.len(),
                FRAMEWORK_MIGRATIONS.len()
            ),
        });
    }
    for (index, recorded) in rows.iter().enumerate() {
        let (expected, _) = FRAMEWORK_MIGRATIONS[index];
        if recorded != expected {
            return Err(MigrateError::Adoption {
                detail: format!(
                    "public.migrations row {} is {recorded:?}, expected {expected:?}",
                    index + 1
                ),
            });
        }
    }
    let implied_version = FRAMEWORK_MIGRATIONS[rows.len() - 1].1;
    if schema_prefix < implied_version {
        return Err(MigrateError::Adoption {
            detail: format!(
                "public.migrations implies schema version {implied_version}, but legacy schema probes only reach version {schema_prefix}"
            ),
        });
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
        "ops",
        "workflow",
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

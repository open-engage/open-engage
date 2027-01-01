use open_engage_migrators::{
    migrate_with_chain, migrations, up, MigrateError, Migration, MigrationRunner, MigrationState,
    UpOutcome,
};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool};
use std::error::Error;
use std::time::{Duration, Instant};
use uuid::Uuid;

type TestResult = std::result::Result<(), Box<dyn Error>>;

const HEAD: i64 = 27;

const LEGACY_BASELINE_DDL: &str = include_str!("fixtures/legacy/baseline_ddl.sql");
const LEGACY_PRE_UPGRADE_DDL: &str = include_str!("fixtures/legacy/pre_upgrade_ddl.sql");
const LEGACY_HEAD_DDL: &str = include_str!("fixtures/legacy/head_ddl.sql");
const LEGACY_FRAMEWORK_HISTORY: &str = include_str!("fixtures/legacy/framework_history.sql");

const LEGACY_UPGRADES: &[(i64, &str, &str)] = &[
    (
        2,
        "journey_webhook",
        include_str!("fixtures/legacy/upgrades/02_journey_webhook.sql"),
    ),
    (
        3,
        "sweep_cursor",
        include_str!("fixtures/legacy/upgrades/03_sweep_cursor.sql"),
    ),
    (
        4,
        "waiting_sweep_cursor",
        include_str!("fixtures/legacy/upgrades/04_waiting_sweep_cursor.sql"),
    ),
    (
        5,
        "scheduled_fanout",
        include_str!("fixtures/legacy/upgrades/05_scheduled_fanout.sql"),
    ),
    (
        6,
        "dashboard_parity",
        include_str!("fixtures/legacy/upgrades/06_dashboard_parity.sql"),
    ),
    (
        7,
        "stitch_workflows",
        include_str!("fixtures/legacy/upgrades/07_stitch_workflows.sql"),
    ),
    (
        8,
        "connector_marketplace",
        include_str!("fixtures/legacy/upgrades/08_connector_marketplace.sql"),
    ),
    (
        9,
        "audience_lifecycle",
        include_str!("fixtures/legacy/upgrades/09_audience_lifecycle.sql"),
    ),
    (
        10,
        "connector_activation",
        include_str!("fixtures/legacy/upgrades/10_connector_activation.sql"),
    ),
    (
        11,
        "governance_roles",
        include_str!("fixtures/legacy/upgrades/11_governance_roles.sql"),
    ),
    (
        12,
        "ingest_dedupe_fingerprint",
        include_str!("fixtures/legacy/upgrades/12_ingest_dedupe_fingerprint.sql"),
    ),
    (
        13,
        "channel_integrations",
        include_str!("fixtures/legacy/upgrades/13_channel_integrations.sql"),
    ),
    (
        14,
        "event_volume",
        include_str!("fixtures/legacy/upgrades/14_event_volume.sql"),
    ),
];

const SESSION_CHAIN: [Migration; 1] = [Migration {
    version: 1,
    name: "session_timeouts",
    sql: r#"CREATE SCHEMA app;
DO $$
BEGIN
  IF current_setting('lock_timeout') <> '5s' THEN
    RAISE EXCEPTION 'lock_timeout was reset: %', current_setting('lock_timeout');
  END IF;
  IF current_setting('statement_timeout') <> '15min' THEN
    RAISE EXCEPTION 'statement_timeout not set: %', current_setting('statement_timeout');
  END IF;
END $$;"#,
    transactional: true,
}];

const BLOCKED_CHAIN: [Migration; 2] = [
    Migration {
        version: 1,
        name: "noop_setup",
        sql: "SELECT 1",
        transactional: true,
    },
    Migration {
        version: 2,
        name: "blocked_alter",
        sql: "ALTER TABLE test_mig.blocked ADD COLUMN extra integer",
        transactional: true,
    },
];

const TIMEOUT_CHAIN: [Migration; 1] = [Migration {
    version: 1,
    name: "slow_query",
    sql: "SET LOCAL statement_timeout = '100ms'; SELECT pg_sleep(2)",
    transactional: true,
}];

const CONCURRENT_OK_CHAIN: [Migration; 2] = [
    Migration {
        version: 1,
        name: "setup_items",
        sql: "CREATE SCHEMA app;
              CREATE SCHEMA test_mig;
              CREATE TABLE test_mig.items (
                  id bigint PRIMARY KEY,
                  email text NOT NULL
              );",
        transactional: true,
    },
    Migration {
        version: 2,
        name: "concurrent_unique_index",
        sql: "CREATE UNIQUE INDEX CONCURRENTLY items_email_uidx ON test_mig.items (email)",
        transactional: false,
    },
];

const CONCURRENT_DUP_CHAIN: [Migration; 2] = [
    Migration {
        version: 1,
        name: "setup_items_duplicates",
        sql: "CREATE SCHEMA app;
              CREATE SCHEMA test_mig;
              CREATE TABLE test_mig.items (
                  id bigint PRIMARY KEY,
                  email text NOT NULL
              );
              INSERT INTO test_mig.items (id, email)
              VALUES (1, 'dup@example.invalid'), (2, 'dup@example.invalid');",
        transactional: true,
    },
    Migration {
        version: 2,
        name: "concurrent_unique_index_failing",
        sql: "CREATE UNIQUE INDEX CONCURRENTLY items_email_uidx ON test_mig.items (email)",
        transactional: false,
    },
];

async fn apply_legacy_upgrades(
    pool: &PgPool,
    versions: std::ops::RangeInclusive<i64>,
) -> TestResult {
    for (version, _, sql) in LEGACY_UPGRADES {
        if versions.contains(version) {
            sqlx::raw_sql(sql).execute(pool).await?;
        }
    }
    Ok(())
}

async fn build_framework_schema(pool: &PgPool) -> TestResult {
    sqlx::raw_sql(LEGACY_HEAD_DDL).execute(pool).await?;
    apply_legacy_upgrades(pool, 2..=13).await?;
    sqlx::raw_sql(LEGACY_FRAMEWORK_HISTORY)
        .execute(pool)
        .await?;
    Ok(())
}

fn fixture_sha256(contents: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(contents.as_bytes()))
}

struct TestDatabase {
    pool: PgPool,
    admin_url: String,
    name: String,
}

impl TestDatabase {
    async fn empty() -> std::result::Result<TestDatabase, Box<dyn Error>> {
        let admin_url = std::env::var("OPENENGAGE_TEST_DATABASE_URL")?;
        let name = format!("oe_test_migration_runner_{}", Uuid::now_v7().simple());
        let mut conn = PgConnection::connect(&admin_url).await?;
        sqlx::query(&format!("CREATE DATABASE \"{name}\""))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        let url = with_dbname(&admin_url, &name);
        let pool = PgPoolOptions::new()
            .max_connections(12)
            .connect(&url)
            .await?;
        Ok(TestDatabase {
            pool,
            admin_url,
            name,
        })
    }

    async fn teardown(self) -> std::result::Result<(), Box<dyn Error>> {
        let name = self.name;
        self.pool.close().await;
        let mut conn = PgConnection::connect(&self.admin_url).await?;
        sqlx::query(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
            .execute(&mut conn)
            .await?;
        conn.close().await?;
        Ok(())
    }
}

fn with_dbname(url: &str, dbname: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let authority = base.find("://").map_or(0, |i| i + 3);
    let host_end = base[authority..]
        .find('/')
        .map_or(base.len(), |i| authority + i);
    let result = format!("{}/{dbname}", &base[..host_end]);
    match query {
        Some(q) => format!("{result}?{q}"),
        None => result,
    }
}

async fn exercise<F, Fut>(f: F) -> TestResult
where
    F: FnOnce(PgPool) -> Fut,
    Fut: std::future::Future<Output = TestResult>,
{
    let db = TestDatabase::empty().await?;
    let result = f(db.pool.clone()).await;
    let teardown = db.teardown().await;
    result?;
    teardown?;
    Ok(())
}

async fn catalog(pool: &PgPool) -> std::result::Result<Vec<String>, sqlx::Error> {
    let queries = [
        "SELECT 'SCHEMA '||nspname FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'",
        "SELECT 'TABLE '||schemaname||'.'||tablename||' '||tableowner FROM pg_tables WHERE schemaname NOT LIKE 'pg_%' AND schemaname <> 'information_schema'",
        "SELECT 'COLUMN '||table_schema||'.'||table_name||'.'||column_name||' '||data_type||COALESCE('('||character_maximum_length||')','')||' null='||is_nullable||' default='||COALESCE(column_default,'')||' udt='||udt_schema||'.'||udt_name FROM information_schema.columns WHERE table_schema NOT LIKE 'pg_%' AND table_schema <> 'information_schema'",
        "SELECT 'CONSTRAINT '||n.nspname||'.'||c.relname||'.'||con.conname||' '||pg_get_constraintdef(con.oid)||' validated='||con.convalidated FROM pg_constraint con JOIN pg_class c ON c.oid=con.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'",
        "SELECT 'INDEX '||schemaname||'.'||indexname||' '||indexdef FROM pg_indexes WHERE schemaname NOT LIKE 'pg_%' AND schemaname <> 'information_schema'",
        "SELECT 'TRIGGER '||n.nspname||'.'||c.relname||'.'||t.tgname||' '||pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE NOT t.tgisinternal AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'",
        "SELECT 'FUNCTION '||n.nspname||'.'||p.proname||'('||pg_get_function_identity_arguments(p.oid)||') '||pg_get_functiondef(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema' AND n.nspname <> 'public'",
        "SELECT 'PARTITION '||n.nspname||'.'||c.relname||' '||COALESCE(pg_get_expr(c.relpartbound,c.oid),'') FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind IN ('r','p') AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'",
        "SELECT 'VIEW '||schemaname||'.'||viewname||' '||definition FROM pg_views WHERE schemaname NOT LIKE 'pg_%' AND schemaname <> 'information_schema'",
    ];
    let mut lines = Vec::new();
    for query in queries {
        let mut rows = sqlx::query_scalar::<_, String>(query)
            .fetch_all(pool)
            .await?;
        rows.sort();
        lines.extend(rows);
    }
    lines.sort();
    Ok(lines)
}

fn assert_catalog_parity(left: &[String], right: &[String]) {
    let left_set: std::collections::BTreeSet<_> = left.iter().collect();
    let right_set: std::collections::BTreeSet<_> = right.iter().collect();
    let only_left: Vec<_> = left_set.difference(&right_set).collect();
    let only_right: Vec<_> = right_set.difference(&left_set).collect();
    assert!(
        only_left.is_empty() && only_right.is_empty(),
        "catalog mismatch\nonly fresh:\n{only_left:#?}\nonly upgraded:\n{only_right:#?}"
    );
}

async fn ledger_rows(
    pool: &PgPool,
) -> std::result::Result<Vec<(i64, String, String)>, sqlx::Error> {
    sqlx::query_as("SELECT version, name, checksum FROM app.schema_migrations ORDER BY version")
        .fetch_all(pool)
        .await
}

#[tokio::test]
async fn fresh_migrate_records_checksummed_ledger_and_is_idempotent() -> TestResult {
    exercise(|pool| async move {
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.current_version, HEAD);
        assert_eq!(status.head_version, HEAD);
        assert_eq!(status.applied_now, (1..=HEAD).collect::<Vec<_>>());
        assert!(status.pending.is_empty());
        assert!(status.adopted.is_empty());

        let rows = ledger_rows(&pool).await?;
        assert_eq!(rows.len(), migrations().len());
        for (row, migration) in rows.iter().zip(migrations()) {
            assert_eq!(row.0, migration.version);
            assert_eq!(row.1, migration.name);
            assert_eq!(row.2, migration.checksum());
            assert_eq!(row.2.len(), 64);
            assert!(row.2.chars().all(|c| c.is_ascii_hexdigit()));
        }

        let framework_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('public.migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            framework_table, None,
            "fresh runner must not create public.migrations"
        );

        let second = MigrationRunner::migrate(&pool).await?;
        assert_eq!(second.state, MigrationState::Ready { version: HEAD });
        assert!(second.applied_now.is_empty());
        assert!(second.pending.is_empty());
        assert_eq!(up(&pool).await?, UpOutcome::AlreadyApplied);
        assert_eq!(ledger_rows(&pool).await?.len(), migrations().len());
        Ok(())
    })
    .await
}

#[test]
fn migration_chain_is_ordered_immutable_sql_and_not_embedded_docs_ddl() -> TestResult {
    let chain = migrations();
    assert_eq!(chain.len(), HEAD as usize);
    for (index, migration) in chain.iter().enumerate() {
        assert_eq!(migration.version, index as i64 + 1);
        assert!(!migration.name.is_empty());
        assert!(!migration.sql.trim().is_empty());
        assert!(migration.transactional);
        assert_eq!(migration.checksum().len(), 64);
    }
    let mut versions: Vec<_> = chain.iter().map(|m| m.version).collect();
    versions.dedup();
    assert_eq!(versions.len(), chain.len());
    let mut names: Vec<_> = chain.iter().map(|m| m.name).collect();
    names.dedup();
    assert_eq!(names.len(), chain.len());
    let mut checksums: Vec<_> = chain.iter().map(|m| m.checksum()).collect();
    checksums.sort();
    checksums.dedup();
    assert_eq!(checksums.len(), chain.len());

    let source = include_str!("../src/lib.rs");
    assert!(
        !source.contains("02-database-schema.sql"),
        "runner must not reference the legacy embedded schema file"
    );
    assert!(
        !source.contains("pub const DDL"),
        "runner must not expose an embedded DDL constant"
    );
    Ok(())
}

#[tokio::test]
async fn status_reports_behind_newer_and_history_mismatch_without_mutating() -> TestResult {
    exercise(|pool| async move {
        let empty = MigrationRunner::status(&pool).await?;
        assert_eq!(
            empty.state,
            MigrationState::Behind {
                expected: HEAD,
                applied: 0
            }
        );
        assert_eq!(empty.pending, (1..=HEAD).collect::<Vec<_>>());
        assert_eq!(empty.applied_now, Vec::<i64>::new());
        let ledger_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('app.schema_migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ledger_table, None, "status must not create the ledger");

        MigrationRunner::migrate(&pool).await?;

        sqlx::query("DELETE FROM app.schema_migrations WHERE version = $1")
            .bind(HEAD)
            .execute(&pool)
            .await?;
        let behind = MigrationRunner::status(&pool).await?;
        assert_eq!(
            behind.state,
            MigrationState::Behind {
                expected: HEAD,
                applied: HEAD - 1
            }
        );
        assert_eq!(behind.pending, vec![HEAD]);
        assert_eq!(behind.current_version, HEAD - 1);

        sqlx::query(
            "INSERT INTO app.schema_migrations (version, name, checksum) VALUES ($1, 'future', $2)",
        )
        .bind(HEAD + 1)
        .bind("0".repeat(64))
        .execute(&pool)
        .await?;
        let newer = MigrationRunner::status(&pool).await?;
        assert_eq!(
            newer.state,
            MigrationState::Newer {
                expected: HEAD,
                applied: HEAD + 1
            }
        );
        assert!(matches!(
            MigrationRunner::migrate(&pool).await,
            Err(MigrateError::NewerSchema { .. })
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn history_gap_is_a_loud_mismatch() -> TestResult {
    exercise(|pool| async move {
        MigrationRunner::migrate(&pool).await?;
        sqlx::query("DELETE FROM app.schema_migrations WHERE version = 7")
            .execute(&pool)
            .await?;
        let status = MigrationRunner::status(&pool).await?;
        assert!(
            matches!(status.state, MigrationState::HistoryMismatch { .. }),
            "unexpected state {:?}",
            status.state
        );
        assert!(matches!(
            MigrationRunner::migrate(&pool).await,
            Err(MigrateError::HistoryMismatch { .. })
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn checksum_mismatch_aborts_before_applying_anything() -> TestResult {
    exercise(|pool| async move {
        MigrationRunner::migrate(&pool).await?;
        sqlx::query("UPDATE app.schema_migrations SET checksum = 'tampered' WHERE version = 3")
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 14")
            .execute(&pool)
            .await?;
        let before = ledger_rows(&pool).await?;
        let expected = migrations()
            .iter()
            .find(|m| m.version == 3)
            .map(|m| m.checksum())
            .ok_or("missing migration 3")?;
        let status = MigrationRunner::status(&pool).await?;
        assert_eq!(
            status.state,
            MigrationState::ChecksumMismatch {
                version: 3,
                expected: expected.clone(),
                recorded: "tampered".to_string(),
            }
        );
        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("tampered history must fail migrate")?;
        assert!(
            matches!(
                &error,
                MigrateError::ChecksumMismatch {
                    version: 3,
                    expected: local,
                    recorded,
                } if local == &expected && recorded == "tampered"
            ),
            "unexpected error: {error}"
        );
        assert_eq!(ledger_rows(&pool).await?, before);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_migrators_apply_each_version_once() -> TestResult {
    exercise(|pool| async move {
        let (left, right) = tokio::join!(up(&pool), up(&pool));
        let mut outcomes = vec![left?, right?];
        outcomes.sort_by_key(|outcome| matches!(outcome, UpOutcome::AlreadyApplied));
        assert_eq!(
            outcomes,
            vec![UpOutcome::Applied, UpOutcome::AlreadyApplied]
        );
        let rows = ledger_rows(&pool).await?;
        assert_eq!(rows.len(), migrations().len());
        let versions: Vec<i64> = rows.iter().map(|row| row.0).collect();
        assert_eq!(versions, (1..=HEAD).collect::<Vec<_>>());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_pending_migration_rolls_back_and_releases_lock() -> TestResult {
    exercise(|pool| async move {
        MigrationRunner::migrate(&pool).await?;
        // Simulate a pending 0009 whose statements fail halfway through:
        // 0009 re-adds segment_defs.capture_error before touching
        // segment_snapshots, which is now missing.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 9")
            .execute(&pool)
            .await?;
        sqlx::query("ALTER TABLE segments.segment_defs DROP COLUMN capture_error")
            .execute(&pool)
            .await?;
        sqlx::query("DROP TABLE segments.segment_snapshots")
            .execute(&pool)
            .await?;

        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("migration must fail when segment_snapshots is missing")?;
        match &error {
            MigrateError::Apply { version, .. } => assert_eq!(*version, 9),
            other => return Err(format!("unexpected error: {other}").into()),
        }
        let capture_error_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
             WHERE table_schema = 'segments' AND table_name = 'segment_defs' \
               AND column_name = 'capture_error')",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            !capture_error_exists,
            "failed migration must roll back partial DDL"
        );
        let versions: Vec<i64> = ledger_rows(&pool)
            .await?
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert_eq!(versions, (1..=8).collect::<Vec<_>>());

        let mut conn = pool.acquire().await?;
        let acquired: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtextextended('openengage:migrate', 0))",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert!(acquired, "failed migration must release the advisory lock");
        sqlx::query("SELECT pg_advisory_unlock(hashtextextended('openengage:migrate', 0))")
            .execute(&mut *conn)
            .await?;
        Ok(())
    })
    .await
}

async fn fresh_catalog() -> std::result::Result<Vec<String>, Box<dyn Error>> {
    let db = TestDatabase::empty().await?;
    let result = async {
        MigrationRunner::migrate(&db.pool).await?;
        catalog(&db.pool).await.map_err(Box::<dyn Error>::from)
    }
    .await;
    let teardown = db.teardown().await;
    match (result, teardown) {
        (Ok(lines), Ok(())) => Ok(lines),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
    }
}

#[tokio::test]
async fn session_timeouts_are_set_and_not_reset_for_migrations() -> TestResult {
    exercise(|pool| async move {
        let status = migrate_with_chain(&pool, &SESSION_CHAIN).await?;
        assert_eq!(status.state, MigrationState::Ready { version: 1 });
        let rows = ledger_rows(&pool).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "session_timeouts");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn blocked_ddl_migration_times_out_naming_migration_and_releases_lock() -> TestResult {
    exercise(|pool| async move {
        sqlx::raw_sql(
            "CREATE SCHEMA app;
             CREATE SCHEMA test_mig;
             CREATE TABLE test_mig.blocked (id integer PRIMARY KEY);",
        )
        .execute(&pool)
        .await?;
        let mut blocker = pool.acquire().await?;
        let mut lock_tx = blocker.begin().await?;
        sqlx::query("LOCK TABLE test_mig.blocked IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock_tx)
            .await?;

        let started = Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(15),
            migrate_with_chain(&pool, &BLOCKED_CHAIN),
        )
        .await
        .map_err(|_| "blocked migration did not respect lock_timeout")?
        .err()
        .ok_or("blocked migration must fail")?;
        let elapsed = started.elapsed();
        assert!(
            matches!(
                &error,
                MigrateError::MigrationTimeout {
                    version: 2,
                    name: "blocked_alter",
                    ..
                }
            ),
            "unexpected error: {error}"
        );
        assert!(
            elapsed >= Duration::from_secs(4),
            "lock_timeout fired too early: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "lock_timeout was not bounded: {elapsed:?}"
        );
        lock_tx.rollback().await?;

        let versions: Vec<i64> = ledger_rows(&pool)
            .await?
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert_eq!(versions, vec![1]);
        let mut conn = pool.acquire().await?;
        let acquired: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtextextended('openengage:migrate', 0))",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert!(
            acquired,
            "timed-out migration must release the advisory lock"
        );
        sqlx::query("SELECT pg_advisory_unlock(hashtextextended('openengage:migrate', 0))")
            .execute(&mut *conn)
            .await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn advisory_lock_wait_is_bounded_and_releases_after_timeout() -> TestResult {
    exercise(|pool| async move {
        let mut holder = pool.acquire().await?;
        let locked: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtextextended('openengage:migrate', 0))",
        )
        .fetch_one(&mut *holder)
        .await?;
        assert!(locked);

        let started = Instant::now();
        let error = tokio::time::timeout(Duration::from_secs(15), MigrationRunner::migrate(&pool))
            .await
            .map_err(|_| "advisory lock wait was not bounded")?
            .err()
            .ok_or("migration must fail while another session holds the advisory lock")?;
        assert!(
            matches!(error, MigrateError::LockTimeout),
            "unexpected error: {error}"
        );
        assert!(started.elapsed() >= Duration::from_secs(4));
        assert!(started.elapsed() < Duration::from_secs(10));

        sqlx::query("SELECT pg_advisory_unlock(hashtextextended('openengage:migrate', 0))")
            .execute(&mut *holder)
            .await?;
        drop(holder);
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        Ok(())
    })
    .await
}

#[tokio::test]
async fn statement_timeout_cancellation_maps_to_migration_timeout() -> TestResult {
    exercise(|pool| async move {
        let started = Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            migrate_with_chain(&pool, &TIMEOUT_CHAIN),
        )
        .await
        .map_err(|_| "statement_timeout did not cancel the migration")?
        .err()
        .ok_or("slow migration must time out")?;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "test statement_timeout did not take effect"
        );
        assert!(
            matches!(
                &error,
                MigrateError::MigrationTimeout {
                    version: 1,
                    name: "slow_query",
                    ..
                }
            ),
            "unexpected error: {error}"
        );
        let ledger: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('app.schema_migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ledger, None);

        let mut conn = pool.acquire().await?;
        let acquired: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtextextended('openengage:migrate', 0))",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert!(
            acquired,
            "timed-out migration must release the advisory lock"
        );
        sqlx::query("SELECT pg_advisory_unlock(hashtextextended('openengage:migrate', 0))")
            .execute(&mut *conn)
            .await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn nontransactional_migration_runs_outside_transaction_and_records_ledger() -> TestResult {
    exercise(|pool| async move {
        let status = migrate_with_chain(&pool, &CONCURRENT_OK_CHAIN).await?;
        assert_eq!(status.state, MigrationState::Ready { version: 2 });
        assert_eq!(status.applied_now, vec![1, 2]);
        let rows = ledger_rows(&pool).await?;
        assert_eq!(rows.len(), 2);
        let valid: bool = sqlx::query_scalar(
            "SELECT i.indisvalid
               FROM pg_class c
               JOIN pg_index i ON i.indexrelid = c.oid
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = 'test_mig' AND c.relname = 'items_email_uidx'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(valid, "concurrent index must be valid after commit");
        sqlx::query("INSERT INTO test_mig.items (id, email) VALUES (1, 'same@example.invalid')")
            .execute(&pool)
            .await?;
        let duplicate = sqlx::query(
            "INSERT INTO test_mig.items (id, email) VALUES (2, 'same@example.invalid')",
        )
        .execute(&pool)
        .await;
        assert!(duplicate.is_err(), "unique index must enforce uniqueness");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_nontransactional_migration_leaves_invalid_index_for_manual_recovery() -> TestResult
{
    exercise(|pool| async move {
        let error = migrate_with_chain(&pool, &CONCURRENT_DUP_CHAIN)
            .await
            .err()
            .ok_or("duplicate rows must make concurrent unique index fail")?;
        assert!(
            matches!(
                &error,
                MigrateError::Apply {
                    version: 2,
                    name: "concurrent_unique_index_failing",
                    ..
                }
            ),
            "unexpected error: {error}"
        );
        let versions: Vec<i64> = ledger_rows(&pool)
            .await?
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert_eq!(versions, vec![1], "failed run must not record version 2");

        let valid: bool = sqlx::query_scalar(
            "SELECT i.indisvalid
               FROM pg_class c
               JOIN pg_index i ON i.indexrelid = c.oid
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = 'test_mig' AND c.relname = 'items_email_uidx'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            !valid,
            "failed CREATE INDEX CONCURRENTLY must leave invalid index"
        );

        let retry = migrate_with_chain(&pool, &CONCURRENT_DUP_CHAIN)
            .await
            .err()
            .ok_or("retry without manual index cleanup must fail loudly")?;
        assert!(
            matches!(
                retry,
                MigrateError::Apply {
                    version: 2,
                    name: "concurrent_unique_index_failing",
                    ..
                }
            ),
            "unexpected retry error: {retry}"
        );

        sqlx::query("DROP INDEX CONCURRENTLY test_mig.items_email_uidx")
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM test_mig.items WHERE id = 2")
            .execute(&pool)
            .await?;
        let status = migrate_with_chain(&pool, &CONCURRENT_DUP_CHAIN).await?;
        assert_eq!(status.state, MigrationState::Ready { version: 2 });
        assert_eq!(status.applied_now, vec![2]);
        let versions: Vec<i64> = ledger_rows(&pool)
            .await?
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert_eq!(versions, vec![1, 2]);
        let valid: bool = sqlx::query_scalar(
            "SELECT i.indisvalid
               FROM pg_class c
               JOIN pg_index i ON i.indexrelid = c.oid
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = 'test_mig' AND c.relname = 'items_email_uidx'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(valid, "recovered concurrent index must be valid");
        Ok(())
    })
    .await
}

#[test]
fn legacy_fixtures_are_frozen_immutable_snapshots() -> TestResult {
    let expected = [
        (
            LEGACY_BASELINE_DDL,
            "215ba3b205767001ba274dff34a628a94938c7188746e24e0bc9239bf3dcd5d6",
        ),
        (
            LEGACY_PRE_UPGRADE_DDL,
            "47bd5e73f8fbc7eb02183fc1ae2f5c414a6259fe8cbde2be4d9d165924ac6b02",
        ),
        (
            LEGACY_HEAD_DDL,
            "564f512c014f09ec87771c9dba132e6d89c9963962331aa2282bc22ac411135f",
        ),
        (
            LEGACY_FRAMEWORK_HISTORY,
            "7ee52080bf1db7d12367bc62ed8897078492b8a3d62e72287831d405f75ff84c",
        ),
        (
            LEGACY_UPGRADES[0].2,
            "69654af92ff8b46c5efa995675a545d0916e04a019f920afe54c748943bf73d4",
        ),
        (
            LEGACY_UPGRADES[1].2,
            "295a44d514163fd60775c5ae2e39a866f9a308d95723fc4e10da61638570c6da",
        ),
        (
            LEGACY_UPGRADES[2].2,
            "3d9ee533451787ae0de4625f14a7cad9971fbd5f8b7987c09dd31a4973492d6d",
        ),
        (
            LEGACY_UPGRADES[3].2,
            "87185e72833f9ad98ebdab75a7eb2715c8bd269858687700715231fd69fd27db",
        ),
        (
            LEGACY_UPGRADES[4].2,
            "b6ee6845dca3cd74c7b8dcfca0b68fab12c392265890b6065cdd45584ee140ba",
        ),
        (
            LEGACY_UPGRADES[5].2,
            "7cca2723c4a51ca8dda6e5f75036c78674bcb5b41b6c7d38459a857ddc3c9607",
        ),
        (
            LEGACY_UPGRADES[6].2,
            "0300f869bc781709aae31da9a6f0f24f96b43db276084d7bcfcff15d68e10be7",
        ),
        (
            LEGACY_UPGRADES[7].2,
            "d2a5275420e2414ed1043e551dc9312b4998528d3bb3b28ff7d7b8e2e6c9dba6",
        ),
        (
            LEGACY_UPGRADES[8].2,
            "844dc584cbb02df089aec6b689959fd978fc53cec1e5647c203f94de8d6ec28d",
        ),
        (
            LEGACY_UPGRADES[9].2,
            "bf441c6f5d2b8e2dd35507c21ce1f67216f83a6311d64e5a653017bb4d05a8a9",
        ),
        (
            LEGACY_UPGRADES[10].2,
            "bb833574dea421cfe22e5cef610d033c029a1ad387a0562fd444ff0b22ee4213",
        ),
        (
            LEGACY_UPGRADES[11].2,
            "2ca5c962105d8771a1b5f6e0f6b7e9ce2219ff91768d62dc722d5ee5b0cdde75",
        ),
        (
            LEGACY_UPGRADES[12].2,
            "4e4ac4111f82d844bd7ab78f98c2534dfdb6835527a490311f527ae3ab036566",
        ),
    ];
    for (contents, expected_hash) in expected {
        assert_eq!(fixture_sha256(contents), expected_hash);
    }
    Ok(())
}

#[tokio::test]
async fn old_baseline_adoption_matches_fresh_chain_catalog() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_BASELINE_DDL).execute(&pool).await?;
        assert!(sqlx::query_scalar::<_, Option<String>>(
            "SELECT to_regclass('app.api_keys')::text"
        )
        .fetch_one(&pool)
        .await?
        .is_some());
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, vec![1]);
        assert_eq!(status.applied_now, (2..=HEAD).collect::<Vec<_>>());
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn old_embedded_fresh_install_matches_fresh_chain_catalog() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_HEAD_DDL).execute(&pool).await?;
        apply_legacy_upgrades(&pool, 6..=14).await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=14).collect::<Vec<_>>());
        assert_eq!(status.applied_now, (15..=HEAD).collect::<Vec<_>>());
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn old_full_legacy_upgrade_matches_fresh_chain_catalog() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL).execute(&pool).await?;
        apply_legacy_upgrades(&pool, 2..=14).await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=14).collect::<Vec<_>>());
        assert_eq!(status.applied_now, (15..=HEAD).collect::<Vec<_>>());
        assert_catalog_parity(&catalog(&pool).await?, &fresh);

        let tags_constraints: Vec<String> = sqlx::query_scalar(
            "SELECT conname FROM pg_constraint
              WHERE conrelid = 'identity.profiles'::regclass
                AND conname IN ('profiles_tags_check', 'profiles_tags_limit')
              ORDER BY conname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(tags_constraints, vec!["profiles_tags_limit"]);
        let source_rule_validated: bool = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint
              WHERE conrelid = 'segments.segment_snapshots'::regclass
                AND conname = 'segment_snapshots_source_rule_check'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(source_rule_validated);
        let fingerprint_validated: bool = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint
              WHERE conrelid = 'events.ingest_dedupe'::regclass
                AND conname = 'ingest_dedupe_content_fingerprint_check'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(!fingerprint_validated, "fingerprint check stays NOT VALID");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn partial_legacy_prefix_adopts_only_completed_versions_and_matches_fresh() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL).execute(&pool).await?;
        apply_legacy_upgrades(&pool, 2..=8).await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=8).collect::<Vec<_>>());
        assert_eq!(status.applied_now, (9..=HEAD).collect::<Vec<_>>());
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn head_ddl_only_is_rejected_as_non_contiguous_legacy_schema() -> TestResult {
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_HEAD_DDL).execute(&pool).await?;
        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("stale DDL-only schema must fail fail-closed adoption")?;
        match &error {
            MigrateError::Adoption { detail } => {
                assert!(
                    detail.contains("non-contiguous"),
                    "unexpected adoption detail: {detail}"
                );
            }
            other => return Err(format!("unexpected error: {other}").into()),
        }
        let ledger_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('app.schema_migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ledger_table, None, "failed adoption must leave no ledger");
        let status = MigrationRunner::status(&pool).await?;
        assert_eq!(
            status.state,
            MigrationState::Behind {
                expected: HEAD,
                applied: 0
            }
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn framework_history_adoption_matches_fresh_and_drops_history_at_head() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        build_framework_schema(&pool).await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=14).collect::<Vec<_>>());
        assert_eq!(status.applied_now, (15..=HEAD).collect::<Vec<_>>());
        let framework_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('public.migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            framework_table, None,
            "0015 must drop public.migrations at head"
        );
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn framework_history_stopping_at_governance_roles_adopts_and_reruns_0011_idempotently(
) -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL).execute(&pool).await?;
        apply_legacy_upgrades(&pool, 2..=10).await?;
        sqlx::query(
            "UPDATE app.role_permissions
                SET can_admin = false, can_author = true, can_read = true,
                    can_import = true, can_dlq_retry = false,
                    can_privacy_erase = false, version = 1
              WHERE role = 'growth'",
        )
        .execute(&pool)
        .await?;
        // Framework migration 10 (governance_roles) ran against the legacy row.
        apply_legacy_upgrades(&pool, 11..=11).await?;
        sqlx::raw_sql(LEGACY_FRAMEWORK_HISTORY)
            .execute(&pool)
            .await?;
        sqlx::query("DELETE FROM public.migrations WHERE id > 10")
            .execute(&pool)
            .await?;
        let governance_before: (bool, bool, i32) = sqlx::query_as(
            "SELECT can_admin, can_author, version
               FROM app.role_permissions WHERE role = 'growth'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(governance_before, (true, true, 2));

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=10).collect::<Vec<_>>());
        assert_eq!(status.applied_now, (11..=HEAD).collect::<Vec<_>>());
        let governance_after: (bool, bool, i32) = sqlx::query_as(
            "SELECT can_admin, can_author, version
               FROM app.role_permissions WHERE role = 'growth'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            governance_after,
            (true, true, 2),
            "re-running 0011_governance_roles must be idempotent"
        );
        let framework_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('public.migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(framework_table, None);
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn framework_history_is_preserved_until_0015_succeeds() -> TestResult {
    exercise(|pool| async move {
        build_framework_schema(&pool).await?;
        sqlx::query("ALTER TABLE segments.segment_snapshots DROP COLUMN rule_version")
            .execute(&pool)
            .await?;
        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("0015 must fail when legacy snapshot columns are missing")?;
        assert!(
            matches!(
                &error,
                MigrateError::Apply {
                    version: 15,
                    name: "head_reconciliation",
                    ..
                }
            ),
            "unexpected error: {error}"
        );
        let framework_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM public.migrations")
            .fetch_one(&pool)
            .await?;
        assert_eq!(
            framework_rows, 12,
            "failed 0015 must not drop framework history"
        );
        let versions: Vec<i64> = ledger_rows(&pool)
            .await?
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert_eq!(versions, (1..=14).collect::<Vec<_>>());

        sqlx::query(
            "ALTER TABLE segments.segment_snapshots
             ADD COLUMN rule_version integer NOT NULL DEFAULT 1 CHECK (rule_version >= 1)",
        )
        .execute(&pool)
        .await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, (15..=HEAD).collect::<Vec<_>>());
        let framework_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('public.migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(framework_table, None);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn framework_history_with_unknown_rows_fails_adoption_and_preserves_history() -> TestResult {
    exercise(|pool| async move {
        build_framework_schema(&pool).await?;
        sqlx::query(
            "UPDATE public.migrations SET migration = 'unknown_legacy_row'
              WHERE migration = '2026_12_30_000002_channel_integrations'",
        )
        .execute(&pool)
        .await?;
        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("unknown framework migration rows must fail adoption")?;
        match &error {
            MigrateError::Adoption { detail } => {
                assert!(
                    detail.contains("public.migrations"),
                    "unexpected adoption detail: {detail}"
                );
            }
            other => return Err(format!("unexpected error: {other}").into()),
        }
        let ledger_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('app.schema_migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ledger_table, None, "failed adoption must leave no ledger");
        let framework_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM public.migrations")
            .fetch_one(&pool)
            .await?;
        assert_eq!(framework_rows, 12, "failed adoption must preserve history");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn framework_history_implying_missing_schema_fails_adoption() -> TestResult {
    exercise(|pool| async move {
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL).execute(&pool).await?;
        apply_legacy_upgrades(&pool, 2..=8).await?;
        sqlx::raw_sql(LEGACY_FRAMEWORK_HISTORY)
            .execute(&pool)
            .await?;
        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("framework history newer than schema must fail adoption")?;
        match &error {
            MigrateError::Adoption { detail } => {
                assert!(
                    detail.contains("public.migrations") && detail.contains("version 13"),
                    "unexpected adoption detail: {detail}"
                );
            }
            other => return Err(format!("unexpected error: {other}").into()),
        }
        let ledger_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('app.schema_migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ledger_table, None);
        let framework_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM public.migrations")
            .fetch_one(&pool)
            .await?;
        assert_eq!(framework_rows, 12);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn adoption_verifies_baseline_prerequisites_and_fails_without_partial_ledger() -> TestResult {
    exercise(|pool| async move {
        sqlx::raw_sql(
            "CREATE SCHEMA app;
             CREATE TABLE app.api_keys (key_id uuid PRIMARY KEY);
             CREATE TABLE public.migrations (id bigserial PRIMARY KEY, migration text, batch integer);
             INSERT INTO public.migrations (migration, batch) VALUES ('legacy', 1);",
        )
        .execute(&pool)
        .await?;
        let before = MigrationRunner::status(&pool).await?;
        assert_eq!(
            before.state,
            MigrationState::Behind {
                expected: HEAD,
                applied: 0
            }
        );
        let error = MigrationRunner::migrate(&pool)
            .await
            .err()
            .ok_or("incomplete legacy schema must fail adoption")?;
        match &error {
            MigrateError::Adoption { detail } => {
                assert!(detail.contains("app.users"), "unexpected detail: {detail}");
            }
            other => return Err(format!("unexpected error: {other}").into()),
        }
        let ledger_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('app.schema_migrations')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ledger_table, None, "failed adoption must not leave a ledger table");
        let legacy_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM public.migrations")
            .fetch_one(&pool)
            .await?;
        assert_eq!(legacy_rows, 1, "failed adoption must not drop framework history");
        Ok(())
    })
    .await
}

async fn event_partition_children(pool: &PgPool) -> std::result::Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT c.relname
           FROM pg_inherits i
           JOIN pg_class c ON c.oid = i.inhrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE i.inhparent = 'events.events'::regclass
            AND n.nspname = 'events'
          ORDER BY c.relname",
    )
    .fetch_all(pool)
    .await
}

async fn event_primary_key(pool: &PgPool) -> std::result::Result<String, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT pg_get_constraintdef(con.oid)
           FROM pg_constraint con
          WHERE con.conrelid = 'events.events'::regclass AND contype = 'p'",
    )
    .fetch_one(pool)
    .await
}

async fn event_trigger_count(pool: &PgPool) -> std::result::Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*)::bigint
           FROM pg_trigger t
          WHERE t.tgrelid = 'events.events'::regclass AND NOT t.tgisinternal",
    )
    .fetch_one(pool)
    .await
}

#[tokio::test]
async fn migration_0016_preserves_partitions_pk_data_and_adds_policy_metadata() -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0016 = chain
            .iter()
            .position(|migration| migration.version == 16)
            .ok_or("migration 16 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0016]).await?;

        let partitions_before = event_partition_children(&pool).await?;
        assert!(
            partitions_before
                .iter()
                .any(|name| name == "events_default"),
            "legacy default partition must exist before 0016"
        );
        let pk_before = event_primary_key(&pool).await?;
        assert!(
            pk_before.contains("occurred_at") && pk_before.contains("event_id"),
            "unexpected primary key before 0016: {pk_before}"
        );
        let triggers_before = event_trigger_count(&pool).await?;

        let event_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES (now(), $1, 'usr_upgrade', 'page_viewed')",
        )
        .bind(event_id)
        .execute(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(
            status.state,
            MigrationState::Ready { version: HEAD },
            "0016 applies on an existing 0015 installation"
        );
        assert_eq!(
            status.applied_now,
            (16..=HEAD).collect::<Vec<_>>(),
            "0016 and the remaining chain apply on an existing 0015 installation"
        );

        assert_eq!(event_partition_children(&pool).await?, partitions_before);
        assert_eq!(event_primary_key(&pool).await?, pk_before);
        assert_eq!(
            event_trigger_count(&pool).await?,
            triggers_before,
            "0016 must not add rollup triggers"
        );
        let preserved: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE event_id = $1 AND user_id = 'usr_upgrade'",
        )
        .bind(event_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved, 1, "existing event rows must survive 0016");

        let policy: (i32, i32, i32, bool) = sqlx::query_as(
            "SELECT horizon_days, max_default_moves, max_drops, cutover_enabled
               FROM events.partition_policy WHERE table_name = 'events.events'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(policy, (7, 7, 7, false));
        let audit_table: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('events.partition_maintenance_log')::text")
                .fetch_one(&pool)
                .await?;
        assert!(audit_table.is_some());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0017_adds_durable_runtime_primitives_and_preserves_legacy_queues() -> TestResult
{
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0017 = chain
            .iter()
            .position(|migration| migration.version == 17)
            .ok_or("migration 17 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0017]).await?;

        let ops_before: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('ops.tasks')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(ops_before, None, "ops schema must not exist before 0017");

        sqlx::query(
            "INSERT INTO app.idempotency_keys \
                (key, method, path, request_hash, status_code) \
             VALUES ('legacy-key-0017', 'POST', '/v1/test', repeat('a', 64), 200)",
        )
        .execute(&pool)
        .await?;
        let job_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO delivery.jobs (job_id, kind, queue, payload) \
             VALUES ($1, 'delivery.send', 'default', '{\"legacy\":true}'::jsonb)",
        )
        .bind(job_id)
        .execute(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, (17..=HEAD).collect::<Vec<_>>());

        for table in ["ops.outbox", "ops.tasks"] {
            let present: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
                .bind(table)
                .fetch_one(&pool)
                .await?;
            assert_eq!(
                present.as_deref(),
                Some(table),
                "{table} must exist after 0017"
            );
        }

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
              WHERE schemaname = 'ops' AND indexname LIKE 'ops_%' ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            indexes,
            vec![
                "ops_checkpoints_updated",
                "ops_outbox_claim",
                "ops_outbox_cleanup",
                "ops_outbox_lease_expiry",
                "ops_outbox_topic_status",
                "ops_stream_events_stream_seq",
                "ops_stream_events_watermark",
                "ops_tasks_claim",
                "ops_tasks_due",
                "ops_tasks_lease_expiry",
            ]
        );

        // 0017 is additive: existing idempotency and legacy job rows survive.
        let idempotency: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM app.idempotency_keys WHERE key = 'legacy-key-0017'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(idempotency, 1);
        let legacy_job: i64 =
            sqlx::query_scalar("SELECT count(*) FROM delivery.jobs WHERE job_id = $1")
                .bind(job_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(legacy_job, 1);

        // Bounds and lease/status consistency are enforced by the schema.
        let oversized = sqlx::query(
            "INSERT INTO ops.tasks (kind, payload) \
             VALUES ('bounds', jsonb_build_object('blob', repeat('x', 70000)))",
        )
        .execute(&pool)
        .await
        .is_err();
        assert!(oversized, "oversized task payload must be rejected");
        let inconsistent = sqlx::query(
            "INSERT INTO ops.outbox (topic, payload, status) \
             VALUES ('t', '{}'::jsonb, 'claimed')",
        )
        .execute(&pool)
        .await
        .is_err();
        assert!(
            inconsistent,
            "claimed rows without lease fields must be rejected"
        );
        sqlx::query(
            "INSERT INTO ops.outbox (topic, payload, dedupe_key) \
             VALUES ('topic', '{}'::jsonb, 'dedupe')",
        )
        .execute(&pool)
        .await?;
        let duplicate = sqlx::query(
            "INSERT INTO ops.outbox (topic, payload, dedupe_key) \
             VALUES ('topic', '{}'::jsonb, 'dedupe')",
        )
        .execute(&pool)
        .await
        .is_err();
        assert!(duplicate, "duplicate (topic, dedupe_key) must be rejected");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0018_adds_entity_search_indexes_and_backfills_derived_tables() -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0018 = chain
            .iter()
            .position(|migration| migration.version == 18)
            .ok_or("migration 18 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0018]).await?;

        let before: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('identity.profile_attributes')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(before, None, "derived table must not exist before 0018");

        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes, tags) VALUES \
             ('usr_upgrade_search', $1::jsonb, ARRAY['vip', 'vip', 'beta'])",
        )
        .bind(r#"{"plan":"enterprise","nested":{"tier":"gold"},"blank":"","missing":null,"score":42,"flag":true}"#)
        .execute(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![18, 19, 20, 21, 22, 23, 24, 25, 26, 27]);

        for table in [
            "identity.profile_attributes",
            "identity.profile_tags",
        ] {
            let present: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
                .bind(table)
                .fetch_one(&pool)
                .await?;
            assert_eq!(present.as_deref(), Some(table), "{table} must exist after 0018");
        }
        let trigger: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'identity' AND c.relname = 'profiles' \
               AND t.tgname = 'profiles_sync_search_index' AND NOT t.tgisinternal",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(trigger, 1);
        let function: Option<String> = sqlx::query_scalar(
            "SELECT to_regprocedure('identity.profiles_sync_search_index()')::text",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            function.as_deref(),
            Some("identity.profiles_sync_search_index()")
        );

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
             WHERE schemaname = 'identity' \
               AND indexname IN ('profile_attributes_lookup_idx', \
                                 'profiles_directory_order_idx', \
                                 'identifiers_value_user_idx') \
             ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            indexes,
            vec![
                "identifiers_value_user_idx",
                "profile_attributes_lookup_idx",
                "profiles_directory_order_idx",
            ]
        );

        let extension: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm')",
        )
        .fetch_one(&pool)
        .await?;
        assert!(!extension, "0018 must not install pg_trgm");
        let trigram_indexes: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_indexes \
             WHERE schemaname = 'identity' AND indexname LIKE '%trgm%'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(trigram_indexes, 0, "no trigram indexes without extension");

        let attributes: Vec<(String, String)> = sqlx::query_as(
            "SELECT attr_key, attr_value FROM identity.profile_attributes \
             WHERE user_id = 'usr_upgrade_search' ORDER BY attr_key",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            attributes,
            vec![
                ("blank".to_string(), String::new()),
                ("flag".to_string(), "true".to_string()),
                ("nested".to_string(), "{\"tier\": \"gold\"}".to_string()),
                ("plan".to_string(), "enterprise".to_string()),
                ("score".to_string(), "42".to_string()),
            ]
        );
        let tags: Vec<String> = sqlx::query_scalar(
            "SELECT tag FROM identity.profile_tags \
             WHERE user_id = 'usr_upgrade_search' ORDER BY tag",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(tags, vec!["beta".to_string(), "vip".to_string()]);

        let canonical: (String, Vec<String>) = sqlx::query_as(
            "SELECT attributes->>'plan', tags FROM identity.profiles \
             WHERE user_id = 'usr_upgrade_search'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(canonical.0, "enterprise");
        assert_eq!(canonical.1, vec!["vip".to_string(), "vip".to_string(), "beta".to_string()]);

        // Trigger sync after upgrade: insert, update and delete propagate.
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes, tags) VALUES \
             ('usr_trigger_search', $1::jsonb, ARRAY['gamma'])",
        )
        .bind(r#"{"plan":"pro"}"#)
        .execute(&pool)
        .await?;
        sqlx::query(
            "UPDATE identity.profiles SET attributes = $1::jsonb, tags = ARRAY['delta', 'delta'] \
             WHERE user_id = 'usr_trigger_search'",
        )
        .bind(r#"{"plan":"free"}"#)
        .execute(&pool)
        .await?;
        let updated: Vec<(String, String)> = sqlx::query_as(
            "SELECT attr_key, attr_value FROM identity.profile_attributes \
             WHERE user_id = 'usr_trigger_search'",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(updated, vec![("plan".to_string(), "free".to_string())]);
        let updated_tags: Vec<String> = sqlx::query_scalar(
            "SELECT tag FROM identity.profile_tags WHERE user_id = 'usr_trigger_search'",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(updated_tags, vec!["delta".to_string()]);
        sqlx::query("DELETE FROM identity.profiles WHERE user_id = 'usr_trigger_search'")
            .execute(&pool)
            .await?;
        let left: i64 = sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM identity.profile_attributes WHERE user_id = 'usr_trigger_search') \
                  + (SELECT count(*) FROM identity.profile_tags WHERE user_id = 'usr_trigger_search')",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(left, 0);

        // Rerunning 0018/0019 after a ledger rollback is idempotent and preserves rows.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 18")
            .execute(&pool)
            .await?;
        let rerun = MigrationRunner::migrate(&pool).await?;
        assert_eq!(rerun.applied_now, vec![18, 19, 20, 21, 22, 23, 24, 25, 26, 27]);
        let attribute_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.profile_attributes WHERE user_id = 'usr_upgrade_search'",
        )
        .fetch_one(&pool)
        .await?;
        let tag_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.profile_tags WHERE user_id = 'usr_upgrade_search'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!((attribute_rows, tag_rows), (5, 2));
        let trigger_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'identity' AND c.relname = 'profiles' \
               AND t.tgname = 'profiles_sync_search_index' AND NOT t.tgisinternal",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(trigger_count, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0018_creates_optional_trigram_indexes_only_when_extension_preexists(
) -> TestResult {
    exercise(|pool| async move {
        sqlx::query("CREATE EXTENSION pg_trgm")
            .execute(&pool)
            .await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        let index_defs: Vec<(String, String)> = sqlx::query_as(
            "SELECT indexname, indexdef FROM pg_indexes \
             WHERE schemaname = 'identity' AND indexname LIKE '%trgm%' ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        let names: Vec<&str> = index_defs.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "profile_tags_tag_trgm_idx",
                "profiles_attributes_trgm_idx",
                "profiles_user_id_trgm_idx",
            ]
        );
        assert!(
            index_defs
                .iter()
                .all(|(_, def)| def.contains("gin_trgm_ops")),
            "optional indexes must use pg_trgm GIN opclasses: {index_defs:?}"
        );
        let default_indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
             WHERE schemaname = 'identity' \
               AND indexname IN ('profile_attributes_lookup_idx', \
                                 'profiles_directory_order_idx', \
                                 'identifiers_value_user_idx') \
             ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            default_indexes,
            vec![
                "identifiers_value_user_idx",
                "profile_attributes_lookup_idx",
                "profiles_directory_order_idx",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0019_adds_commit_order_checkpoint_protocol_and_preserves_durable_runtime(
) -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0019 = chain
            .iter()
            .position(|migration| migration.version == 19)
            .ok_or("migration 19 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0019]).await?;

        for table in ["ops.checkpoints", "ops.stream_events"] {
            let present: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
                .bind(table)
                .fetch_one(&pool)
                .await?;
            assert_eq!(present, None, "{table} must not exist before 0019");
        }

        sqlx::query(
            "INSERT INTO ops.tasks (kind, payload) VALUES ('legacy-0019', '{\"v\":1}'::jsonb)",
        )
        .execute(&pool)
        .await?;
        sqlx::query("INSERT INTO ops.outbox (topic, payload) VALUES ('legacy-0019', '{}'::jsonb)")
            .execute(&pool)
            .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![19, 20, 21, 22, 23, 24, 25, 26, 27]);

        let checkpoint_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'ops' AND table_name = 'checkpoints' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            checkpoint_columns,
            vec![
                "stream",
                "horizon_xmin",
                "generation",
                "metadata",
                "updated_at"
            ],
            "checkpoints must persist a snapshot-horizon watermark, never a bare sequence cursor"
        );
        let event_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'ops' AND table_name = 'stream_events' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            event_columns,
            vec![
                "seq",
                "stream",
                "event_key",
                "payload",
                "producer_xid",
                "created_at"
            ]
        );

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
              WHERE schemaname = 'ops' AND indexname LIKE 'ops_%' ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            indexes,
            vec![
                "ops_checkpoints_updated",
                "ops_outbox_claim",
                "ops_outbox_cleanup",
                "ops_outbox_lease_expiry",
                "ops_outbox_topic_status",
                "ops_stream_events_stream_seq",
                "ops_stream_events_watermark",
                "ops_tasks_claim",
                "ops_tasks_due",
                "ops_tasks_lease_expiry",
            ]
        );

        // 0019 is additive: durable runtime rows survive.
        let task_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.tasks WHERE kind = 'legacy-0019'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(task_count, 1);
        let outbox_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'legacy-0019'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(outbox_count, 1);

        // producer_xid defaults to the inserting transaction's xid, so all rows
        // produced in one transaction share a commit-order watermark.
        let mut tx = pool.begin().await?;
        let xid: i64 = sqlx::query_scalar("SELECT txid_current()")
            .fetch_one(&mut *tx)
            .await?;
        let inserted: (i64, i64) = sqlx::query_as(
            "INSERT INTO ops.stream_events (stream, event_key, payload) \
             VALUES ('s1', 'k1', '{}'::jsonb) RETURNING seq, producer_xid",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(
            inserted.1, xid,
            "producer_xid must default to txid_current()"
        );
        tx.commit().await?;
        let duplicate = sqlx::query(
            "INSERT INTO ops.stream_events (stream, event_key, payload) \
             VALUES ('s1', 'k1', '{}'::jsonb)",
        )
        .execute(&pool)
        .await
        .is_err();
        assert!(duplicate, "duplicate (stream, event_key) must be rejected");

        // Bounds and shape are enforced by the schema.
        for invalid in [
            "INSERT INTO ops.checkpoints (stream, horizon_xmin) VALUES ('bad', -1)",
            "INSERT INTO ops.checkpoints (stream, generation) VALUES ('bad', -1)",
            "INSERT INTO ops.checkpoints (stream) VALUES ('')",
            "INSERT INTO ops.checkpoints (stream, metadata) VALUES ('bad', '[]'::jsonb)",
            "INSERT INTO ops.checkpoints (stream, metadata) VALUES \
                ('bad', jsonb_build_object('blob', repeat('x', 70000)))",
            "INSERT INTO ops.stream_events (stream, event_key) VALUES ('', 'k')",
            "INSERT INTO ops.stream_events (stream, event_key) VALUES ('s', '')",
            "INSERT INTO ops.stream_events (stream, event_key, payload) VALUES \
                ('s', 'k', jsonb_build_object('blob', repeat('x', 70000)))",
        ] {
            let rejected = sqlx::query(invalid).execute(&pool).await.is_err();
            assert!(rejected, "invalid 0019 row must be rejected: {invalid}");
        }

        // Re-running 0019 (after a ledger-row delete) is idempotent and keeps data.
        sqlx::query(
            "INSERT INTO ops.checkpoints (stream, horizon_xmin, generation, metadata) \
             VALUES ('s1', 5, 2, '{\"consumer\":\"test\"}'::jsonb)",
        )
        .execute(&pool)
        .await?;
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 19")
            .execute(&pool)
            .await?;
        let reapplied = MigrationRunner::migrate(&pool).await?;
        assert_eq!(reapplied.applied_now, vec![19, 20, 21, 22, 23, 24, 25, 26, 27]);
        let preserved: (i64, i64) = sqlx::query_as(
            "SELECT horizon_xmin, generation FROM ops.checkpoints WHERE stream = 's1'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved, (5, 2));
        let events: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.stream_events WHERE stream = 's1'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(events, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0020_adds_block_manifest_and_preserves_existing_data() -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0020 = chain
            .iter()
            .position(|migration| migration.version == 20)
            .ok_or("migration 20 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0020]).await?;

        for table in ["events.event_blocks", "events.block_manifest"] {
            let present: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
                .bind(table)
                .fetch_one(&pool)
                .await?;
            assert_eq!(present, None, "{table} must not exist before 0020");
        }

        let existing_event = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES (now(), $1, 'usr_fmt003', 'page_viewed')",
        )
        .bind(existing_event)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO ops.checkpoints (stream, horizon_xmin, generation) \
             VALUES ('fmt003-legacy', 7, 3)",
        )
        .execute(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![20, 21, 22, 23, 24, 25, 26, 27]);

        let block_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'events' AND table_name = 'event_blocks' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            block_columns,
            vec![
                "block_id",
                "format_version",
                "writer_version",
                "schema_fingerprint",
                "promoted_version",
                "level",
                "window_start",
                "window_end",
                "row_count",
                "uncompressed_bytes",
                "compressed_bytes",
                "codec",
                "checksum_sha256",
                "stats",
                "generation",
                "state",
                "superseded_by",
                "data",
                "created_at",
                "ready_at",
            ]
        );
        let manifest_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'events' AND table_name = 'block_manifest' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            manifest_columns,
            vec![
                "manifest_id",
                "scope",
                "epoch",
                "window_start",
                "window_end",
                "visible_blocks",
                "cutoff",
                "notes",
                "created_at",
            ]
        );

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
              WHERE schemaname = 'events' \
                AND tablename IN ('event_blocks', 'block_manifest') \
              ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            indexes,
            vec![
                "block_manifest_pkey",
                "block_manifest_scope_epoch_key",
                "event_blocks_pkey",
                "events_block_manifest_visible_blocks",
                "events_block_manifest_window",
                "events_event_blocks_ready_window",
                "events_event_blocks_state_created",
                "events_event_blocks_superseded_by",
            ]
        );

        let self_fk: Vec<(String, String)> = sqlx::query_as(
            "SELECT conname, pg_get_constraintdef(con.oid) \
               FROM pg_constraint con \
              WHERE con.conrelid = 'events.event_blocks'::regclass \
                AND con.contype = 'f' \
              ORDER BY conname",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(self_fk.len(), 1);
        assert!(
            self_fk[0].1.contains("REFERENCES events.event_blocks(block_id)"),
            "superseded_by must self-reference event_blocks: {self_fk:?}"
        );

        let comments: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_description d \
               JOIN pg_class c ON c.oid = d.objoid \
               JOIN pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = 'events' \
                AND c.relname IN ('event_blocks', 'block_manifest') \
                AND d.objsubid = 0",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(comments, 2, "both block tables must be commented");

        // Pre-existing 0019 data survives the additive migration.
        let preserved_event: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE event_id = $1 AND user_id = 'usr_fmt003'",
        )
        .bind(existing_event)
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved_event, 1);
        let preserved_checkpoint: (i64, i64) = sqlx::query_as(
            "SELECT horizon_xmin, generation FROM ops.checkpoints WHERE stream = 'fmt003-legacy'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved_checkpoint, (7, 3));

        let window_start = sqlx::types::chrono::DateTime::parse_from_rfc3339(
            "2026-12-31T00:00:00Z",
        )?
        .with_timezone(&sqlx::types::chrono::Utc);
        let window_end = sqlx::types::chrono::DateTime::parse_from_rfc3339(
            "2026-12-31T01:00:00Z",
        )?
        .with_timezone(&sqlx::types::chrono::Utc);
        let block_id = Uuid::now_v7();
        let fingerprint = vec![3u8; 32];
        let checksum = vec![4u8; 32];
        let inserted: (
            String,
            Option<sqlx::types::chrono::DateTime<sqlx::types::chrono::Utc>>,
            i16,
            i32,
            i16,
            String,
        ) =
            sqlx::query_as(
                "INSERT INTO events.event_blocks \
                    (block_id, writer_version, schema_fingerprint, window_start, window_end, \
                     row_count, uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
                 VALUES ($1, '0.1.0', $2, $3, $4, 2, 64, 8, 'parquet', $5, $6) \
                 RETURNING state, ready_at, format_version, promoted_version, level, stats::text",
            )
            .bind(block_id)
            .bind(&fingerprint)
            .bind(window_start)
            .bind(window_end)
            .bind(&checksum)
            .bind(b"payloa\0\0".as_slice())
            .fetch_one(&pool)
            .await?;
        assert_eq!(inserted.0, "building");
        assert_eq!(inserted.1, None);
        assert_eq!(inserted.2, 1);
        assert_eq!(inserted.3, 0);
        assert_eq!(inserted.4, 0);
        assert_eq!(inserted.5, "{}");

        let manifest: (
            i64,
            Vec<Uuid>,
            sqlx::types::chrono::DateTime<sqlx::types::chrono::Utc>,
            String,
        ) = sqlx::query_as(
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff) \
             VALUES ('dataset', 1, $1, $2, $3, $2) \
             RETURNING manifest_id, visible_blocks, cutoff, notes::text",
        )
        .bind(window_start)
        .bind(window_end)
        .bind(vec![block_id])
        .fetch_one(&pool)
        .await?;
        assert!(manifest.0 > 0);
        assert_eq!(manifest.1, vec![block_id]);
        assert_eq!(manifest.2, window_end);
        assert_eq!(manifest.3, "{}");

        // Shape, checksum, size, state and manifest guards are enforced by the schema.
        let invalid_blocks = [
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
             VALUES ('', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 8, 'parquet', repeat('b', 32)::bytea, '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
             VALUES ('0.1.0', repeat('a', 31)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 8, 'parquet', repeat('b', 32)::bytea, '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 8, 'parquet', repeat('b', 31)::bytea, '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now(), \
                     1, 0, 8, 'parquet', repeat('b', 32)::bytea, '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     0, 0, 8, 'parquet', repeat('b', 32)::bytea, '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 268435457, 'parquet', repeat('b', 32)::bytea, ''::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, stats, data) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 8, 'parquet', repeat('b', 32)::bytea, '[]'::jsonb, '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, state, data) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 8, 'parquet', repeat('b', 32)::bytea, 'bogus', '12345678'::bytea)",
            "INSERT INTO events.event_blocks \
                (writer_version, schema_fingerprint, window_start, window_end, row_count, \
                 uncompressed_bytes, compressed_bytes, codec, checksum_sha256, data, superseded_by) \
             VALUES ('0.1.0', repeat('a', 32)::bytea, now(), now() + interval '1 hour', \
                     1, 0, 8, 'parquet', repeat('b', 32)::bytea, '12345678'::bytea, \
                     '00000000-0000-0000-0000-000000000001')",
        ];
        for sql in invalid_blocks {
            let rejected = sqlx::query(sql).execute(&pool).await.is_err();
            assert!(rejected, "invalid event_blocks row must be rejected: {sql}");
        }
        let self_supersede = sqlx::query(
            "UPDATE events.event_blocks SET superseded_by = block_id WHERE block_id = $1",
        )
        .bind(block_id)
        .execute(&pool)
        .await;
        assert!(self_supersede.is_err(), "block cannot supersede itself");

        let invalid_manifests = [
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff) \
             VALUES ('', 2, now(), now() + interval '1 hour', '{}', now())",
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff) \
             VALUES ('dataset', 0, now(), now() + interval '1 hour', '{}', now())",
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff) \
             VALUES ('dataset', 2, now(), now() + interval '1 hour', '{}', now() - interval '1 hour')",
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff, notes) \
             VALUES ('dataset', 2, now(), now() + interval '1 hour', '{}', now(), '[]'::jsonb)",
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff) \
             VALUES ('dataset', 1, now(), now() + interval '1 hour', '{}', now())",
            "INSERT INTO events.block_manifest \
                (scope, epoch, window_start, window_end, visible_blocks, cutoff) \
             VALUES ('dataset', 2, now(), now() + interval '1 hour', \
                     array_fill('00000000-0000-0000-0000-000000000000'::uuid, ARRAY[4097]), now())",
        ];
        for sql in invalid_manifests {
            let rejected = sqlx::query(sql).execute(&pool).await.is_err();
            assert!(rejected, "invalid block_manifest row must be rejected: {sql}");
        }

        // Re-running 0020/0021 after a ledger rollback is idempotent and preserves rows.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 20")
            .execute(&pool)
            .await?;
        let reapplied = MigrationRunner::migrate(&pool).await?;
        assert_eq!(reapplied.applied_now, vec![20, 21, 22, 23, 24, 25, 26, 27]);
        let block_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.event_blocks WHERE block_id = $1")
                .bind(block_id)
                .fetch_one(&pool)
                .await?;
        let manifest_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.block_manifest WHERE scope = 'dataset'")
                .fetch_one(&pool)
                .await?;
        assert_eq!((block_count, manifest_count), (1, 1));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0021_adds_promoted_property_registry_and_preserves_existing_state() -> TestResult
{
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0021 = chain
            .iter()
            .position(|migration| migration.version == 21)
            .ok_or("migration 21 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0021]).await?;

        let before: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('events.promoted_properties')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(before, None, "registry table must not exist before 0021");

        sqlx::query(
            "INSERT INTO events.event_schemas (event_type, version, json_schema) \
             VALUES ('legacy_promoted_event', 1, '{}'::jsonb)",
        )
        .execute(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![21, 22, 23, 24, 25, 26, 27]);

        let columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'events' AND table_name = 'promoted_properties' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            columns,
            vec![
                "column_name",
                "event_type",
                "property_path",
                "data_type",
                "version",
                "position",
                "active",
                "created_at",
                "updated_at",
            ]
        );

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
              WHERE schemaname = 'events' AND tablename = 'promoted_properties' \
              ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        assert!(
            indexes
                .iter()
                .any(|name| name == "promoted_properties_resolve_idx"),
            "resolve index missing: {indexes:?}"
        );
        assert!(
            indexes.iter().any(|name| name.ends_with("_pkey")),
            "primary key missing: {indexes:?}"
        );

        let comment: Option<String> =
            sqlx::query_scalar("SELECT obj_description('events.promoted_properties'::regclass)")
                .fetch_one(&pool)
                .await?;
        assert!(
            comment
                .as_deref()
                .is_some_and(|text| text.contains("FMT-004")),
            "registry table comment missing: {comment:?}"
        );

        // Valid rows: wildcard and event-specific definitions with defaults.
        sqlx::query(
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, version, position) \
             VALUES ('promoted_plan', '*', ARRAY['plan'], 'utf8', 1, 0)",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, version, position, active) \
             VALUES ('promoted_amount', 'order_completed', ARRAY['order', 'amount'], \
                     'int64', 2, 1, true)",
        )
        .execute(&pool)
        .await?;
        let stored: (String, String, Vec<String>, String, i32, i32, bool) = sqlx::query_as(
            "SELECT column_name, event_type, property_path, data_type, version, position, active \
             FROM events.promoted_properties WHERE column_name = 'promoted_amount'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            stored,
            (
                "promoted_amount".to_string(),
                "order_completed".to_string(),
                vec!["order".to_string(), "amount".to_string()],
                "int64".to_string(),
                2,
                1,
                true,
            )
        );

        // Unique column names and unique (event_type, property_path).
        for duplicate in [
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_plan', 'page_view', ARRAY['other'], 'utf8')",
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_plan_2', '*', ARRAY['plan'], 'utf8')",
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_amount_2', 'order_completed', ARRAY['order', 'amount'], 'int64')",
        ] {
            let rejected = sqlx::query(duplicate).execute(&pool).await.is_err();
            assert!(rejected, "duplicate must be rejected: {duplicate}");
        }

        let too_deep = format!(
            "ARRAY[{}]",
            (0..9)
                .map(|index| format!("'s{index}'"))
                .collect::<Vec<_>>()
                .join(",")
        );
        let too_wide = format!(
            "ARRAY[{}]",
            (0..5)
                .map(|_| format!("'{}'", "a".repeat(120)))
                .collect::<Vec<_>>()
                .join(",")
        );
        let long_name = format!("promoted_{}", "x".repeat(100));
        let long_event_type = "a".repeat(101);
        let invalid_rows = vec![
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('plan', '*', ARRAY['plan'], 'utf8')"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_', '*', ARRAY['plan'], 'utf8')"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_Plan', '*', ARRAY['plan'], 'utf8')"
                .to_string(),
            format!(
                "INSERT INTO events.promoted_properties \
                   (column_name, event_type, property_path, data_type) \
                 VALUES ('{long_name}', '*', ARRAY['plan'], 'utf8')"
            ),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_empty_type', '', ARRAY['plan'], 'utf8')"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_bad_type', 'OrderCompleted', ARRAY['plan'], 'utf8')"
                .to_string(),
            format!(
                "INSERT INTO events.promoted_properties \
                   (column_name, event_type, property_path, data_type) \
                 VALUES ('promoted_long_type', '{long_event_type}', ARRAY['plan'], 'utf8')"
            ),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_empty_path', '*', '{}'::text[], 'utf8')"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_blank_segment', '*', ARRAY[''], 'utf8')"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_null_segment', '*', ARRAY[NULL]::text[], 'utf8')"
                .to_string(),
            format!(
                "INSERT INTO events.promoted_properties \
                   (column_name, event_type, property_path, data_type) \
                 VALUES ('promoted_deep_path', '*', {too_deep}, 'utf8')"
            ),
            format!(
                "INSERT INTO events.promoted_properties \
                   (column_name, event_type, property_path, data_type) \
                 VALUES ('promoted_wide_path', '*', {too_wide}, 'utf8')"
            ),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type) \
             VALUES ('promoted_bad_datatype', '*', ARRAY['x'], 'string')"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, version) \
             VALUES ('promoted_zero_version', '*', ARRAY['x'], 'utf8', 0)"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, version) \
             VALUES ('promoted_big_version', '*', ARRAY['x'], 'utf8', 1000001)"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, position) \
             VALUES ('promoted_negative_position', '*', ARRAY['x'], 'utf8', 1, -1)"
                .to_string(),
            "INSERT INTO events.promoted_properties \
               (column_name, event_type, property_path, data_type, position) \
             VALUES ('promoted_big_position', '*', ARRAY['x'], 'utf8', 1, 1024)"
                .to_string(),
        ];
        for invalid in invalid_rows {
            let rejected = sqlx::query(&invalid).execute(&pool).await.is_err();
            assert!(rejected, "invalid 0021 row must be rejected: {invalid}");
        }

        // 0021 is additive: existing event schema rows survive.
        let preserved_schemas: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.event_schemas \
             WHERE event_type = 'legacy_promoted_event' AND version = 1",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved_schemas, 1);

        // Re-running 0021/0022/0023 after a ledger rollback is idempotent and keeps rows.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 21")
            .execute(&pool)
            .await?;
        let reapplied = MigrationRunner::migrate(&pool).await?;
        assert_eq!(reapplied.applied_now, vec![21, 22, 23, 24, 25, 26, 27]);
        let registry_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.promoted_properties")
                .fetch_one(&pool)
                .await?;
        assert_eq!(registry_rows, 2);
        let preserved_plan: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.promoted_properties \
             WHERE column_name = 'promoted_plan'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved_plan, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0022_adds_segment_planner_mode_and_preserves_existing_state() -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0022 = chain
            .iter()
            .position(|migration| migration.version == 22)
            .ok_or("migration 22 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0022]).await?;

        let before: Option<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = 'segments' AND table_name = 'segment_defs' \
               AND column_name = 'planner_mode'",
        )
        .fetch_optional(&pool)
        .await?;
        assert_eq!(before, None, "planner_mode must not exist before 0022");

        let existing_id: Uuid = sqlx::query_scalar(
            r#"INSERT INTO segments.segment_defs (name, kind, rule)
             VALUES ('legacy planner segment', 'dynamic',
                     '{"type":"attribute","attribute":"plan","op":"eq","value":"pro"}'::jsonb)
             RETURNING segment_id"#,
        )
        .fetch_one(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![22, 23, 24, 25, 26, 27]);

        let meta: (String, String, Option<String>) = sqlx::query_as(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns \
             WHERE table_schema = 'segments' AND table_name = 'segment_defs' \
               AND column_name = 'planner_mode'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(meta.0, "text");
        assert_eq!(meta.1, "NO");
        assert!(
            meta.2
                .as_deref()
                .is_some_and(|default| default.contains("inherit")),
            "planner_mode default missing: {meta:?}"
        );

        let (planner_mode, attribute, rule_version): (String, String, i32) = sqlx::query_as(
            "SELECT planner_mode, rule->>'attribute', rule_version \
             FROM segments.segment_defs WHERE segment_id = $1",
        )
        .bind(existing_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(planner_mode, "inherit");
        assert_eq!(attribute, "plan");
        assert_eq!(rule_version, 1);

        let convalidated: Option<bool> = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint \
             WHERE conrelid = 'segments.segment_defs'::regclass \
               AND conname = 'segment_defs_planner_mode_check'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(convalidated, Some(true));
        for mode in ["legacy", "planned", "inherit"] {
            sqlx::query("UPDATE segments.segment_defs SET planner_mode = $2 WHERE segment_id = $1")
                .bind(existing_id)
                .bind(mode)
                .execute(&pool)
                .await?;
        }
        let rejected = sqlx::query(
            "UPDATE segments.segment_defs SET planner_mode = 'bogus' WHERE segment_id = $1",
        )
        .bind(existing_id)
        .execute(&pool)
        .await
        .is_err();
        assert!(rejected, "invalid planner_mode must be rejected");
        let rejected_insert = sqlx::query(
            "INSERT INTO segments.segment_defs (name, kind, planner_mode) \
             VALUES ('bad planner', 'dynamic', 'bogus')",
        )
        .execute(&pool)
        .await
        .is_err();
        assert!(
            rejected_insert,
            "invalid planner_mode insert must be rejected"
        );

        sqlx::query(
            "UPDATE segments.segment_defs SET planner_mode = 'planned' WHERE segment_id = $1",
        )
        .bind(existing_id)
        .execute(&pool)
        .await?;

        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 22")
            .execute(&pool)
            .await?;
        let reapplied = MigrationRunner::migrate(&pool).await?;
        assert_eq!(reapplied.applied_now, vec![22, 23, 24, 25, 26, 27]);
        let preserved: String = sqlx::query_scalar(
            "SELECT planner_mode FROM segments.segment_defs WHERE segment_id = $1",
        )
        .bind(existing_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved, "planned");
        let constraints: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_constraint \
             WHERE conrelid = 'segments.segment_defs'::regclass \
               AND conname = 'segment_defs_planner_mode_check'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(constraints, 1);
        let rejected_again = sqlx::query(
            "UPDATE segments.segment_defs SET planner_mode = 'bogus' WHERE segment_id = $1",
        )
        .bind(existing_id)
        .execute(&pool)
        .await
        .is_err();
        assert!(rejected_again, "constraint must remain active after rerun");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0023_adds_workflow_runtime_and_preserves_existing_state() -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0023 = chain
            .iter()
            .position(|migration| migration.version == 23)
            .ok_or("migration 23 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0023]).await?;

        let before: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('workflow.definitions')::text")
                .fetch_one(&pool)
                .await?;
        assert_eq!(before, None, "workflow tables must not exist before 0023");

        sqlx::query(
            "INSERT INTO ops.outbox (topic, payload, dedupe_key) \
             VALUES ('legacy.wf001', '{\"kept\":true}'::jsonb, 'wf001-legacy')",
        )
        .execute(&pool)
        .await?;
        let legacy_journey_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_defs")
                .fetch_one(&pool)
                .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![23, 24, 25, 26, 27]);

        for table in [
            "definitions",
            "definition_revisions",
            "runs",
            "history_events",
            "signals",
        ] {
            let exists: Option<String> =
                sqlx::query_scalar("SELECT to_regclass(format('workflow.%I', $1))::text")
                    .bind(table)
                    .fetch_one(&pool)
                    .await?;
            assert!(exists.is_some(), "workflow.{table} must exist");
        }

        let preserved: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox \
             WHERE topic = 'legacy.wf001' AND dedupe_key = 'wf001-legacy' \
               AND (payload->>'kept')::boolean",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved, 1);
        let journey_rows_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_defs")
                .fetch_one(&pool)
                .await?;
        assert_eq!(journey_rows_after, legacy_journey_rows);

        let definition_id = Uuid::now_v7();
        let run_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO workflow.definitions (definition_id, kind, name) \
             VALUES ($1, 'generic', 'wf001 definition')",
        )
        .bind(definition_id)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO workflow.definition_revisions \
               (definition_id, revision, kind, spec, checksum) \
             VALUES ($1, 1, 'generic', '{\"schema_version\":1}'::jsonb, repeat('a', 32)::bytea)",
        )
        .bind(definition_id)
        .execute(&pool)
        .await?;
        sqlx::query("UPDATE workflow.definitions SET active_revision = 1 WHERE definition_id = $1")
            .bind(definition_id)
            .execute(&pool)
            .await?;

        // Revisions are immutable and contiguous per definition.
        let mutated = sqlx::query(
            "UPDATE workflow.definition_revisions SET spec = '{}'::jsonb \
             WHERE definition_id = $1 AND revision = 1",
        )
        .bind(definition_id)
        .execute(&pool)
        .await;
        assert!(mutated.is_err(), "definition revisions are immutable");
        let deleted = sqlx::query(
            "DELETE FROM workflow.definition_revisions WHERE definition_id = $1 AND revision = 1",
        )
        .bind(definition_id)
        .execute(&pool)
        .await;
        assert!(deleted.is_err(), "definition revisions are append-only");
        let gap = sqlx::query(
            "INSERT INTO workflow.definition_revisions \
               (definition_id, revision, kind, spec, checksum) \
             VALUES ($1, 3, 'generic', '{}'::jsonb, repeat('b', 32)::bytea)",
        )
        .bind(definition_id)
        .execute(&pool)
        .await;
        assert!(gap.is_err(), "revision numbers must be contiguous");
        let wrong_kind = sqlx::query(
            "INSERT INTO workflow.definition_revisions \
               (definition_id, revision, kind, spec, checksum) \
             VALUES ($1, 2, 'journey', '{}'::jsonb, repeat('b', 32)::bytea)",
        )
        .bind(definition_id)
        .execute(&pool)
        .await;
        assert!(
            wrong_kind.is_err(),
            "revision kind must match definition kind"
        );
        sqlx::query(
            "INSERT INTO workflow.definition_revisions \
               (definition_id, revision, kind, spec, checksum) \
             VALUES ($1, 2, 'generic', '{}'::jsonb, repeat('b', 32)::bytea)",
        )
        .bind(definition_id)
        .execute(&pool)
        .await?;
        let oversized_spec = sqlx::query(
            "INSERT INTO workflow.definition_revisions \
               (definition_id, revision, kind, spec, checksum) \
             VALUES ($1, 3, 'generic', jsonb_build_object('blob', repeat('x', 262145)), \
                     repeat('c', 32)::bytea)",
        )
        .bind(definition_id)
        .execute(&pool)
        .await;
        assert!(
            oversized_spec.is_err(),
            "definition spec size must be bounded"
        );

        // Run pinning, lease consistency, terminal transition and immutability.
        sqlx::query(
            "INSERT INTO workflow.runs (run_id, definition_id, revision, input) \
             VALUES ($1, $2, 1, '{\"customer\":\"c1\"}'::jsonb)",
        )
        .bind(run_id)
        .bind(definition_id)
        .execute(&pool)
        .await?;
        let missing_revision = sqlx::query(
            "INSERT INTO workflow.runs (run_id, definition_id, revision, input) \
             VALUES ($1, $2, 99, '{}'::jsonb)",
        )
        .bind(Uuid::now_v7())
        .bind(definition_id)
        .execute(&pool)
        .await;
        assert!(
            missing_revision.is_err(),
            "runs must pin an existing revision"
        );
        let bad_lease = sqlx::query("UPDATE workflow.runs SET lease_id = $2 WHERE run_id = $1")
            .bind(run_id)
            .bind(Uuid::now_v7())
            .execute(&pool)
            .await;
        assert!(bad_lease.is_err(), "lease id and expiry must be paired");
        let bad_terminal =
            sqlx::query("UPDATE workflow.runs SET status = 'completed' WHERE run_id = $1")
                .bind(run_id)
                .execute(&pool)
                .await;
        assert!(bad_terminal.is_err(), "terminal status requires ended_at");

        // History is contiguous and append-only.
        sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload, command_id) \
             VALUES ($1, 1, 'run_started', '{\"revision\":1}'::jsonb, $2)",
        )
        .bind(run_id)
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await?;
        let history_gap = sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload) \
             VALUES ($1, 3, 'run_completed', '{}'::jsonb)",
        )
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(history_gap.is_err(), "history sequence must be contiguous");
        let history_update = sqlx::query(
            "UPDATE workflow.history_events SET kind = 'run_failed' \
             WHERE run_id = $1 AND seq = 1",
        )
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(history_update.is_err(), "history is append-only");
        let history_delete =
            sqlx::query("DELETE FROM workflow.history_events WHERE run_id = $1 AND seq = 1")
                .bind(run_id)
                .execute(&pool)
                .await;
        assert!(history_delete.is_err(), "history is append-only");
        let history_bad_kind = sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload) \
             VALUES ($1, 2, 'Not A Kind', '{}'::jsonb)",
        )
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(
            history_bad_kind.is_err(),
            "history kind format must be valid"
        );
        let history_too_large = sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload) \
             VALUES ($1, 2, 'node_entered', \
                     jsonb_build_object('blob', repeat('x', 65537)))",
        )
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(
            history_too_large.is_err(),
            "history payload must be bounded"
        );
        sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload) \
             VALUES ($1, 2, 'run_completed', '{}'::jsonb)",
        )
        .bind(run_id)
        .execute(&pool)
        .await?;

        sqlx::query(
            "UPDATE workflow.runs SET status = 'completed', ended_at = now(), \
             end_reason = 'done' WHERE run_id = $1",
        )
        .bind(run_id)
        .execute(&pool)
        .await?;
        let reopen = sqlx::query(
            "UPDATE workflow.runs SET status = 'running', ended_at = NULL WHERE run_id = $1",
        )
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(reopen.is_err(), "terminal runs are immutable");

        // Signals are deduped and require processed_at once resolved.
        sqlx::query(
            "INSERT INTO workflow.signals \
               (signal_id, run_id, signal_name, dedupe_key, payload) \
             VALUES ($1, $2, 'go', 'sig-1', '{\"k\":1}'::jsonb)",
        )
        .bind(Uuid::now_v7())
        .bind(run_id)
        .execute(&pool)
        .await?;
        let duplicate_signal = sqlx::query(
            "INSERT INTO workflow.signals \
               (signal_id, run_id, signal_name, dedupe_key, payload) \
             VALUES ($1, $2, 'go', 'sig-1', '{}'::jsonb)",
        )
        .bind(Uuid::now_v7())
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(duplicate_signal.is_err(), "signal dedupe keys are unique");
        let bad_processed = sqlx::query(
            "INSERT INTO workflow.signals \
               (signal_id, run_id, signal_name, dedupe_key, status) \
             VALUES ($1, $2, 'go', 'sig-2', 'processed')",
        )
        .bind(Uuid::now_v7())
        .bind(run_id)
        .execute(&pool)
        .await;
        assert!(
            bad_processed.is_err(),
            "resolved signals require processed_at"
        );

        // Re-running 0023/0024 after a ledger rollback is idempotent and keeps rows.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 23")
            .execute(&pool)
            .await?;
        let reapplied = MigrationRunner::migrate(&pool).await?;
        assert_eq!(reapplied.applied_now, vec![23, 24, 25, 26, 27]);
        let run_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM workflow.runs WHERE run_id = $1")
                .bind(run_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(run_rows, 1);
        let preserved_again: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE dedupe_key = 'wf001-legacy'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(preserved_again, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn migration_0024_adds_compaction_schema_and_preserves_existing_state() -> TestResult {
    exercise(|pool| async move {
        let chain = migrations();
        let pre_0024 = chain
            .iter()
            .position(|migration| migration.version == 24)
            .ok_or("migration 24 must exist")?;
        migrate_with_chain(&pool, &chain[..pre_0024]).await?;

        for table in ["events.compaction_windows", "ops.compaction_jobs"] {
            let present: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
                .bind(table)
                .fetch_one(&pool)
                .await?;
            assert_eq!(present, None, "{table} must not exist before 0024");
        }
        for column in ["ingest_seq", "compacted_seq", "compacted_at"] {
            let present: Option<String> = sqlx::query_scalar(
                "SELECT column_name FROM information_schema.columns \
                  WHERE table_schema = 'events' AND table_name = 'events' \
                    AND column_name = $1",
            )
            .bind(column)
            .fetch_optional(&pool)
            .await?;
            assert_eq!(present, None, "events.{column} must not exist before 0024");
        }

        let existing_event = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
             VALUES (now(), $1, 'usr_sto003', 'page_viewed')",
        )
        .bind(existing_event)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO ops.checkpoints (stream, horizon_xmin, generation) \
             VALUES ('sto003-legacy', 9, 4)",
        )
        .execute(&pool)
        .await?;

        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.applied_now, vec![24, 25, 26, 27]);

        let event_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'events' AND table_name = 'events' \
                AND column_name IN ('ingest_seq', 'compacted_seq', 'compacted_at') \
              ORDER BY column_name",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            event_columns,
            vec!["compacted_at", "compacted_seq", "ingest_seq"]
        );

        let window_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'events' AND table_name = 'compaction_windows' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            window_columns,
            vec![
                "window_start",
                "window_end",
                "tenant_id",
                "generation",
                "state",
                "visible_manifest_rev",
                "last_sealed_at",
                "last_reseal_at",
                "reseal_count_window",
                "reseal_count_since",
                "sealed_rows",
                "sealed_bytes",
                "fencing_token",
                "updated_at",
            ]
        );

        let job_columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns \
              WHERE table_schema = 'ops' AND table_name = 'compaction_jobs' \
              ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            job_columns,
            vec![
                "job_id",
                "kind",
                "tenant_id",
                "window_start",
                "window_end",
                "level",
                "source_block_ids",
                "status",
                "priority",
                "attempt",
                "max_attempts",
                "lease_id",
                "lease_until",
                "fencing_token",
                "due_at",
                "output_block_id",
                "bytes_read",
                "bytes_written",
                "rows_in",
                "rows_out",
                "wal_bytes",
                "temp_bytes_peak",
                "result",
                "last_error",
                "created_at",
                "updated_at",
            ]
        );

        // Log retirement marker consistency and partial NULL tenant uniqueness.
        assert!(
            sqlx::query("UPDATE events.events SET compacted_seq = 1 WHERE event_id = $1",)
                .bind(existing_event)
                .execute(&pool)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("UPDATE events.events SET compacted_at = now() WHERE event_id = $1",)
                .bind(existing_event)
                .execute(&pool)
                .await
                .is_err()
        );
        assert!(sqlx::query(
            "UPDATE events.events SET compacted_seq = 0, compacted_at = now() WHERE event_id = $1",
        )
        .bind(existing_event)
        .execute(&pool)
        .await
        .is_err());
        sqlx::query(
            "UPDATE events.events SET compacted_seq = 1, compacted_at = now() WHERE event_id = $1",
        )
        .bind(existing_event)
        .execute(&pool)
        .await?;

        sqlx::query(
            "INSERT INTO events.compaction_windows (window_start, window_end, state) \
             VALUES ('2026-01-01T00:00:00Z', '2026-01-01T01:00:00Z', 'sealable')",
        )
        .execute(&pool)
        .await?;
        let duplicate_window = sqlx::query(
            "INSERT INTO events.compaction_windows (window_start, window_end, state) \
             VALUES ('2026-01-01T00:00:00Z', '2026-01-01T01:00:00Z', 'open')",
        )
        .execute(&pool)
        .await;
        assert!(
            duplicate_window.is_err(),
            "NULL tenant window rows must be unique"
        );
        let invalid_window = sqlx::query(
            "INSERT INTO events.compaction_windows \
               (window_start, window_end, state) \
             VALUES ('2026-01-01T02:00:00Z', '2026-01-01T03:00:00Z', 'unknown')",
        )
        .execute(&pool)
        .await;
        assert!(invalid_window.is_err(), "unknown state must be rejected");

        // Job lease consistency and active-job partial uniqueness.
        let lease_id = Uuid::now_v7();
        let job_id = Uuid::now_v7();
        let bad_job = sqlx::query(
            "INSERT INTO ops.compaction_jobs \
               (kind, window_start, window_end, status) \
             VALUES ('seal', '2026-01-01T00:00:00Z', '2026-01-01T01:00:00Z', 'claimed')",
        )
        .execute(&pool)
        .await;
        assert!(
            bad_job.is_err(),
            "active job without lease must be rejected"
        );
        sqlx::query(
            "INSERT INTO ops.compaction_jobs \
               (job_id, kind, window_start, window_end, status, lease_id, lease_until, attempt) \
             VALUES ($1, 'seal', '2026-01-01T00:00:00Z', '2026-01-01T01:00:00Z', \
                     'claimed', $2, clock_timestamp() + interval '5 minutes', 1)",
        )
        .bind(job_id)
        .bind(lease_id)
        .execute(&pool)
        .await?;
        let duplicate_active = sqlx::query(
            "INSERT INTO ops.compaction_jobs \
               (kind, window_start, window_end, status, lease_id, lease_until, attempt) \
             VALUES ('seal', '2026-01-01T00:00:00Z', '2026-01-01T01:00:00Z', \
                     'claimed', $1, clock_timestamp() + interval '5 minutes', 1)",
        )
        .bind(Uuid::now_v7())
        .execute(&pool)
        .await;
        assert!(
            duplicate_active.is_err(),
            "one active job per window/level must be enforced"
        );
        let invalid_kind = sqlx::query(
            "INSERT INTO ops.compaction_jobs \
               (kind, window_start, window_end) \
             VALUES ('unknown', '2026-01-01T02:00:00Z', '2026-01-01T03:00:00Z')",
        )
        .execute(&pool)
        .await;
        assert!(invalid_kind.is_err(), "unknown job kind must be rejected");

        for (lease_id_value, lease_until_value) in [
            (
                format!("'{lease_id}'::uuid"),
                "NULL::timestamptz".to_string(),
            ),
            (
                "NULL::uuid".to_string(),
                "(clock_timestamp() + interval '5 minutes')".to_string(),
            ),
        ] {
            let partial_lease = sqlx::query(&format!(
                "INSERT INTO ops.compaction_jobs \
                   (kind, window_start, window_end, status, lease_id, lease_until) \
                 VALUES ('seal', '2026-01-01T04:00:00Z', '2026-01-01T05:00:00Z', \
                         'pending', {lease_id_value}, {lease_until_value})"
            ))
            .execute(&pool)
            .await;
            assert!(
                partial_lease.is_err(),
                "inactive job with only one lease field must be rejected"
            );
        }

        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes \
              WHERE (schemaname = 'events' AND tablename = 'compaction_windows') \
                 OR (schemaname = 'ops' AND tablename = 'compaction_jobs') \
              ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await?;
        for expected in [
            "compaction_windows_state_due_idx",
            "compaction_jobs_active_uidx",
            "compaction_jobs_claim_idx",
        ] {
            assert!(
                indexes.iter().any(|name| name == expected),
                "{expected} missing: {indexes:?}"
            );
        }

        {
            let parent_def: Option<String> = sqlx::query_scalar(
                "SELECT indexdef FROM pg_indexes \
                  WHERE schemaname = 'events' AND tablename = 'events' \
                    AND indexname = 'events_uncompacted_window_idx'",
            )
            .fetch_optional(&pool)
            .await?;
            let parent_def = parent_def.ok_or("partial unsealed-events index missing")?;
            assert!(
                parent_def.contains("compacted_seq IS NULL") && parent_def.contains("occurred_at"),
                "partial index predicate/key mismatch: {parent_def}"
            );

            let child_defs: Vec<String> = sqlx::query_scalar(
                "SELECT pg_get_indexdef(ci.oid) \
                   FROM pg_class pi \
                   JOIN pg_inherits ih ON ih.inhparent = pi.oid \
                   JOIN pg_class ci ON ci.oid = ih.inhrelid \
                  WHERE pi.oid = 'events.events_uncompacted_window_idx'::regclass",
            )
            .fetch_all(&pool)
            .await?;
            let child_names: Vec<String> = sqlx::query_scalar(
                "SELECT ci.relname \
                   FROM pg_class pi \
                   JOIN pg_inherits ih ON ih.inhparent = pi.oid \
                   JOIN pg_class ci ON ci.oid = ih.inhrelid \
                  WHERE pi.oid = 'events.events_uncompacted_window_idx'::regclass",
            )
            .fetch_all(&pool)
            .await?;
            let partition_count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_inherits ih \
                   JOIN pg_class c ON c.oid = ih.inhrelid \
                  WHERE ih.inhparent = 'events.events'::regclass AND c.relkind = 'r'",
            )
            .fetch_one(&pool)
            .await?;
            assert_eq!(
                child_defs.len() as i64,
                partition_count,
                "every event partition must carry the partial index"
            );
            assert!(!child_defs.is_empty());
            for def in &child_defs {
                assert!(
                    def.contains("compacted_seq IS NULL"),
                    "child index must be partial on unsealed rows: {def}"
                );
            }

            // Planner picks between the partial child indexes and legacy
            // indexes based on realism of stats; with small tables the parent
            // name never appears in EXPLAIN, only the child index name does.
            let mut tx = pool.begin().await?;
            sqlx::query("SET LOCAL enable_seqscan = off")
                .execute(&mut *tx)
                .await?;
            let plan: Vec<String> = sqlx::query_scalar(
                "EXPLAIN SELECT occurred_at FROM events.events \
                  WHERE compacted_seq IS NULL AND occurred_at < now() \
                  ORDER BY occurred_at ASC, event_id ASC LIMIT 1",
            )
            .fetch_all(&mut *tx)
            .await?;
            tx.rollback().await?;
            let plan_text = plan.join("\n");
            assert!(
                child_names.iter().any(|name| plan_text.contains(name)),
                "unsealed-row lookup must use a partial-index child ({child_names:?}): {plan_text}"
            );
            for legacy in [
                "_pkey",
                "events_user_occurred_idx",
                "events_type_user_occurred_idx",
            ] {
                assert!(
                    !plan_text.contains(legacy),
                    "unsealed-row lookup must not use legacy index {legacy}: {plan_text}"
                );
            }
        }
        let cutoff_constraint: String = sqlx::query_scalar(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
              WHERE conrelid = 'events.block_manifest'::regclass \
                AND conname = 'block_manifest_cutoff_end_check'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            cutoff_constraint.contains("cutoff <= window_end"),
            "conservative cutoff may lag window_start but not pass window_end: {cutoff_constraint}"
        );
        let comments: (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT obj_description('events.compaction_windows'::regclass), \
                    obj_description('ops.compaction_jobs'::regclass)",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            comments
                .0
                .as_deref()
                .is_some_and(|text| text.contains("STO-003"))
                && comments
                    .1
                    .as_deref()
                    .is_some_and(|text| text.contains("STO-003")),
            "compaction table comments missing: {comments:?}"
        );

        // 0024 is additive: existing event/checkpoint rows survive.
        let preserved_event: (i64, bool) = sqlx::query_as(
            "SELECT compacted_seq, compacted_at IS NOT NULL FROM events.events WHERE event_id = $1",
        )
        .bind(existing_event)
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved_event, (1, true));
        let preserved_checkpoint: (i64, i64) = sqlx::query_as(
            "SELECT horizon_xmin, generation FROM ops.checkpoints WHERE stream = 'sto003-legacy'",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(preserved_checkpoint, (9, 4));

        // Re-running 0024/0025/0026/0027 after a ledger rollback is idempotent and keeps rows.
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 24")
            .execute(&pool)
            .await?;
        let reapplied = MigrationRunner::migrate(&pool).await?;
        assert_eq!(reapplied.applied_now, vec![24, 25, 26, 27]);
        let windows: i64 = sqlx::query_scalar("SELECT count(*) FROM events.compaction_windows")
            .fetch_one(&pool)
            .await?;
        let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM ops.compaction_jobs")
            .fetch_one(&pool)
            .await?;
        assert_eq!((windows, jobs), (1, 1));
        Ok(())
    })
    .await
}

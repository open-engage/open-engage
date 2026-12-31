use open_engage_migrators::{
    migrations, up, MigrateError, MigrationRunner, MigrationState, UpOutcome,
};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool};
use std::error::Error;
use uuid::Uuid;

type TestResult = std::result::Result<(), Box<dyn Error>>;

const HEAD: i64 = 15;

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

async fn apply_versions(pool: &PgPool, versions: std::ops::RangeInclusive<i64>) -> TestResult {
    for migration in migrations() {
        if versions.contains(&migration.version) {
            sqlx::raw_sql(migration.sql).execute(pool).await?;
        }
    }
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
async fn old_baseline_adoption_matches_fresh_chain_catalog() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        apply_versions(&pool, 1..=1).await?;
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
async fn old_full_adoption_matches_fresh_chain_catalog() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        apply_versions(&pool, 1..=14).await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=14).collect::<Vec<_>>());
        assert_eq!(status.applied_now, vec![HEAD]);
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn partial_legacy_adoption_applies_only_pending_versions_and_matches_fresh() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        apply_versions(&pool, 1..=8).await?;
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
async fn current_ddl_only_adoption_matches_fresh_chain_catalog() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        // Current DDL + framework upgrades had a validated fingerprint check;
        // the target head keeps the documented NOT VALID upgrade constraint.
        MigrationRunner::migrate(&pool).await?;
        sqlx::query(
            "ALTER TABLE events.ingest_dedupe \
             VALIDATE CONSTRAINT ingest_dedupe_content_fingerprint_check",
        )
        .execute(&pool)
        .await?;
        sqlx::query("DROP TABLE app.schema_migrations")
            .execute(&pool)
            .await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=14).collect::<Vec<_>>());
        assert_eq!(status.applied_now, vec![HEAD]);
        assert_catalog_parity(&catalog(&pool).await?, &fresh);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn framework_history_adoption_drops_public_migrations_and_matches_fresh() -> TestResult {
    let fresh = fresh_catalog().await?;
    exercise(|pool| async move {
        MigrationRunner::migrate(&pool).await?;
        sqlx::query(
            "ALTER TABLE events.ingest_dedupe \
             VALIDATE CONSTRAINT ingest_dedupe_content_fingerprint_check",
        )
        .execute(&pool)
        .await?;
        sqlx::query("DROP TABLE app.schema_migrations")
            .execute(&pool)
            .await?;
        sqlx::raw_sql(
            "CREATE TABLE public.migrations (
                id bigserial PRIMARY KEY,
                migration text NOT NULL,
                batch integer NOT NULL
            );
            INSERT INTO public.migrations (migration, batch) VALUES
              ('0001_01_01_000000_create_openengage_schema', 1),
              ('2026_12_28_000001_upgrade_background_workers', 2),
              ('2026_12_28_000002_journey_waiting_sweep_cursor', 3),
              ('2026_12_28_000003_journey_scheduled_fanout', 4),
              ('2026_12_29_000001_dashboard_parity', 5),
              ('2026_12_29_000002_stitch_workflows', 6),
              ('2026_12_29_000003_third_party_connectors', 7),
              ('2026_12_29_000004_audience_lifecycle', 8),
              ('2026_12_29_000005_connector_activation', 9),
              ('2026_12_29_000006_governance_roles', 10),
              ('2026_12_30_000001_ingest_dedupe_fingerprint', 11),
              ('2026_12_30_000002_channel_integrations', 12);",
        )
        .execute(&pool)
        .await?;
        let status = MigrationRunner::migrate(&pool).await?;
        assert_eq!(status.state, MigrationState::Ready { version: HEAD });
        assert_eq!(status.adopted, (1..=14).collect::<Vec<_>>());
        assert_eq!(status.applied_now, vec![HEAD]);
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

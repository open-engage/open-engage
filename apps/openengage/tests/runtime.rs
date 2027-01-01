//! Exercise the shipped migration and HTTP entry points on an isolated database.
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::process::Command;

const LEGACY_BASELINE_DDL: &str =
    include_str!("../../../crates/migrators/tests/fixtures/legacy/baseline_ddl.sql");
const LEGACY_PRE_UPGRADE_DDL: &str =
    include_str!("../../../crates/migrators/tests/fixtures/legacy/pre_upgrade_ddl.sql");
const LEGACY_UPGRADES: &[(i64, &str)] = &[
    (
        2,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/02_journey_webhook.sql"
        ),
    ),
    (
        3,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/03_sweep_cursor.sql"
        ),
    ),
    (
        4,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/04_waiting_sweep_cursor.sql"
        ),
    ),
    (
        5,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/05_scheduled_fanout.sql"
        ),
    ),
    (
        6,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/06_dashboard_parity.sql"
        ),
    ),
    (
        7,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/07_stitch_workflows.sql"
        ),
    ),
    (
        8,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/08_connector_marketplace.sql"
        ),
    ),
    (
        9,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/09_audience_lifecycle.sql"
        ),
    ),
    (
        10,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/10_connector_activation.sql"
        ),
    ),
    (
        11,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/11_governance_roles.sql"
        ),
    ),
    (
        12,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/12_ingest_dedupe_fingerprint.sql"
        ),
    ),
    (
        13,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/13_channel_integrations.sql"
        ),
    ),
    (
        14,
        include_str!(
            "../../../crates/migrators/tests/fixtures/legacy/upgrades/14_event_volume.sql"
        ),
    ),
];

async fn apply_legacy_upgrades(pool: &sqlx::PgPool, from: i64, to: i64) -> anyhow::Result<()> {
    for (version, sql) in LEGACY_UPGRADES {
        if *version >= from && *version <= to {
            sqlx::raw_sql(sql).execute(pool).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn migrated_server_replays_concurrent_writes_and_previews_unsaved_rules() -> anyhow::Result<()>
{
    let db = TestDb::empty().await?;
    let result = exercise(&db).await;
    finish(db, result).await
}

async fn finish<T>(db: TestDb, result: anyhow::Result<T>) -> anyhow::Result<T> {
    match (result, db.teardown().await) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

#[tokio::test]
async fn upgrade_restores_readiness_on_an_older_event_catalogue() -> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        // Frozen pre-MIG-002 schema at the pre-event-volume prefix (version 13).
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL)
            .execute(&db.pool)
            .await?;
        apply_legacy_upgrades(&db.pool, 2, 13).await?;
        anyhow::ensure!(!open_engage_storage::schema_ready(&db.pool).await?);
        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await? == open_engage_migrators::UpOutcome::Applied
        );
        anyhow::ensure!(open_engage_storage::schema_ready(&db.pool).await?);
        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await?
                == open_engage_migrators::UpOutcome::AlreadyApplied
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn dedupe_fingerprint_upgrade_is_additive_and_keeps_legacy_rows() -> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        // Frozen pre-MIG-002 schema at version 11 (before 0012), no runner ledger.
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL)
            .execute(&db.pool)
            .await?;
        apply_legacy_upgrades(&db.pool, 2, 11).await?;
        anyhow::ensure!(
            !open_engage_storage::schema_ready(&db.pool).await?,
            "readiness must require a current migration ledger"
        );

        let legacy_id = uuid::Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.ingest_dedupe (event_id, message_id) \
             VALUES ($1, 'legacy-dedupe-id')",
        )
        .bind(legacy_id)
        .execute(&db.pool)
        .await?;

        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await?
                == open_engage_migrators::UpOutcome::Applied
        );
        anyhow::ensure!(open_engage_storage::schema_ready(&db.pool).await?);
        let legacy: (Option<i16>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT content_version, content_hash FROM events.ingest_dedupe WHERE event_id = $1",
        )
        .bind(legacy_id)
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            legacy == (None, None),
            "legacy dedupe row must survive upgrade without a fingerprint: {legacy:?}"
        );
        let ledger_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM app.schema_migrations")
            .fetch_one(&db.pool)
            .await?;
        anyhow::ensure!(
            ledger_rows == 27,
            "expected twenty-seven ledger rows, got {ledger_rows}"
        );

        let validated: bool = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint \
             WHERE conrelid = 'events.ingest_dedupe'::regclass \
               AND conname = 'ingest_dedupe_content_fingerprint_check'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            !validated,
            "upgrade must add the check NOT VALID to avoid a blocking scan"
        );
        for (version, hash) in [
            (None, Some(vec![1u8; 32])),
            (Some(1i16), None),
            (Some(0i16), Some(vec![1u8; 32])),
            (Some(1i16), Some(vec![1u8; 31])),
        ] {
            let rejected = sqlx::query(
                "INSERT INTO events.ingest_dedupe (event_id, message_id, content_version, content_hash) \
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(uuid::Uuid::now_v7())
            .bind(format!("bad-fp-{:?}-{:?}", version, hash.as_ref().map(Vec::len)))
            .bind(version)
            .bind(hash)
            .execute(&db.pool)
            .await
            .is_err();
            anyhow::ensure!(
                rejected,
                "one-sided/invalid fingerprint must be rejected: version={version:?}"
            );
        }
        let valid_id = uuid::Uuid::now_v7();
        sqlx::query(
            "INSERT INTO events.ingest_dedupe (event_id, message_id, content_version, content_hash) \
             VALUES ($1, 'valid-fp-id', $2, $3)",
        )
        .bind(valid_id)
        .bind(1i16)
        .bind(vec![2u8; 32])
        .execute(&db.pool)
        .await?;
        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await?
                == open_engage_migrators::UpOutcome::AlreadyApplied
        );
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe")
            .fetch_one(&db.pool)
            .await?;
        anyhow::ensure!(rows == 2, "repeated upgrade must not drop rows: {rows}");
        sqlx::query(
            "ALTER TABLE events.ingest_dedupe \
             VALIDATE CONSTRAINT ingest_dedupe_content_fingerprint_check",
        )
        .execute(&db.pool)
        .await?;
        let validated: bool = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint \
             WHERE conrelid = 'events.ingest_dedupe'::regclass \
               AND conname = 'ingest_dedupe_content_fingerprint_check'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(validated, "legacy NULL rows must pass explicit validation");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn cli_migrate_upgrades_existing_domain_schema_without_migration_rows() -> anyhow::Result<()>
{
    let db = TestDb::empty().await?;
    let result = async {
        // Frozen original baseline DDL (version 1) with no runner ledger.
        sqlx::raw_sql(LEGACY_BASELINE_DDL).execute(&db.pool).await?;
        let origin = "http://127.0.0.1:1";
        let status = command(&db, origin)
            .args(["migrate", "--force"])
            .status()
            .await?;
        anyhow::ensure!(status.success(), "migrate failed on existing schema");
        anyhow::ensure!(open_engage_storage::schema_ready(&db.pool).await?);
        let recorded: i64 = sqlx::query_scalar("SELECT count(*) FROM app.schema_migrations")
            .fetch_one(&db.pool)
            .await?;
        anyhow::ensure!(
            recorded == 27,
            "expected twenty-seven recorded migrations, got {recorded}"
        );
        let framework: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('public.migrations')::text")
                .fetch_one(&db.pool)
                .await?;
        anyhow::ensure!(
            framework.is_none(),
            "framework table must be absent: {framework:?}"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn governance_roles_upgrade_reaches_legacy_growth_seed_and_keeps_custom_overrides()
-> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        let origin = "http://127.0.0.1:1";
        migrate_app(&db, origin).await?;
        let recorded: i64 = sqlx::query_scalar("SELECT count(*) FROM app.schema_migrations")
            .fetch_one(&db.pool)
            .await?;
        anyhow::ensure!(
            recorded == 27,
            "expected twenty-seven recorded migrations, got {recorded}"
        );

        // Simulate an installation that already recorded migrations 1..10:
        // remove the governance migration and later versions from the ledger.
        let deleted = sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 11")
            .execute(&db.pool)
            .await?;
        anyhow::ensure!(deleted.rows_affected() == 17);

        // Legacy untouched Growth seed plus existing owner-set restrictions on
        // Admin and Member that the current migration must preserve.
        sqlx::query(
            "UPDATE app.role_permissions SET can_read=true, can_author=true, \
             can_import=true, can_dlq_retry=false, can_privacy_erase=false, \
             can_admin=false, version=1, updated_by=NULL WHERE role='growth'",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE app.role_permissions SET can_read=true, can_author=false, \
             can_import=false, can_dlq_retry=false, can_privacy_erase=false, \
             can_admin=false, version=4 WHERE role='admin'",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE app.role_permissions SET can_read=false, can_author=false, \
             can_import=false, can_dlq_retry=false, can_privacy_erase=false, \
             can_admin=false, version=4 WHERE role='member'",
        )
        .execute(&db.pool)
        .await?;

        migrate_app(&db, origin).await?;
        anyhow::ensure!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM app.schema_migrations")
                .fetch_one(&db.pool)
                .await?
                == 25
        );
        let growth: (bool, bool, i32) = sqlx::query_as(
            "SELECT can_admin, can_author, version FROM app.role_permissions WHERE role='growth'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            growth == (true, true, 2),
            "legacy Growth seed must preserve Edit and bump version once: {growth:?}"
        );
        let admin: (bool, bool, bool, bool, bool, bool, i32) = sqlx::query_as(
            "SELECT can_read, can_author, can_import, can_dlq_retry, can_privacy_erase, \
             can_admin, version FROM app.role_permissions WHERE role='admin'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            admin == (true, false, false, false, false, false, 4),
            "restricted Admin override must survive upgrade unchanged: {admin:?}"
        );
        let member: (bool, bool, bool, bool, bool, bool, i32) = sqlx::query_as(
            "SELECT can_read, can_author, can_import, can_dlq_retry, can_privacy_erase, \
             can_admin, version FROM app.role_permissions WHERE role='member'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            member == (false, false, false, false, false, false, 4),
            "restricted Member override must survive upgrade unchanged: {member:?}"
        );

        // Customized Growth override keeps the new documented semantics:
        // can_admin is the sole Edit flag even when author/DLQ remain true.
        let deleted = sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 11")
            .execute(&db.pool)
            .await?;
        anyhow::ensure!(deleted.rows_affected() == 17);
        sqlx::query(
            "UPDATE app.role_permissions SET can_read=true, can_author=true, \
             can_import=true, can_dlq_retry=true, can_privacy_erase=false, \
             can_admin=false, version=7 WHERE role='growth'",
        )
        .execute(&db.pool)
        .await?;
        migrate_app(&db, origin).await?;
        let custom: (bool, bool, bool, i32) = sqlx::query_as(
            "SELECT can_admin, can_author, can_dlq_retry, version \
             FROM app.role_permissions WHERE role='growth'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            custom == (false, true, true, 7),
            "customized Growth override must not be rewritten as legacy seed: {custom:?}"
        );
        let admin_after: (bool, bool, bool, bool, bool, bool, i32) = sqlx::query_as(
            "SELECT can_read, can_author, can_import, can_dlq_retry, can_privacy_erase, \
             can_admin, version FROM app.role_permissions WHERE role='admin'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            admin_after == (true, false, false, false, false, false, 4),
            "re-running governance migration must not restore restricted Admin: {admin_after:?}"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn embedded_migrator_upgrade_normalizes_existing_growth_seed_idempotently()
-> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        // Frozen pre-governance legacy schema (version 10) without a runner ledger.
        sqlx::raw_sql(LEGACY_PRE_UPGRADE_DDL)
            .execute(&db.pool)
            .await?;
        apply_legacy_upgrades(&db.pool, 2, 10).await?;
        sqlx::query(
            "UPDATE app.role_permissions SET can_admin=false, can_author=true, \
             can_read=true, can_import=true, can_dlq_retry=false, \
             can_privacy_erase=false, version=1 WHERE role='growth'",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE app.role_permissions SET can_read=true, can_admin=false, \
             version=4 WHERE role='admin'",
        )
        .execute(&db.pool)
        .await?;
        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await? == open_engage_migrators::UpOutcome::Applied
        );
        let growth: (bool, bool, i32) = sqlx::query_as(
            "SELECT can_admin, can_author, version FROM app.role_permissions WHERE role='growth'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            growth == (true, true, 2),
            "embedded migrator must preserve legacy Growth Edit: {growth:?}"
        );
        let admin: (bool, bool, i32) = sqlx::query_as(
            "SELECT can_read, can_admin, version FROM app.role_permissions WHERE role='admin'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            admin == (true, false, 4),
            "embedded migrator must preserve restricted Admin override: {admin:?}"
        );
        // Running the embedded upgrade again is a no-op.
        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await?
                == open_engage_migrators::UpOutcome::AlreadyApplied
        );
        let again: (bool, i32) = sqlx::query_as(
            "SELECT can_admin, version FROM app.role_permissions WHERE role='growth'",
        )
        .fetch_one(&db.pool)
        .await?;
        anyhow::ensure!(
            again == (true, 2),
            "embedded upgrade not idempotent: {again:?}"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

async fn migrate_app(db: &TestDb, origin: &str) -> anyhow::Result<()> {
    let status = command(db, origin)
        .args(["migrate", "--force"])
        .status()
        .await?;
    anyhow::ensure!(status.success(), "migrate failed");
    Ok(())
}

fn combined_output(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[tokio::test]
async fn cli_migrate_plan_and_status_exit_nonzero_for_schema_health_problems() -> anyhow::Result<()>
{
    let db = TestDb::empty().await?;
    let result = async {
        let origin = "http://127.0.0.1:1";
        // Behind is the normal pending state: status/plan exit 0, --check exits 1.
        for args in [&["migrate:status"][..], &["migrate", "--plan"][..]] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(
                output.status.success(),
                "{args:?} should exit 0 when behind: {}",
                combined_output(&output)
            );
            anyhow::ensure!(
                combined_output(&output)
                    .contains("state: SchemaMismatch { expected: 27, applied: 0 }"),
                "{args:?} must print behind state: {}",
                combined_output(&output)
            );
        }
        let output = command(&db, origin)
            .args(["migrate", "--check"])
            .output()
            .await?;
        anyhow::ensure!(
            !output.status.success(),
            "--check must exit non-zero when behind"
        );
        anyhow::ensure!(
            combined_output(&output)
                .contains("not ready: SchemaMismatch { expected: 27, applied: 0 }"),
            "unexpected --check output: {}",
            combined_output(&output)
        );

        migrate_app(&db, origin).await?;
        for args in [
            &["migrate:status"][..],
            &["migrate", "--plan"][..],
            &["migrate", "--check"][..],
        ] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(
                output.status.success(),
                "{args:?} should exit 0 when ready: {}",
                combined_output(&output)
            );
        }

        sqlx::query("UPDATE app.schema_migrations SET checksum = 'tampered' WHERE version = 27")
            .execute(&db.pool)
            .await?;
        for args in [&["migrate:status"][..], &["migrate", "--plan"][..]] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(
                !output.status.success(),
                "{args:?} must exit non-zero on checksum mismatch"
            );
            anyhow::ensure!(
                combined_output(&output).contains("state: ChecksumMismatch"),
                "{args:?} must still print status: {}",
                combined_output(&output)
            );
        }
        let output = command(&db, origin)
            .args(["migrate", "--check"])
            .output()
            .await?;
        anyhow::ensure!(!output.status.success());

        sqlx::query("UPDATE app.schema_migrations SET version = 28 WHERE version = 27")
            .execute(&db.pool)
            .await?;
        for args in [&["migrate:status"][..], &["migrate", "--plan"][..]] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(
                !output.status.success(),
                "{args:?} must exit non-zero when database is newer"
            );
            anyhow::ensure!(
                combined_output(&output).contains("database is newer than binary"),
                "{args:?} must print newer state: {}",
                combined_output(&output)
            );
        }

        let Some(migration) = open_engage_migrators::migrations()
            .iter()
            .find(|migration| migration.version == 27)
        else {
            anyhow::bail!("migration 27 exists");
        };
        let expected_checksum = migration.checksum();
        sqlx::query(
            "UPDATE app.schema_migrations SET version = 27, name = 'wrong', checksum = $1 \
             WHERE version = 28",
        )
        .bind(expected_checksum)
        .execute(&db.pool)
        .await?;
        for args in [&["migrate:status"][..], &["migrate", "--plan"][..]] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(
                !output.status.success(),
                "{args:?} must exit non-zero on history mismatch"
            );
            anyhow::ensure!(
                combined_output(&output).contains("state: HistoryMismatch"),
                "{args:?} must print history mismatch: {}",
                combined_output(&output)
            );
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn cli_migrate_status_reports_database_errors_with_nonzero_exit() -> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        let origin = "http://127.0.0.1:1";
        let url = db.url();
        let (base, query) = match url.split_once('?') {
            Some((base, query)) => (base, Some(query)),
            None => (url.as_str(), None),
        };
        let Some(path_end) = base.rfind('/') else {
            anyhow::bail!("database url has a path");
        };
        let missing_db = format!(
            "{}/does_not_exist_for_status{}",
            &base[..path_end],
            query.map(|q| format!("?{q}")).unwrap_or_default()
        );
        for args in [&["migrate:status"][..], &["migrate", "--plan"][..]] {
            let output = command(&db, origin)
                .env("OPENENGAGE_DATABASE_URL", &missing_db)
                .args(args)
                .output()
                .await?;
            anyhow::ensure!(
                !output.status.success(),
                "{args:?} must exit non-zero when the database is unreachable"
            );
        }

        migrate_app(&db, origin).await?;
        sqlx::query("ALTER TABLE app.schema_migrations RENAME COLUMN checksum TO checksum_renamed")
            .execute(&db.pool)
            .await?;
        for args in [&["migrate:status"][..], &["migrate", "--plan"][..]] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(
                !output.status.success(),
                "{args:?} must exit non-zero when reading the ledger fails"
            );
            anyhow::ensure!(
                combined_output(&output).contains("migration status failed"),
                "{args:?} must report the status error: {}",
                combined_output(&output)
            );
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn cli_schema_dump_is_disabled() -> anyhow::Result<()> {
    let db = TestDb::empty().await?;
    let result = async {
        let origin = "http://127.0.0.1:1";
        for args in [
            &["schema:dump"][..],
            &["schema:dump", "--database=pgsql", "--prune"][..],
        ] {
            let output = command(&db, origin).args(args).output().await?;
            anyhow::ensure!(!output.status.success(), "{args:?} must exit non-zero");
            anyhow::ensure!(
                combined_output(&output).contains("schema:dump is disabled"),
                "unexpected schema:dump output: {}",
                combined_output(&output)
            );
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

fn command(db: &TestDb, origin: &str) -> Command {
    use base64::Engine;
    let mut command = Command::new(env!("CARGO_BIN_EXE_openengage"));
    command
        .kill_on_drop(true)
        .env("DATABASE_URL", db.url())
        .env("OPENENGAGE_DATABASE_URL", db.url())
        .env("APP_ENV", "local")
        .env("OPENENGAGE_RAW_RETENTION_DAYS", "30")
        .env("APP_URL", origin)
        .env(
            "APP_KEY",
            format!(
                "base64:{}",
                base64::engine::general_purpose::STANDARD.encode([7; 32])
            ),
        )
        .env(
            "OPENENGAGE_MASTER_KEY",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([8; 32]),
        )
        .env(
            "PII_HASH_KEY",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([9; 32]),
        )
        .env("OPENENGAGE_KDL_DSN", "")
        .env("SESSION_DRIVER", "cookie");
    command
}

async fn exercise(db: &TestDb) -> anyhow::Result<()> {
    use anyhow::ensure;
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let origin = format!("http://127.0.0.1:{port}");
    ensure!(
        command(db, &origin)
            .args(["migrate", "--force"])
            .status()
            .await?
            .success(),
        "framework migration failed"
    );
    ensure!(open_engage_storage::schema_ready(&db.pool).await?);
    let id = accounts::create_user(
        &db.pool,
        "owner@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let key = accounts::create_api_key(
        &db.pool,
        "runtime",
        &["admin".into(), "read".into()],
        id,
        None,
    )
    .await?;
    let mut server = command(db, &origin)
        .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
        .spawn()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
                && r.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await?;
    let profiles_page = client
        .get(format!("{origin}/profiles"))
        .bearer_auth(&key.raw_key)
        .send()
        .await?;
    ensure!(
        profiles_page.status() == 200,
        "read-scoped API key should load dashboard profiles page"
    );
    ensure!(
        client
            .get(format!("{origin}/profiles"))
            .send()
            .await?
            .status()
            == 401,
        "unauthenticated dashboard request must be rejected"
    );
    let ingest_only =
        accounts::create_api_key(&db.pool, "ingest-only", &["ingest:write".into()], id, None)
            .await?;
    ensure!(
        client
            .get(format!("{origin}/profiles"))
            .bearer_auth(&ingest_only.raw_key)
            .send()
            .await?
            .status()
            == 401,
        "dashboard requires read scope"
    );
    // Read the initial Inertia page, independent of the installed Vite asset version.
    let page_data = |html: &str| -> anyhow::Result<Value> {
        let data = html
            .split_once(r#"<script data-page="app" type="application/json">"#)
            .and_then(|(_, tail)| tail.split_once("</script>"))
            .map(|(page, _)| page)
            .ok_or_else(|| anyhow::anyhow!("missing Inertia page"))?;
        Ok(serde_json::from_str(data)?)
    };
    let dashboard = |path: &str| {
        client
            .get(format!("{origin}{path}"))
            .bearer_auth(&key.raw_key)
            .send()
    };
    for path in ["/integrations", "/console/integrations"] {
        ensure!(client.get(format!("{origin}{path}")).send().await?.status() == 401);
        let page = page_data(&dashboard(path).await?.error_for_status()?.text().await?)?;
        ensure!(page["component"] == "Dashboard/Integrations");
        ensure!(
            page["props"]["integrations"]["data"]
                .as_array()
                .is_some_and(|items| items.len() == 7)
        );
    }
    for path in ["/channels", "/console/channels"] {
        ensure!(client.get(format!("{origin}{path}")).send().await?.status() == 401);
        let page = page_data(&dashboard(path).await?.error_for_status()?.text().await?)?;
        ensure!(page["component"] == "Dashboard/Channels");
        ensure!(
            page["props"]["summary"]["summary"]["provider_channels_total"] == 4,
            "channels page summary must expose the four provider channels"
        );
    }
    for path in ["/channels/email/setup", "/console/channels/email/setup"] {
        ensure!(client.get(format!("{origin}{path}")).send().await?.status() == 401);
        let page = page_data(&dashboard(path).await?.error_for_status()?.text().await?)?;
        ensure!(page["component"] == "Dashboard/ChannelSetup");
        ensure!(page["props"]["channel"] == "email");
    }
    let governance = page_data(
        &dashboard("/usage?tab=keys")
            .await?
            .error_for_status()?
            .text()
            .await?,
    )?;
    let limits: Value = dashboard("/v1/limits")
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(limits["rules"]["max_window_days"] == 30);
    ensure!(limits["rules"]["max_filters_per_event"] == 5);
    for field in ["team", "api_keys", "invitations", "identity_providers"] {
        ensure!(
            governance["props"][field] == json!([]),
            "console metadata leaked through {field}"
        );
    }
    ensure!(dashboard("/audit?from=incorrect").await?.status() == 422);
    ensure!(dashboard("/audit?from=&to=").await?.status() == 200);
    let body = json!({"name":"test","kind":"static"});
    let create = |body: Value| {
        client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&key.raw_key)
            .header("Idempotency-Key", "same-request")
            .json(&body)
            .send()
    };
    let (first, second) = tokio::try_join!(create(body.clone()), create(body.clone()))?;
    ensure!(
        first.status() == 201 && second.status() == 201,
        "expected two 201s, got {} and {}",
        first.status(),
        second.status()
    );
    ensure!(
        first.headers().contains_key("idempotent-replayed")
            != second.headers().contains_key("idempotent-replayed")
    );
    ensure!(first.bytes().await? == second.bytes().await?);
    ensure!(
        create(json!({"name":"other","kind":"static"}))
            .await?
            .status()
            == 409
    );
    ensure!(
        client
            .post(format!("{origin}/v1/segments"))
            .header("Idempotency-Key", "same-request")
            .json(&body)
            .send()
            .await?
            .status()
            == 401
    );
    sqlx::query("UPDATE app.idempotency_keys SET expires_at=now()-interval '1 second'")
        .execute(&db.pool)
        .await?;
    ensure!(
        create(json!({"name":"other","kind":"static"}))
            .await?
            .status()
            == 201
    );
    sqlx::query(
        "INSERT INTO identity.profiles(user_id,attributes) VALUES ('usr_a','{\"country\":\"TR\"}')",
    )
    .execute(&db.pool)
    .await?;
    let preview = |rule: Value| {
        client
            .post(format!("{origin}/v1/segments/preview"))
            .bearer_auth(&key.raw_key)
            .json(&json!({"rule":rule}))
            .send()
    };
    ensure!(preview(json!({})).await?.status() == 422);
    let mut filtered = json!({"type":"event","event":"ordered","op":"eq","count":0,"window":"P31D",
        "filters":[{"property":"total","op":"gte","value":100}]});
    ensure!(preview(filtered.clone()).await?.status() == 422);
    filtered["window"] = json!("P30D");
    let zero: Value = preview(filtered).await?.error_for_status()?.json().await?;
    ensure!(zero["count"] == 1);
    let data: Value =
        preview(json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"}))
            .await?
            .error_for_status()?
            .json()
            .await?;
    ensure!(data["count"] == 1 && data["sample"][0]["user_id"] == "usr_a");
    ensure!(
        open_engage_engine::security::verify_audit(&db.pool)
            .await?
            .ok
    );
    server.kill().await?;
    Ok(())
}

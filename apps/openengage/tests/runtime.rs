//! Exercise the shipped migration and HTTP entry points on an isolated database.
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::process::Command;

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
    let db = TestDb::fresh().await?;
    let result = async {
        sqlx::query("DROP TABLE segments.sweep_cursor").execute(&db.pool).await?;
        sqlx::query("ALTER TABLE delivery.outbound_webhook_events
            DROP CONSTRAINT outbound_webhook_events_event_type_check,
            ADD CONSTRAINT outbound_webhook_events_event_type_check CHECK (event_type IN ('message.sent'))")
            .execute(&db.pool).await?;
        anyhow::ensure!(!open_engage_storage::schema_ready(&db.pool).await?);
        for _ in 0..2 {
            open_engage_migrators::up(&db.pool).await?;
            anyhow::ensure!(open_engage_storage::schema_ready(&db.pool).await?);
        }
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
        anyhow::ensure!(
            open_engage_migrators::up(&db.pool).await?
                == open_engage_migrators::UpOutcome::Applied
        );
        sqlx::query("DROP TABLE segments.sweep_cursor")
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "ALTER TABLE delivery.outbound_webhook_events
            DROP CONSTRAINT outbound_webhook_events_event_type_check,
            ADD CONSTRAINT outbound_webhook_events_event_type_check CHECK (event_type IN ('message.sent'))",
        )
        .execute(&db.pool)
        .await?;
        let origin = "http://127.0.0.1:1";
        let status = command(&db, origin)
            .args(["migrate", "--force"])
            .status()
            .await?;
        anyhow::ensure!(status.success(), "migrate failed on existing schema");
        anyhow::ensure!(open_engage_storage::schema_ready(&db.pool).await?);
        let recorded: i64 = sqlx::query_scalar("SELECT count(*) FROM public.migrations")
            .fetch_one(&db.pool)
            .await?;
        anyhow::ensure!(recorded == 6, "expected six recorded migrations, got {recorded}");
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

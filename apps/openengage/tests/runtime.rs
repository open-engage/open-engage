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
                    .contains("state: SchemaMismatch { expected: 1, applied: 0 }"),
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
                .contains("not ready: SchemaMismatch { expected: 1, applied: 0 }"),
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

        sqlx::query("UPDATE app.schema_migrations SET checksum = 'tampered' WHERE version = 1")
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

        sqlx::query("UPDATE app.schema_migrations SET version = 2 WHERE version = 1")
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
            .find(|migration| migration.version == 1)
        else {
            anyhow::bail!("migration 1 exists");
        };
        let expected_checksum = migration.checksum();
        sqlx::query(
            "UPDATE app.schema_migrations SET version = 1, name = 'wrong', checksum = $1 \
             WHERE version = 2",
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

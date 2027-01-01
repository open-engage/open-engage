//! ING-004 default routing over real HTTP: the unified batch engine produces
//! the same frozen wire contract and side effects as the retained legacy path
//! selected with `OPENENGAGE_INGEST_LEGACY_ENDPOINTS=batch`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use tokio::process::{Child, Command};

type TestResult<T = ()> = anyhow::Result<T>;

fn command(db: &TestDb, origin: &str, legacy: bool) -> Command {
    use base64::Engine;
    let mut command = Command::new(env!("CARGO_BIN_EXE_openengage"));
    command
        .kill_on_drop(true)
        .env_remove("OPENENGAGE_INGEST_LEGACY_ENDPOINTS")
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
    if legacy {
        command.env("OPENENGAGE_INGEST_LEGACY_ENDPOINTS", "batch");
    }
    command
}

async fn post_batch(
    client: &reqwest::Client,
    origin: &str,
    key: &str,
    items: &[Value],
    receipt_version: Option<&str>,
) -> TestResult<Value> {
    let mut req = client
        .post(format!("{origin}/v1/batch"))
        .bearer_auth(key)
        .json(&json!({ "batch": items }));
    if let Some(v) = receipt_version {
        req = req.header("x-openengage-receipt-version", v);
    }
    let resp = req.send().await?;
    anyhow::ensure!(
        resp.status().as_u16() == 202,
        "batch status {}",
        resp.status()
    );
    Ok(resp.json().await?)
}

async fn start_server(db: &TestDb, legacy: bool) -> TestResult<(Child, String, String)> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let origin = format!("http://127.0.0.1:{port}");
    anyhow::ensure!(
        command(db, &origin, legacy)
            .args(["migrate", "--force"])
            .status()
            .await?
            .success(),
        "migration failed"
    );
    let owner = accounts::create_user(
        &db.pool,
        "owner@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let key =
        accounts::create_api_key(&db.pool, "ingest", &["ingest:write".into()], owner, None).await?;
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_flag_fast', '{}'::jsonb)",
    )
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         VALUES ('external_id', 'ext_flag_fast', 'usr_flag_fast')",
    )
    .execute(&db.pool)
    .await?;
    let server = command(db, &origin, legacy)
        .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
        .spawn()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
                && r.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await?;
    Ok((server, origin, key.raw_key))
}

fn without_request_id(body: &Value) -> Value {
    let mut body = body.clone();
    if let Some(obj) = body.as_object_mut() {
        obj.remove("request_id");
    }
    body
}

async fn run_scenario(db: &TestDb, legacy: bool) -> TestResult<(Value, Value, Value)> {
    let (mut server, origin, key) = start_server(db, legacy).await?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let timestamp = (chrono::Utc::now() - chrono::Duration::minutes(2))
        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    let items = vec![
        json!({
            "type": "track",
            "userId": "ext_flag_fast",
            "event": "cart_item_added",
            "messageId": "019b2000-0000-7000-8000-000000000001",
            "timestamp": timestamp,
            "properties": {"sku": "FAST"},
        }),
        json!({
            "type": "track",
            "userId": "ext_flag_fast",
            "event": "cart_item_added",
            "messageId": "019b2000-0000-7000-8000-000000000001",
            "timestamp": timestamp,
            "properties": {"sku": "FAST"},
        }),
        json!({
            "type": "track",
            "userId": "ext_flag_fast",
            "event": "cart_item_added",
            "messageId": "019b2000-0000-7000-8000-000000000001",
            "timestamp": timestamp,
            "properties": {"sku": "CHANGED"},
        }),
        json!({
            "type": "identify",
            "userId": "u_flag_slow",
            "messageId": "019b2000-0000-7000-8000-000000000004",
            "traits": {"sector": "retail"},
        }),
        json!({
            "type": "track",
            "userId": "u_flag_slow",
            "event": "order_completed",
            "messageId": "019b2000-0000-7000-8000-000000000005",
            "timestamp": timestamp,
            "properties": {"order_id": "o_1", "buyer": {"email": "flag-spy@example.org"}},
        }),
        json!({
            "type": "track",
            "event": "cart_item_added",
            "messageId": "019b2000-0000-7000-8000-000000000006",
            "properties": {"sku": "NO-ID"},
        }),
    ];
    let first = without_request_id(&post_batch(&client, &origin, &key, &items, Some("2")).await?);
    let replay = without_request_id(&post_batch(&client, &origin, &key, &items, Some("2")).await?);
    let v1 = without_request_id(&post_batch(&client, &origin, &key, &items, None).await?);
    server.kill().await?;
    Ok((first, replay, v1))
}

async fn side_effect_summary(db: &TestDb) -> TestResult<Value> {
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events.events")
        .fetch_one(&db.pool)
        .await?;
    let dedupe: i64 = sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe")
        .fetch_one(&db.pool)
        .await?;
    let signals: i64 = sqlx::query_scalar("SELECT count(*) FROM journeys.journey_signals")
        .fetch_one(&db.pool)
        .await?;
    let dirty: i64 = sqlx::query_scalar("SELECT count(*) FROM segments.segment_dirty_users")
        .fetch_one(&db.pool)
        .await?;
    let outbox_keys: Vec<String> = sqlx::query_scalar(
        "SELECT dedupe_key FROM ops.outbox WHERE topic = 'event.ingested' ORDER BY dedupe_key",
    )
    .fetch_all(&db.pool)
    .await?;
    let pii_leaks: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events.events WHERE properties::text LIKE '%flag-spy%'",
    )
    .fetch_one(&db.pool)
    .await?;
    let outbox_pii: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ops.outbox WHERE payload::text LIKE '%flag-spy%' \
         OR payload::text LIKE '%FAST%'",
    )
    .fetch_one(&db.pool)
    .await?;
    Ok(json!({
        "events": events,
        "dedupe": dedupe,
        "signals": signals,
        "dirty": dirty,
        "outbox_keys": outbox_keys,
        "pii_leaks": pii_leaks,
        "outbox_pii": outbox_pii,
    }))
}

#[tokio::test]
async fn default_unified_batch_matches_legacy_fallback_wire_contract_and_side_effects()
-> TestResult<()> {
    let legacy_db = TestDb::empty().await?;
    let unified_db = TestDb::empty().await?;
    let result: anyhow::Result<()> = async {
        let legacy = run_scenario(&legacy_db, true).await?;
        let unified = run_scenario(&unified_db, false).await?;

        anyhow::ensure!(
            legacy.0 == unified.0 && legacy.1 == unified.1 && legacy.2 == unified.2,
            "unified wire responses must match legacy: legacy={legacy:?} unified={unified:?}"
        );
        anyhow::ensure!(
            legacy.0["accepted"] == 3
                && legacy.0["duplicates"] == 1
                && legacy.0["rejected"] == 2
                && legacy.0["results"][0]["status"] == "accepted"
                && legacy.0["results"][1]["status"] == "duplicate"
                && legacy.0["results"][2]["status"] == "rejected"
                && legacy.0["results"][2]["code"] == "id_conflict"
                && legacy.0["results"][5]["code"] == "missing_identity",
            "v2 mixed receipt shape: {}",
            legacy.0
        );
        anyhow::ensure!(
            legacy.1["accepted"] == 0
                && legacy.1["duplicates"] == 4
                && legacy.1["rejected"] == 2
                && legacy.2["duplicates"] == 5
                && legacy.2["rejected"] == 1
                && legacy.2.get("results").is_none(),
            "replay/v1 shape: replay={} v1={}",
            legacy.1,
            legacy.2
        );

        let legacy_summary = side_effect_summary(&legacy_db).await?;
        let unified_summary = side_effect_summary(&unified_db).await?;
        // Outbox emission belongs to the unified path only; every other side
        // effect and the frozen wire response stay identical.
        anyhow::ensure!(
            legacy_summary["outbox_keys"]
                .as_array()
                .is_some_and(|a| a.is_empty())
                && unified_summary["outbox_keys"].as_array().map(Vec::len) == Some(2),
            "outbox parity: legacy={legacy_summary} unified={unified_summary}"
        );
        let mut legacy_other = legacy_summary.clone();
        legacy_other
            .as_object_mut()
            .map(|o| o.remove("outbox_keys"));
        let mut unified_other = unified_summary.clone();
        unified_other
            .as_object_mut()
            .map(|o| o.remove("outbox_keys"));
        anyhow::ensure!(
            legacy_other == unified_other,
            "non-outbox side effects must match: legacy={legacy_summary} unified={unified_summary}"
        );
        anyhow::ensure!(
            legacy_summary["events"] == 2
                && legacy_summary["dedupe"] == 3
                && legacy_summary["signals"] == 2
                && legacy_summary["dirty"] == 2
                && legacy_summary["pii_leaks"] == 0
                && legacy_summary["outbox_pii"] == 0,
            "legacy side effects: {legacy_summary}"
        );
        anyhow::ensure!(
            unified_summary["events"] == 2
                && unified_summary["dedupe"] == 3
                && unified_summary["signals"] == 2
                && unified_summary["dirty"] == 2
                && unified_summary["pii_leaks"] == 0
                && unified_summary["outbox_pii"] == 0,
            "unified side effects: {unified_summary}"
        );
        Ok(())
    }
    .await;
    let legacy_cleanup = legacy_db.teardown().await;
    let unified_cleanup = unified_db.teardown().await;
    result?;
    legacy_cleanup?;
    unified_cleanup?;
    Ok(())
}

#[tokio::test]
async fn unified_retryable_internal_returns_503_with_retry_after() -> TestResult<()> {
    let db = TestDb::empty().await?;
    let result: anyhow::Result<()> = async {
        let (mut server, origin, key) = start_server(&db, false).await?;
        sqlx::query(
            "CREATE FUNCTION public.oe_flag_retryable_fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected retryable failure' USING ERRCODE = '40001'; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER oe_flag_retryable_fail BEFORE INSERT ON ops.outbox \
             FOR EACH ROW EXECUTE FUNCTION public.oe_flag_retryable_fail()",
        )
        .execute(&db.pool)
        .await?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        let resp = client
            .post(format!("{origin}/v1/batch"))
            .bearer_auth(&key)
            .header("x-openengage-receipt-version", "2")
            .json(&json!({
                "batch": [{
                    "type": "track",
                    "userId": "ext_flag_fast",
                    "event": "cart_item_added",
                    "messageId": "019b2000-0000-7000-8000-000000000099",
                    "properties": {"sku": "FAST"},
                }]
            }))
            .send()
            .await?;
        let status = resp.status().as_u16();
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body: Value = resp.json().await?;
        anyhow::ensure!(
            status == 503
                && retry_after.as_deref() == Some("1")
                && body["code"] == "service_unavailable"
                && !body.to_string().contains("injected"),
            "retryable internal must map to 503 + Retry-After: status={status} retry_after={retry_after:?} body={body}"
        );
        server.kill().await?;
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

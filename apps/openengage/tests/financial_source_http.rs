//! A02 trusted financial event source enforcement over real app HTTP on PG18.
//!
//! Covers opt-in allowlist matching authenticated `Principal.api_key_id`
//! (never secrets/payload claims), auth credential forms, existing
//! `ingest:write` checks, forced single endpoint parsing, whole-batch
//! rejection with no partial writes for v1/v2, malformed/empty fail-closed
//! config, non-financial traffic, and legacy unset compatibility.

use anyhow::ensure;
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::process::{Child, Command};
use uuid::Uuid;

type TestResult<T = ()> = anyhow::Result<T>;

const ELIGIBLE_EVENTS: [&str; 2] = ["order_completed", "order_refunded"];

fn base_command(db: &TestDb, origin: &str) -> Command {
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

struct RunningServer {
    child: Child,
    origin: String,
    client: reqwest::Client,
}

impl RunningServer {
    async fn stop(mut self) -> TestResult<()> {
        self.child.kill().await?;
        Ok(())
    }
}

async fn start_server(db: &TestDb, financial_env: Option<&str>) -> TestResult<RunningServer> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let origin = format!("http://127.0.0.1:{port}");
    let mut command = base_command(db, &origin);
    match financial_env {
        Some(value) => {
            command.env("OPENENGAGE_FINANCIAL_EVENT_KEY_IDS", value);
        }
        None => {
            command.env_remove("OPENENGAGE_FINANCIAL_EVENT_KEY_IDS");
        }
    }
    let mut child = command
        .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
        .spawn()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    let ready = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
                && r.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await;
    if ready.is_err() {
        let _ = child.kill().await;
        anyhow::bail!("server on {origin} did not become ready");
    }
    Ok(RunningServer {
        child,
        origin,
        client,
    })
}

enum Auth<'a> {
    Bearer(&'a str),
    WriteKey(&'a str),
    Basic(&'a str),
}

fn with_auth(req: reqwest::RequestBuilder, auth: Auth<'_>) -> reqwest::RequestBuilder {
    match auth {
        Auth::Bearer(key) => req.bearer_auth(key),
        Auth::WriteKey(key) => req.header("x-write-key", key),
        Auth::Basic(key) => {
            use base64::Engine;
            let token = base64::engine::general_purpose::STANDARD.encode(format!("{key}:"));
            req.header("authorization", format!("Basic {token}"))
        }
    }
}

async fn post_json(
    client: &reqwest::Client,
    origin: &str,
    path: &str,
    auth: Auth<'_>,
    body: Value,
    receipt_version: Option<&str>,
) -> TestResult<(u16, Value)> {
    let mut req = with_auth(client.post(format!("{origin}{path}")), auth).json(&body);
    if let Some(version) = receipt_version {
        req = req.header("x-openengage-receipt-version", version);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let value: Value = resp
        .json()
        .await
        .map_err(|e| anyhow::anyhow!("response not JSON (status {status}): {e}"))?;
    Ok((status, value))
}

fn assert_financial_forbidden(status: u16, body: &Value) -> TestResult<()> {
    ensure!(
        status == 403
            && body["status"] == 403
            && body["code"] == "financial_source_untrusted"
            && body["errors"]
                .as_array()
                .is_some_and(|e| e.len() == 1 && e[0]["code"] == "financial_source_untrusted"),
        "expected safe 403 financial_source_untrusted, got {status} {body}"
    );
    Ok(())
}

async fn count(db: &TestDb, sql: &str) -> TestResult<i64> {
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(&db.pool).await?;
    Ok(n)
}

async fn count_by_message_id(db: &TestDb, table: &str, message_id: &str) -> TestResult<i64> {
    let sql = format!("SELECT count(*) FROM {table} WHERE message_id = $1");
    let (n,): (i64,) = sqlx::query_as(&sql)
        .bind(message_id)
        .fetch_one(&db.pool)
        .await?;
    Ok(n)
}

async fn assert_no_trace(db: &TestDb, message_id: &str) -> TestResult<()> {
    ensure!(
        count_by_message_id(db, "events.events", message_id).await? == 0
            && count_by_message_id(db, "events.ingest_dedupe", message_id).await? == 0,
        "{message_id} must have no event or dedupe side effect"
    );
    Ok(())
}

struct SideEffects {
    events: i64,
    dedupe: i64,
    profiles: i64,
}

async fn side_effects(db: &TestDb) -> TestResult<SideEffects> {
    Ok(SideEffects {
        events: count(db, "SELECT count(*) FROM events.events").await?,
        dedupe: count(db, "SELECT count(*) FROM events.ingest_dedupe").await?,
        profiles: count(db, "SELECT count(*) FROM identity.profiles").await?,
    })
}

fn assert_same_effects(before: &SideEffects, after: &SideEffects) -> TestResult<()> {
    ensure!(
        (before.events, before.dedupe, before.profiles)
            == (after.events, after.dedupe, after.profiles),
        "denied batch must not partially write: before=({},{},{}) after=({},{},{})",
        before.events,
        before.dedupe,
        before.profiles,
        after.events,
        after.dedupe,
        after.profiles
    );
    Ok(())
}

#[tokio::test]
async fn unset_config_preserves_legacy_and_does_not_validate_catalog_schema() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let owner = accounts::create_user(
        &db.pool,
        "owner-default@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let key =
        accounts::create_api_key(&db.pool, "client", &["ingest:write".into()], owner, None).await?;
    let server = start_server(&db, None).await?;

    // UNSET preserves old deployments: financial events are accepted, and the
    // catalog property schema (amount_minor/currency) is still not validated.
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::Bearer(&key.raw_key),
        json!({
            "userId": "u_default",
            "event": "order_completed",
            "messageId": "default-fin-1",
            "properties": {}
        }),
        None,
    )
    .await?;
    ensure!(
        status == 200 && body["accepted"] == true,
        "legacy unset single financial track: {status} {body}"
    );
    ensure!(
        count_by_message_id(&db, "events.events", "default-fin-1").await? == 1,
        "legacy financial event must be stored"
    );

    let items = vec![
        json!({"type":"track","userId":"u_default","event":"order_completed","messageId":"default-fin-2"}),
        json!({"type":"track","userId":"u_default","event":"order_refunded","messageId":"default-fin-3"}),
    ];
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/batch",
        Auth::Bearer(&key.raw_key),
        json!({"batch": items}),
        Some("2"),
    )
    .await?;
    ensure!(
        status == 202
            && body["accepted"] == 2
            && body["rejected"] == 0
            && body["results"]
                .as_array()
                .is_some_and(|r| r.len() == 2 && r.iter().all(|v| v["status"] == "accepted")),
        "legacy unset v2 batch financial events: {status} {body}"
    );

    server.stop().await?;
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn allowlist_enforces_authenticated_key_id_and_rejects_whole_batch() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let owner = accounts::create_user(
        &db.pool,
        "owner-allow@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let allowed =
        accounts::create_api_key(&db.pool, "backend", &["ingest:write".into()], owner, None)
            .await?;
    let denied =
        accounts::create_api_key(&db.pool, "client", &["ingest:write".into()], owner, None).await?;
    let readonly =
        accounts::create_api_key(&db.pool, "reader", &["read".into()], owner, None).await?;

    // Simple uppercase is a valid UUID representation; whitespace and a
    // trailing comma-less list with another id must parse.
    let simple_upper = allowed.api_key_id.simple().to_string().to_uppercase();
    let other = Uuid::now_v7();
    let env = format!(" {simple_upper} , {other} , {} ", readonly.api_key_id);
    let server = start_server(&db, Some(&env)).await?;

    // Allowed backend key: Bearer + forced /v1/track ignores body type, and
    // omitted catalog properties are accepted (source trust ≠ schema validation).
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::Bearer(&allowed.raw_key),
        json!({
            "type": "page",
            "userId": "u_allowed",
            "event": "order_completed",
            "messageId": "allow-fin-1",
            "properties": {}
        }),
        None,
    )
    .await?;
    ensure!(
        status == 200 && body["accepted"] == true,
        "allowed Bearer forced track: {status} {body}"
    );
    let (stored_type,): (Option<String>,) =
        sqlx::query_as("SELECT type FROM events.events WHERE message_id = $1")
            .bind("allow-fin-1")
            .fetch_one(&db.pool)
            .await?;
    ensure!(
        stored_type.as_deref() == Some("order_completed"),
        "forced track must store order_completed, got {stored_type:?}"
    );

    // Allowed backend key: X-Write-Key and Basic credentials resolve to the
    // same authenticated Principal.api_key_id.
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::WriteKey(&allowed.raw_key),
        json!({
            "userId": "u_allowed",
            "event": "order_refunded",
            "messageId": "allow-fin-2"
        }),
        None,
    )
    .await?;
    ensure!(
        status == 200 && body["accepted"] == true,
        "allowed X-Write-Key refund: {status} {body}"
    );
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/batch",
        Auth::Basic(&allowed.raw_key),
        json!({"batch": [
            {"type":"track","userId":"u_allowed","event":"order_completed","messageId":"allow-fin-3"},
            {"type":"track","userId":"u_allowed","event":"cart_item_added","messageId":"allow-plain-1"}
        ]}),
        Some("2"),
    )
    .await?;
    ensure!(
        status == 202
            && body["accepted"] == 2
            && body["rejected"] == 0
            && body["results"]
                .as_array()
                .is_some_and(|r| r.len() == 2 && r.iter().all(|v| v["status"] == "accepted")),
        "allowed Basic v2 batch: {status} {body}"
    );

    // Allowlisted key still needs the existing ingest:write scope.
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::Bearer(&readonly.raw_key),
        json!({"userId":"u_readonly","event":"order_completed","messageId":"readonly-fin-1"}),
        None,
    )
    .await?;
    ensure!(
        status == 403 && body["code"] == "insufficient_scope",
        "existing ingest:write check must run first: {status} {body}"
    );
    assert_no_trace(&db, "readonly-fin-1").await?;

    // Denied client key: fake client-declared trust fields in context/root are
    // ignored; single financial events fail with the safe 403 code.
    for (index, event) in ELIGIBLE_EVENTS.iter().enumerate() {
        let message_id = format!("deny-fake-{index}");
        let (status, body) = post_json(
            &server.client,
            &server.origin,
            "/v1/track",
            Auth::Bearer(&denied.raw_key),
            json!({
                "userId": "u_denied",
                "event": event,
                "messageId": message_id,
                "source": "trusted_backend",
                "trust": "financial_backend_required",
                "context": {
                    "library": {"name": "openengage-server-rust"},
                    "source": "trusted_backend",
                    "financial_backend": true,
                    "api_key_id": allowed.api_key_id.to_string()
                }
            }),
            None,
        )
        .await?;
        assert_financial_forbidden(status, &body)?;
        ensure!(
            !body.to_string().contains(&denied.raw_key)
                && !body.to_string().contains(&allowed.api_key_id.to_string()),
            "403 must not leak key material/ids: {body}"
        );
        assert_no_trace(&db, &message_id).await?;
    }

    // X-Write-Key denied financial event.
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::WriteKey(&denied.raw_key),
        json!({"userId":"u_denied","event":"order_refunded","messageId":"deny-xkey-1"}),
        None,
    )
    .await?;
    assert_financial_forbidden(status, &body)?;
    assert_no_trace(&db, "deny-xkey-1").await?;

    // Forced single endpoint accuracy: /track with a non-track body `type`
    // still targets track and is denied; /page and /identify carrying the
    // same `event` are not financial track events.
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::Bearer(&denied.raw_key),
        json!({
            "type": "identify",
            "userId": "u_denied",
            "event": "order_completed",
            "messageId": "deny-forced-track"
        }),
        None,
    )
    .await?;
    assert_financial_forbidden(status, &body)?;
    assert_no_trace(&db, "deny-forced-track").await?;

    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/page",
        Auth::Bearer(&denied.raw_key),
        json!({
            "type": "track",
            "userId": "u_denied",
            "event": "order_completed",
            "messageId": "allow-forced-page"
        }),
        None,
    )
    .await?;
    ensure!(
        status == 200 && body["accepted"] == true,
        "/page is not a track financial event: {status} {body}"
    );
    let (stored_type,): (Option<String>,) =
        sqlx::query_as("SELECT type FROM events.events WHERE message_id = $1")
            .bind("allow-forced-page")
            .fetch_one(&db.pool)
            .await?;
    ensure!(
        stored_type.as_deref() == Some("page"),
        "forced /page must store page, got {stored_type:?}"
    );

    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/identify",
        Auth::Bearer(&denied.raw_key),
        json!({
            "type": "track",
            "userId": "u_identify_ignored",
            "event": "order_completed",
            "messageId": "allow-forced-identify"
        }),
        None,
    )
    .await?;
    ensure!(
        status == 200 && body["accepted"] == true,
        "/identify ignores type/event: {status} {body}"
    );

    // Denied mixed batch: v1 whole-batch 403, no partial writes (no event,
    // dedupe, or profile side effects).
    for (label, auth, receipt) in [
        ("v1-xkey", Auth::Basic(&denied.raw_key), None),
        ("v2-bearer", Auth::Bearer(&denied.raw_key), Some("2")),
    ] {
        let before = side_effects(&db).await?;
        let plain_id = format!("deny-mixed-plain-{label}");
        let fin_id = format!("deny-mixed-fin-{label}");
        let items = vec![
            json!({"type":"identify","userId":format!("u_mixed_{label}"),"messageId":format!("deny-mixed-id-{label}")}),
            json!({"type":"track","userId":format!("u_mixed_{label}"),"event":"cart_item_added","messageId":plain_id}),
            json!({"type":"track","userId":format!("u_mixed_{label}"),"event":"order_completed","messageId":fin_id}),
        ];
        let (status, body) = post_json(
            &server.client,
            &server.origin,
            "/v1/batch",
            auth,
            json!({"batch": items}),
            receipt,
        )
        .await?;
        assert_financial_forbidden(status, &body)?;
        ensure!(
            body.get("results").is_none() && body.get("accepted").is_none(),
            "denied v2 batch must not return a partial receipt: {body}"
        );
        ensure!(
            count_by_message_id(&db, "events.events", &plain_id).await? == 0
                && count_by_message_id(&db, "events.events", &fin_id).await? == 0
                && count_by_message_id(&db, "events.ingest_dedupe", &plain_id).await? == 0
                && count_by_message_id(&db, "events.ingest_dedupe", &fin_id).await? == 0,
            "denied mixed batch {label} must have no row side effects"
        );
        let after = side_effects(&db).await?;
        assert_same_effects(&before, &after)?;
    }

    // Non-financial traffic from the denied key is unaffected, including a
    // batch `page` item whose `event` field happens to be a financial name.
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/track",
        Auth::Bearer(&denied.raw_key),
        json!({
            "userId": "u_client",
            "event": "cart_item_added",
            "messageId": "plain-single-1",
            "properties": {"sku": "S"}
        }),
        None,
    )
    .await?;
    ensure!(
        status == 200 && body["accepted"] == true,
        "non-financial single allowed: {status} {body}"
    );
    let (status, body) = post_json(
        &server.client,
        &server.origin,
        "/v1/batch",
        Auth::Bearer(&denied.raw_key),
        json!({"batch": [
            {"type":"track","userId":"u_client","event":"cart_item_added","messageId":"plain-batch-1"},
            {"type":"page","userId":"u_client","name":"checkout","event":"order_completed","messageId":"plain-batch-page"}
        ]}),
        Some("2"),
    )
    .await?;
    ensure!(
        status == 202
            && body["accepted"] == 2
            && body["rejected"] == 0
            && body["results"]
                .as_array()
                .is_some_and(|r| r.len() == 2 && r.iter().all(|v| v["status"] == "accepted")),
        "non-financial v2 batch allowed including page event field: {status} {body}"
    );

    server.stop().await?;
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn configured_empty_malformed_or_secret_values_fail_closed_for_financial_events()
-> TestResult<()> {
    let db = TestDb::fresh().await?;
    let owner = accounts::create_user(
        &db.pool,
        "owner-bad@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let key = accounts::create_api_key(&db.pool, "backend", &["ingest:write".into()], owner, None)
        .await?;

    let configs = [
        String::new(),
        "   ".to_string(),
        "not-a-uuid".to_string(),
        format!("{},not-a-uuid", key.api_key_id),
        format!("{},", key.api_key_id),
        key.raw_key.clone(),
        "00000000-0000-0000-0000-000000000000".to_string(),
    ];
    for (index, config) in configs.iter().enumerate() {
        let server = start_server(&db, Some(config)).await?;
        let financial_id = format!("bad-config-fin-{index}");
        let (status, body) = post_json(
            &server.client,
            &server.origin,
            "/v1/track",
            Auth::Bearer(&key.raw_key),
            json!({
                "userId": "u_bad_config",
                "event": "order_completed",
                "messageId": financial_id
            }),
            None,
        )
        .await?;
        assert_financial_forbidden(status, &body)?;
        ensure!(
            !body.to_string().contains(&key.raw_key),
            "403 must not echo secrets: {body}"
        );
        assert_no_trace(&db, &financial_id).await?;

        // Fail closed only for financial events; ordinary traffic still works.
        let plain_id = format!("bad-config-plain-{index}");
        let (status, body) = post_json(
            &server.client,
            &server.origin,
            "/v1/track",
            Auth::Bearer(&key.raw_key),
            json!({
                "userId": "u_bad_config",
                "event": "cart_item_added",
                "messageId": plain_id
            }),
            None,
        )
        .await?;
        ensure!(
            status == 200 && body["accepted"] == true,
            "non-financial must remain allowed for config {index}: {status} {body}"
        );
        server.stop().await?;
    }

    db.teardown().await?;
    Ok(())
}

//! Real-HTTP contract tests for custom provider HMAC callbacks and the
//! non-destructive ConfigOnly connection test side effects (W9 matrix items
//! 3, 6 and 7). Each test spawns the real `openengage` binary against its own
//! fresh PostgreSQL database.

use std::net::TcpListener;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::process::{Child, Command};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

struct ServerProc {
    child: Option<Child>,
    base_url: String,
}

impl ServerProc {
    async fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

impl Drop for ServerProc {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
    }
}

fn server_command(db: &TestDb, origin: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_openengage"));
    cmd.kill_on_drop(true)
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
    // Never inherit host provider/OAuth/channel env into the spawned server.
    for key in [
        "OPENENGAGE_META_APP_ID",
        "OPENENGAGE_META_APP_SECRET",
        "OPENENGAGE_META_BASE_URL",
        "OPENENGAGE_META_OAUTH_DIALOG_URL",
        "OPENENGAGE_PUBLIC_URL",
        "OPENENGAGE_TIKTOK_APP_ID",
        "OPENENGAGE_TIKTOK_SECRET",
        "OPENENGAGE_GOOGLE_CLIENT_ID",
        "OPENENGAGE_GOOGLE_CLIENT_SECRET",
        "OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN",
        "OPENENGAGE_SES_ACCESS_KEY_ID",
        "OPENENGAGE_SES_SECRET_ACCESS_KEY",
        "OPENENGAGE_SES_REGION",
        "OPENENGAGE_SES_FROM_EMAIL",
        "OPENENGAGE_SES_ENDPOINT_URL",
        "OPENENGAGE_SES_SNS_TOPIC_ARN",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_REGION",
        "TWILIO_ACCOUNT_SID",
        "TWILIO_AUTH_TOKEN",
        "TWILIO_FROM_NUMBER",
        "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON",
        "OPENENGAGE_FCM_SERVER_KEY",
        "OPENENGAGE_FCM_ENDPOINT",
        "OPENENGAGE_APNS_KEY_ID",
        "OPENENGAGE_APNS_TEAM_ID",
        "OPENENGAGE_APNS_BUNDLE_ID",
        "OPENENGAGE_APNS_PRIVATE_KEY",
        "OPENENGAGE_APNS_BEARER_TOKEN",
        "OPENENGAGE_APNS_ENDPOINT",
        "OPENENGAGE_ALLOW_INSECURE_WEBHOOKS",
        "OPENENGAGE_WEBHOOK_DENY_CIDRS",
        "OPENENGAGE_WEBHOOK_ALLOWLIST",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

fn free_port() -> anyhow::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

async fn spawn_server(db: &TestDb) -> anyhow::Result<ServerProc> {
    let client = http_client()?;
    let mut last_err: Option<anyhow::Error> = None;
    for _attempt in 0..2 {
        let port = free_port()?;
        let origin = format!("http://127.0.0.1:{port}");
        let mut child = server_command(db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()
            .context("spawning openengage server")?;
        let ready = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(Some(status)) = child.try_wait() {
                    bail!("server exited during startup with {status}");
                }
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await
                    && resp.status().as_u16() == 200
                {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await;
        match ready {
            Ok(Ok(())) => {
                return Ok(ServerProc {
                    child: Some(child),
                    base_url: origin,
                });
            }
            Ok(Err(err)) => last_err = Some(err),
            Err(elapsed) => {
                last_err = Some(anyhow::Error::from(elapsed).context("server readiness timeout"));
            }
        }
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
    match last_err {
        Some(err) => Err(err),
        None => bail!("server never became ready"),
    }
}

async fn finish<T>(
    db: TestDb,
    mut server: ServerProc,
    result: anyhow::Result<T>,
) -> anyhow::Result<T> {
    server.stop().await;
    match (result, db.teardown().await) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

#[derive(Debug)]
struct Resp {
    status: u16,
    text: String,
    json: Value,
}

impl Resp {
    fn code(&self) -> &str {
        self.json
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or_default()
    }
}

fn http_client() -> anyhow::Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

async fn send_raw(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    api_key: Option<&str>,
    headers: &[(&str, &str)],
    body: Option<Vec<u8>>,
) -> anyhow::Result<Resp> {
    let mut req = client.request(method, url);
    if let Some(key) = api_key {
        req = req.bearer_auth(key);
    }
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    if let Some(bytes) = body {
        req = req.body(bytes);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let json: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok(Resp { status, text, json })
}

async fn send(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    api_key: Option<&str>,
    body: Option<&Value>,
) -> anyhow::Result<Resp> {
    let bytes = body.map(|value| serde_json::to_vec(value).unwrap_or_default());
    let headers: &[(&str, &str)] = if bytes.is_some() {
        &[("content-type", "application/json")]
    } else {
        &[]
    };
    send_raw(client, method, url, api_key, headers, bytes).await
}

async fn seed_reader(db: &TestDb) -> anyhow::Result<String> {
    let owner = accounts::create_user(
        &db.pool,
        "channel-matrix-owner@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let admin_key = accounts::create_api_key(
        &db.pool,
        "admin",
        &["admin".into(), "read".into()],
        owner,
        None,
    )
    .await?
    .raw_key;
    Ok(admin_key)
}

async fn audit_count(db: &TestDb, event_type: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM app.audit_log WHERE event_type = $1")
            .bind(event_type)
            .fetch_one(&db.pool)
            .await?,
    )
}

async fn audit_payload_blob(db: &TestDb) -> anyhow::Result<String> {
    Ok(
        sqlx::query_scalar(
            "SELECT COALESCE(string_agg(payload::text, '|'), '') FROM app.audit_log",
        )
        .fetch_one(&db.pool)
        .await?,
    )
}

async fn table_count(db: &TestDb, table: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
        .fetch_one(&db.pool)
        .await?)
}

fn sign_custom(secret: &str, timestamp: i64, body: &[u8]) -> anyhow::Result<String> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|_| anyhow::anyhow!("hmac accepts any secret length"))?;
    mac.update(format!("{timestamp}.").as_bytes());
    mac.update(body);
    Ok(format!(
        "sha256={}",
        hex::encode(mac.finalize().into_bytes())
    ))
}

async fn post_custom_callback(
    client: &reqwest::Client,
    url: &str,
    secret: &str,
    timestamp: i64,
    content_type: &str,
    body: &[u8],
) -> anyhow::Result<Resp> {
    let ts = timestamp.to_string();
    let signature = sign_custom(secret, timestamp, body)?;
    send_raw(
        client,
        reqwest::Method::POST,
        url,
        None,
        &[
            ("content-type", content_type),
            ("x-openengage-timestamp", &ts),
            ("x-openengage-signature", &signature),
        ],
        Some(body.to_vec()),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_hmac_callbacks_and_config_only_test_are_safe() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db).await?;
    let result = exercise_custom_callbacks(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise_custom_callbacks(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let admin_key = seed_reader(db).await?;
    let client = http_client()?;
    let secret = "custom-hmac-callback-secret-fixture";

    // Custom webhook provider with HMAC callbacks enabled.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&admin_key),
        Some(&json!({
            "provider_key": "custom_hmac_ops",
            "channel": "webhook",
            "name": "Custom HMAC Ops",
            "auth_type": "hmac",
            "config_schema": [],
            "request_template": {},
            "response_mapping": {},
            "callback_enabled": true,
            "capabilities": {"direct_send": false}
        })),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create custom provider: {} {}",
        resp.status,
        resp.text
    );

    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/webhook/connections"),
        Some(&admin_key),
        Some(&json!({
            "provider_key": "custom_hmac_ops",
            "name": "HMAC callback connection",
            "credentials": {"callback_secret": secret},
            "public_config": {}
        })),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create custom connection: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        !resp.text.contains(secret),
        "create connection leaked callback secret: {}",
        resp.text
    );
    let connection_id = resp.json["connection"]["connection_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing connection id: {}", resp.text))?
        .to_string();
    ensure!(
        resp.json["connection"]["credential_source"] == "database"
            && resp.json["connection"]["has_credentials"] == true,
        "unexpected connection credential metadata: {}",
        resp.text
    );
    ensure!(
        resp.json["callback_url"]
            .as_str()
            .is_some_and(|url| url.ends_with(&format!(
                "/webhooks/providers/custom_hmac_ops/{connection_id}"
            ))),
        "callback_url missing or wrong: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/connections/{connection_id}"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && !resp.text.contains(secret),
        "get connection leaked secret: {} {}",
        resp.status,
        resp.text
    );

    let url = format!("{base}/webhooks/providers/custom_hmac_ops/{connection_id}");
    let now = chrono::Utc::now().timestamp();
    let valid_body = serde_json::to_vec(&json!({
        "event_id": "evt-custom-1",
        "event_type": "delivered",
        "provider_message_id": "pm-custom-1",
        "recipient": "user@example.invalid",
        "occurred_at": "2026-12-31T00:00:00Z",
        "metadata": {"safe": "kept", "callback_secret": secret}
    }))?;

    // Valid signature applies the event once.
    let resp =
        post_custom_callback(&client, &url, secret, now, "application/json", &valid_body).await?;
    ensure!(
        resp.status == 200
            && resp.json["received"] == true
            && resp.json["applied"] == true
            && resp.json["duplicate"] == false
            && resp.json["events"] == 1,
        "valid custom callback: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        !resp.text.contains(secret),
        "callback response leaked secret: {}",
        resp.text
    );
    let event_row: (String, String, String, String) = sqlx::query_as(
        "SELECT provider, event_type, status, payload::text \
         FROM delivery.provider_events \
         WHERE connection_id = $1 AND provider_event_id = 'evt-custom-1'",
    )
    .bind(Uuid::parse_str(&connection_id)?)
    .fetch_one(&db.pool)
    .await?;
    ensure!(
        event_row.0 == "custom_hmac_ops"
            && event_row.1 == "delivered"
            && event_row.2 == "processed",
        "unexpected provider event row: {event_row:?}"
    );
    ensure!(
        event_row.3.contains("kept") && !event_row.3.contains(secret),
        "provider event payload was not sanitized: {}",
        event_row.3
    );

    // Replay is an idempotent duplicate (same signature, still fresh).
    let resp =
        post_custom_callback(&client, &url, secret, now, "application/json", &valid_body).await?;
    ensure!(
        resp.status == 200
            && resp.json["applied"] == false
            && resp.json["duplicate"] == true
            && resp.json["events"] == 0,
        "duplicate custom callback: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        table_count(db, "delivery.provider_events").await? == 1,
        "duplicate callback inserted a second provider event"
    );

    // Invalid signature -> 401 and rejection audit.
    let reject_body = serde_json::to_vec(&json!({
        "event_id": "evt-custom-bad-sig",
        "event_type": "delivered"
    }))?;
    let ts = now.to_string();
    let resp = send_raw(
        &client,
        reqwest::Method::POST,
        &url,
        None,
        &[
            ("content-type", "application/json"),
            ("x-openengage-timestamp", &ts),
            ("x-openengage-signature", "sha256=deadbeef"),
        ],
        Some(reject_body.clone()),
    )
    .await?;
    ensure!(
        resp.status == 401 && resp.code() == "callback_signature_invalid",
        "bad signature: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        !resp.text.contains(secret),
        "bad signature response leaked secret: {}",
        resp.text
    );
    ensure!(
        audit_count(db, "provider_event.rejected").await? == 1,
        "bad signature did not write rejection audit"
    );

    // Expired timestamp (valid signature over expired timestamp) -> 401.
    let resp = post_custom_callback(
        &client,
        &url,
        secret,
        now - 301,
        "application/json",
        &reject_body,
    )
    .await?;
    ensure!(
        resp.status == 401 && resp.code() == "callback_signature_invalid",
        "expired timestamp: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        audit_count(db, "provider_event.rejected").await? == 2,
        "expired timestamp did not write rejection audit"
    );

    // Provider mismatch on the route -> 400 before signature parsing.
    let mismatch_url = format!("{base}/webhooks/providers/resend/{connection_id}");
    let resp = send_raw(
        &client,
        reqwest::Method::POST,
        &mismatch_url,
        None,
        &[("content-type", "application/json")],
        Some(reject_body.clone()),
    )
    .await?;
    ensure!(
        resp.status == 400 && resp.code() == "callback_provider_mismatch",
        "provider mismatch: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        audit_count(db, "provider_event.rejected").await? == 3,
        "provider mismatch did not write rejection audit"
    );

    // Unknown connection -> 404.
    let unknown_id = Uuid::new_v4();
    let unknown_url = format!("{base}/webhooks/providers/custom_hmac_ops/{unknown_id}");
    let resp = post_custom_callback(
        &client,
        &unknown_url,
        secret,
        now,
        "application/json",
        &reject_body,
    )
    .await?;
    ensure!(
        resp.status == 404 && resp.code() == "connection_not_found",
        "unknown connection: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        audit_count(db, "provider_event.rejected").await? == 4,
        "unknown connection did not write rejection audit"
    );

    // Validly signed non-JSON body -> 400 invalid_callback_payload.
    let raw_body = b"not-json-at-all";
    let resp = post_custom_callback(&client, &url, secret, now, "text/plain", raw_body).await?;
    ensure!(
        resp.status == 400 && resp.code() == "invalid_callback_payload",
        "malformed callback: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        audit_count(db, "provider_event.rejected").await? == 5,
        "malformed callback did not write rejection audit"
    );
    ensure!(
        table_count(db, "delivery.provider_events").await? == 1,
        "rejected callbacks inserted provider events"
    );
    let audit_blob = audit_payload_blob(db).await?;
    ensure!(
        !audit_blob.contains(secret),
        "audit log leaked callback secret: {audit_blob}"
    );

    // ConfigOnly connection test validates config, audits, and never sends.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{connection_id}/test"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["ok"] == true,
        "config-only test: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["capability"] == "config_only",
        "expected config_only capability: {}",
        resp.text
    );
    ensure!(
        !resp.text.contains(secret),
        "connection test leaked secret: {}",
        resp.text
    );
    ensure!(
        resp.json["connection"]["last_test_status"] == "passed"
            && resp.json["connection"]["verified"] == true,
        "connection test metadata not updated: {}",
        resp.text
    );
    ensure!(
        audit_count(db, "connection.test").await? == 1,
        "connection test did not write connection.test audit"
    );
    for table in [
        "delivery.send_ledger",
        "delivery.send_attempts",
        "delivery.provider_responses",
    ] {
        ensure!(
            table_count(db, table).await? == 0,
            "config-only connection test wrote {table}"
        );
    }
    Ok(())
}

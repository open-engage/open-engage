//! Real-HTTP integration tests for the W4 channel integrations API:
//! five-channel summary, provider catalog, connection CRUD/test/disable/enable,
//! routing, custom provider CRUD/validation, OAuth start/callback gating,
//! per-connection provider callbacks and legacy webhook compatibility.
//! Each test spawns the real `openengage` binary on a random loopback port
//! against its own fresh PostgreSQL database (harness copied from
//! `marketplace_http.rs`).

use std::collections::HashMap;
use std::net::TcpListener;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use open_engage_connectors::channels::oauth::create_oauth_state;
use open_engage_domain::ChannelKind;
use open_engage_engine::accounts;
use open_engage_storage::channels as cstore;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::process::{Child, Command};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

// ---------------------------------------------------------------------------
// Server process guard
// ---------------------------------------------------------------------------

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

fn server_command(db: &TestDb, origin: &str, extra_env: &[(String, String)]) -> Command {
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
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    cmd
}

fn free_port() -> anyhow::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

async fn spawn_server<F>(db: &TestDb, make_env: F) -> anyhow::Result<ServerProc>
where
    F: Fn(&str) -> Vec<(String, String)>,
{
    let client = http_client()?;
    let mut last_err: Option<anyhow::Error> = None;
    for _attempt in 0..2 {
        let port = free_port()?;
        let origin = format!("http://127.0.0.1:{port}");
        let extra = make_env(&origin);
        let mut child = server_command(db, &origin, &extra)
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

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Resp {
    status: u16,
    text: String,
    json: Value,
    location: Option<String>,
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
    let location = resp
        .headers()
        .get("location")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let text = resp.text().await.unwrap_or_default();
    let json: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok(Resp {
        status,
        text,
        json,
        location,
    })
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

async fn seed_readers(db: &TestDb) -> anyhow::Result<(String, String)> {
    let owner = accounts::create_user(
        &db.pool,
        "channels-owner@example.invalid",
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
    let read_key =
        accounts::create_api_key(&db.pool, "reader", &["read".into()], owner, None).await?;
    Ok((admin_key, read_key.raw_key))
}

fn channel_row<'a>(summary: &'a Value, channel: &str) -> anyhow::Result<&'a Value> {
    summary["data"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row.get("channel").and_then(Value::as_str) == Some(channel))
        })
        .ok_or_else(|| anyhow::anyhow!("summary missing channel row `{channel}`: {summary}"))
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

// ---------------------------------------------------------------------------
// Test 1: auth matrix, five-channel summary, provider catalog, aliases
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_matrix_summary_and_provider_catalog() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db, |_origin| Vec::new()).await?;
    let result = exercise_auth_summary_catalog(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise_auth_summary_catalog(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, read_key) = seed_readers(db).await?;
    let client = http_client()?;
    let random_id = Uuid::new_v4();

    // Unauthenticated reads/mutations -> 401.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels"),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 401,
        "unauthenticated summary: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        None,
        Some(&json!({})),
    )
    .await?;
    ensure!(
        resp.status == 401,
        "unauthenticated create: {} {}",
        resp.status,
        resp.text
    );

    // Five-channel summary derives from persisted rows only.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(resp.status == 200, "summary: {} {}", resp.status, resp.text);
    let rows = resp.json["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("summary data missing: {}", resp.text))?;
    ensure!(
        rows.len() == 5,
        "expected five channel rows, got {}",
        rows.len()
    );
    let channels: Vec<&str> = rows
        .iter()
        .filter_map(|row| row.get("channel").and_then(Value::as_str))
        .collect();
    ensure!(
        channels == vec!["email", "sms", "push", "in_app", "webhook"],
        "unexpected channel order: {channels:?}"
    );
    let in_app = channel_row(&resp.json, "in_app")?;
    ensure!(
        in_app["builtin"] == true,
        "in_app must be builtin: {in_app}"
    );
    ensure!(in_app["status"] == "builtin", "in_app status: {in_app}");
    ensure!(in_app["connected"] == true, "in_app connected: {in_app}");
    let email = channel_row(&resp.json, "email")?;
    ensure!(email["status"] == "not_configured", "email status: {email}");
    let webhook = channel_row(&resp.json, "webhook")?;
    ensure!(
        webhook["webhook_bridge"].is_object(),
        "webhook bridge summary missing: {webhook}"
    );
    let summary = &resp.json["summary"];
    ensure!(summary["channels_total"] == 5, "channels_total: {summary}");
    ensure!(
        summary["channels_connected"] == 1,
        "channels_connected: {summary}"
    );
    ensure!(
        summary["provider_channels_total"] == 4,
        "provider_channels_total: {summary}"
    );
    ensure!(
        summary["provider_channels_configured"] == 0 && summary["provider_channels_verified"] == 0,
        "provider channel totals: {summary}"
    );

    // Provider catalog exposes metadata only, with OAuth status booleans.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/email/providers"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(resp.status == 200, "catalog: {} {}", resp.status, resp.text);
    ensure!(
        resp.json["channel"] == "email",
        "catalog channel: {}",
        resp.text
    );
    let data = resp.json["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("catalog data missing: {}", resp.text))?;
    ensure!(
        resp.json["count"].as_u64() == Some(data.len() as u64),
        "catalog count mismatch: {}",
        resp.text
    );
    let keys: Vec<&str> = data
        .iter()
        .filter_map(|manifest| manifest.get("provider_key").and_then(Value::as_str))
        .collect();
    ensure!(keys.contains(&"resend"), "catalog missing resend: {keys:?}");
    for manifest in data {
        ensure!(
            manifest["oauth_configured"].is_boolean(),
            "oauth_configured missing: {manifest}"
        );
        ensure!(
            manifest["oauth"]["supported"] == false,
            "oauth supported must be false: {manifest}"
        );
        ensure!(
            manifest
                .get("oauth_configured")
                .and_then(Value::as_str)
                .is_none(),
            "oauth_configured must not leak credentials: {manifest}"
        );
    }
    ensure!(
        !resp.text.contains("credentials_ciphertext") && !resp.text.contains("master_key"),
        "catalog leaked secret-shaped fields"
    );

    // Alias and unknown channels are rejected on every channel-scoped route.
    for path in [
        "/v1/channels/in_app_webhook/providers",
        "/v1/channels/in_app_webhook/connections",
        "/v1/channels/in_app_webhook/route",
        "/v1/channels/bogus/connections",
    ] {
        let resp = send(
            &client,
            reqwest::Method::GET,
            &format!("{base}{path}"),
            Some(&read_key),
            None,
        )
        .await?;
        ensure!(
            resp.status == 422 && resp.code() == "invalid_channel",
            "{path}: expected 422 invalid_channel, got {} {}",
            resp.status,
            resp.text
        );
    }

    // Read-only key is denied every mutation (403).
    let mutations = [
        (
            reqwest::Method::POST,
            "/v1/channels/email/connections".to_string(),
        ),
        (
            reqwest::Method::PATCH,
            format!("/v1/channels/connections/{random_id}"),
        ),
        (
            reqwest::Method::DELETE,
            format!("/v1/channels/connections/{random_id}"),
        ),
        (
            reqwest::Method::POST,
            format!("/v1/channels/connections/{random_id}/test"),
        ),
        (
            reqwest::Method::POST,
            format!("/v1/channels/connections/{random_id}/disable"),
        ),
        (
            reqwest::Method::POST,
            format!("/v1/channels/connections/{random_id}/enable"),
        ),
        (reqwest::Method::PUT, "/v1/channels/email/route".to_string()),
        (
            reqwest::Method::POST,
            "/v1/channels/custom-providers".to_string(),
        ),
        (
            reqwest::Method::POST,
            "/v1/channels/custom-providers/validate".to_string(),
        ),
        (
            reqwest::Method::PATCH,
            "/v1/channels/custom-providers/custom_acme".to_string(),
        ),
        (
            reqwest::Method::DELETE,
            "/v1/channels/custom-providers/custom_acme".to_string(),
        ),
        (
            reqwest::Method::POST,
            "/v1/channels/custom-providers/custom_acme/validate".to_string(),
        ),
        (
            reqwest::Method::GET,
            "/v1/channels/oauth/postmark/start?channel=email".to_string(),
        ),
    ];
    for (method, path) in mutations {
        let body = if method == reqwest::Method::GET {
            None
        } else {
            Some(json!({}))
        };
        let resp = send(
            &client,
            method.clone(),
            &format!("{base}{path}"),
            Some(&read_key),
            body.as_ref(),
        )
        .await?;
        ensure!(
            resp.status == 403,
            "read key on {method} {path}: expected 403, got {} {}",
            resp.status,
            resp.text
        );
    }

    // Read endpoints work with Scope::Read.
    for path in [
        "/v1/channels/email/connections",
        "/v1/channels/email/route",
        "/v1/channels/custom-providers",
    ] {
        let resp = send(
            &client,
            reqwest::Method::GET,
            &format!("{base}{path}"),
            Some(&read_key),
            None,
        )
        .await?;
        ensure!(
            resp.status == 200,
            "{path}: expected 200, got {} {}",
            resp.status,
            resp.text
        );
    }

    // Alias provider keys are rejected for writes.
    for (channel, provider_key) in [
        ("in_app", "openengage_in_app"),
        ("webhook", "signed_webhook"),
    ] {
        let resp = send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/channels/{channel}/connections"),
            Some(&admin_key),
            Some(&json!({"provider_key": provider_key})),
        )
        .await?;
        ensure!(
            resp.status == 422 && resp.code() == "provider_unsupported_capability",
            "{channel}/{provider_key}: expected 422 provider_unsupported_capability, got {} {}",
            resp.status,
            resp.text
        );
    }
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        Some(&admin_key),
        Some(&json!({"provider_key": "not-a-provider"})),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_provider",
        "unknown provider: expected 422 invalid_provider, got {} {}",
        resp.status,
        resp.text
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Test 2: connections lifecycle, environment read-only, routes and audits
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_lifecycle_routes_and_audits() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db, |_origin| Vec::new()).await?;
    let result = exercise_lifecycle(&db, &server).await;
    finish(db, server, result).await
}

fn expo_body(name: &str) -> Value {
    json!({
        "provider_key": "expo",
        "name": name,
        "public_config": {"project_id": "proj_test_123"}
    })
}

async fn create_connection(
    client: &reqwest::Client,
    base: &str,
    admin_key: &str,
    channel: &str,
    body: &Value,
) -> anyhow::Result<(Resp, String)> {
    let resp = send(
        client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/{channel}/connections"),
        Some(admin_key),
        Some(body),
    )
    .await?;
    let id = resp.json["connection"]["connection_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    Ok((resp, id))
}

async fn exercise_lifecycle(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, read_key) = seed_readers(db).await?;
    let client = http_client()?;

    // Environment-managed SES connection is bootstrapped from deployment env.
    let mut env = HashMap::new();
    env.insert(
        "OPENENGAGE_SES_ACCESS_KEY_ID".to_string(),
        "AKIAEXAMPLE".to_string(),
    );
    env.insert(
        "OPENENGAGE_SES_SECRET_ACCESS_KEY".to_string(),
        "env-ses-secret-value".to_string(),
    );
    env.insert("OPENENGAGE_SES_REGION".to_string(), "us-east-1".to_string());
    let report = cstore::bootstrap_environment_channels_from_env(&db.pool, &env).await?;
    ensure!(
        report.upserted > 0,
        "environment bootstrap produced no rows: {report:?}"
    );
    let env_connection = cstore::list_channel_connections(&db.pool, Some(ChannelKind::Email))
        .await?
        .into_iter()
        .find(|row| row.credential_source == "environment")
        .ok_or_else(|| anyhow::anyhow!("env SES connection not bootstrapped"))?;
    let env_id = env_connection.connection_id.to_string();

    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(resp.status == 200, "summary: {} {}", resp.status, resp.text);
    let email = channel_row(&resp.json, "email")?;
    ensure!(
        email["status"] == "configured_unverified",
        "env email status: {email}"
    );
    ensure!(
        email["default_connection_id"] == env_id.as_str(),
        "env default connection: {email}"
    );
    ensure!(
        email["default_is_environment"] == true,
        "env default flags: {email}"
    );
    ensure!(
        email["unverified_connections"] == 1 && email["active_connections"] == 1,
        "env counts: {email}"
    );
    ensure!(
        email["default_provider"]["provider_key"] == "ses",
        "env default provider: {email}"
    );

    // Environment connections are readable but read-only for all mutations.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/connections/{env_id}"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(resp.status == 200, "get env: {} {}", resp.status, resp.text);
    ensure!(
        resp.json["connection"]["credential_source"] == "environment",
        "env source: {}",
        resp.text
    );
    ensure!(
        resp.json["connection"]["has_credentials"] == false,
        "env has_credentials: {}",
        resp.text
    );
    for (method, path, body) in [
        (
            reqwest::Method::PATCH,
            format!("/v1/channels/connections/{env_id}"),
            Some(json!({"name": "changed"})),
        ),
        (
            reqwest::Method::DELETE,
            format!("/v1/channels/connections/{env_id}"),
            None,
        ),
        (
            reqwest::Method::POST,
            format!("/v1/channels/connections/{env_id}/disable"),
            None,
        ),
        (
            reqwest::Method::POST,
            format!("/v1/channels/connections/{env_id}/enable"),
            None,
        ),
    ] {
        let resp = send(
            &client,
            method.clone(),
            &format!("{base}{path}"),
            Some(&admin_key),
            body.as_ref(),
        )
        .await?;
        ensure!(
            resp.status == 409 && resp.code() == "connection_read_only",
            "env {method} {path}: expected 409 connection_read_only, got {} {}",
            resp.status,
            resp.text
        );
    }
    ensure!(
        !audit_payload_blob(db)
            .await?
            .contains("env-ses-secret-value"),
        "env secret leaked into audit log"
    );

    // Create Expo connections and test them non-destructively.
    let (resp, expo_a) =
        create_connection(&client, base, &admin_key, "push", &expo_body("Expo A")).await?;
    ensure!(
        resp.status == 201,
        "create expo A: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["connection"]["status"] == "pending",
        "pending: {}",
        resp.text
    );
    ensure!(
        resp.json["connection"]["auth_type"] == "token",
        "expo auth: {}",
        resp.text
    );
    ensure!(
        resp.json["connection"]["credential_source"] == "database",
        "expo source: {}",
        resp.text
    );
    ensure!(
        resp.json["callback_url"].is_null(),
        "expo has no inbound callback: {}",
        resp.text
    );

    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_a}/test"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "test expo A: {} {}",
        resp.status,
        resp.text
    );
    ensure!(resp.json["ok"] == true, "expo test ok: {}", resp.text);
    ensure!(
        resp.json["capability"] == "config_only",
        "expo test capability: {}",
        resp.text
    );
    ensure!(
        resp.json["connection"]["status"] == "connected"
            && resp.json["connection"]["last_test_status"] == "passed"
            && resp.json["connection"]["health_status"] == "healthy",
        "expo A tested state: {}",
        resp.text
    );

    let (resp, expo_b) =
        create_connection(&client, base, &admin_key, "push", &expo_body("Expo B")).await?;
    ensure!(
        resp.status == 201,
        "create expo B: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_b}/test"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["ok"] == true,
        "test expo B: {} {}",
        resp.status,
        resp.text
    );

    // Route GET/PUT: default + ordered fallback, with audit.
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(&json!({"default_connection_id": expo_a, "fallback_connection_ids": [expo_b]})),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "put route: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["default_connection_id"] == expo_a.as_str(),
        "route default: {}",
        resp.text
    );
    ensure!(
        resp.json["default"]["connection_id"] == expo_a.as_str()
            && resp.json["default"]["is_default"] == true
            && resp.json["default"]["verified"] == true,
        "route default entry: {}",
        resp.text
    );
    ensure!(
        resp.json["fallbacks"]
            .as_array()
            .is_some_and(|items| items.len() == 1)
            && resp.json["routes"]
                .as_array()
                .is_some_and(|items| items.len() == 2),
        "route fallbacks: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/push/route"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["default_connection_id"] == expo_a.as_str(),
        "get route: {} {}",
        resp.status,
        resp.text
    );

    // Route validation errors.
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(&json!({"default_connection_id": expo_a, "fallback_connection_ids": [expo_a]})),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_payload",
        "duplicate route: {} {}",
        resp.status,
        resp.text
    );
    let missing = Uuid::new_v4().to_string();
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(&json!({"default_connection_id": missing, "fallback_connection_ids": []})),
    )
    .await?;
    ensure!(
        resp.status == 404 && resp.code() == "connection_not_found",
        "missing route target: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(&json!({"default_connection_id": null, "fallback_connection_ids": [env_id]})),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_channel_mismatch",
        "cross-channel route: {} {}",
        resp.status,
        resp.text
    );

    // Disabled connection cannot be routed or tested and is hidden by default.
    let (resp, expo_c) =
        create_connection(&client, base, &admin_key, "push", &expo_body("Expo C")).await?;
    ensure!(
        resp.status == 201,
        "create expo C: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_c}/disable"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["connection"]["status"] == "disabled",
        "disable expo C: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_c}/test"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 409 && resp.code() == "connection_unhealthy",
        "test disabled: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(&json!({"default_connection_id": expo_a, "fallback_connection_ids": [expo_c]})),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_unhealthy",
        "route disabled fallback: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/push/connections"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["count"] == 2,
        "list hides disabled: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/push/connections?include_disabled=true"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["count"] == 3,
        "list includes disabled: {} {}",
        resp.status,
        resp.text
    );

    // Enabled but never-tested connection is pending: not a valid default.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_c}/enable"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["connection"]["status"] == "pending",
        "enable untested: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(&json!({"default_connection_id": expo_c, "fallback_connection_ids": []})),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_unhealthy",
        "pending default route: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::PUT,
        &format!("{base}/v1/channels/push/route"),
        Some(&admin_key),
        Some(
            &json!({"default_connection_id": expo_a, "fallback_connection_ids": [expo_b, expo_c]}),
        ),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "route pending fallback: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_c}/test"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["ok"] == true,
        "test expo C: {} {}",
        resp.status,
        resp.text
    );

    // Disabling the default clears default routing and enables re-routing.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{expo_a}/disable"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["connection"]["status"] == "disabled",
        "disable default: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/push/route"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "get route after disable: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["default_connection_id"].is_null() && resp.json["default"].is_null(),
        "default must clear: {}",
        resp.text
    );
    let routes = resp.json["routes"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("routes missing: {}", resp.text))?;
    let route_for = |id: &str| {
        routes
            .iter()
            .find(|route| route["connection_id"].as_str() == Some(id))
    };
    ensure!(
        route_for(&expo_a)
            .is_some_and(|route| route["enabled"] == false && route["status"] == "disabled"),
        "disabled route entry: {}",
        resp.text
    );
    ensure!(
        route_for(&expo_b)
            .is_some_and(|route| route["enabled"] == true && route["is_default"] == false),
        "fallback route entry: {}",
        resp.text
    );

    // Secret rotation bumps secret_version and clears verification.
    let resp = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/channels/connections/{expo_b}"),
        Some(&admin_key),
        Some(&json!({
            "name": "Expo B renamed",
            "credentials": {"access_token": "expo-secret-token-value"}
        })),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "patch expo B: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["connection"]["name"] == "Expo B renamed"
            && resp.json["connection"]["secret_version"] == 2
            && resp.json["connection"]["last_test_status"].is_null()
            && resp.json["connection"]["last_tested_at"].is_null()
            && resp.json["connection"]["verified"] == false,
        "patch secret bump: {}",
        resp.text
    );
    ensure!(
        !resp.text.contains("expo-secret-token-value"),
        "patched credential leaked in response"
    );
    let ciphertext_text: String = sqlx::query_scalar(
        "SELECT encode(credentials_ciphertext, 'escape') FROM delivery.channel_connections \
         WHERE connection_id = $1",
    )
    .bind(Uuid::parse_str(&expo_b)?)
    .fetch_one(&db.pool)
    .await?;
    ensure!(
        !ciphertext_text.contains("expo-secret-token-value"),
        "credential stored in plaintext"
    );

    // Resend create: public config filtering, required secrets, no secret echo.
    let signing_secret =
        base64::engine::general_purpose::STANDARD.encode(b"0123456789abcdef0123456789abcdef");
    let resend_body = json!({
        "provider_key": "resend",
        "name": "Resend",
        "public_config": {
            "from_email": "ops@example.com",
            "api_key": "leaked-public-secret"
        },
        "credentials": {
            "api_key": "re_secret_value_1",
            "webhook_signing_secret": signing_secret
        }
    });
    let (resp, resend_id) =
        create_connection(&client, base, &admin_key, "email", &resend_body).await?;
    ensure!(
        resp.status == 201,
        "create resend: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["connection"]["public_config"]
            .get("api_key")
            .is_none()
            && resp.json["connection"]["public_config"]["from_email"] == "ops@example.com",
        "public config secret filtering: {}",
        resp.text
    );
    ensure!(
        resp.json["connection"]["auth_type"] == "api_key"
            && resp.json["connection"]["has_credentials"] == true,
        "resend connection fields: {}",
        resp.text
    );
    ensure!(
        resp.json["callback_url"]
            .as_str()
            .is_some_and(|url| url.contains(&format!("/webhooks/providers/resend/{resend_id}"))),
        "resend callback_url: {}",
        resp.text
    );
    for secret in [
        "re_secret_value_1",
        &signing_secret,
        "leaked-public-secret",
        "credentials_ciphertext",
    ] {
        ensure!(
            !resp.text.contains(secret),
            "resend response leaked secret `{secret}`"
        );
    }
    let resp = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/channels/connections/{resend_id}"),
        Some(&admin_key),
        Some(&json!({"credentials": {"api_key": "re_secret_value_2"}})),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "patch resend: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["connection"]["secret_version"] == 2,
        "resend secret version: {}",
        resp.text
    );
    ensure!(
        !resp.text.contains("re_secret_value_2") && !resp.text.contains(&signing_secret),
        "patch resend leaked secrets"
    );
    let runtime = cstore::load_channel_connection_runtime_config(
        &db.pool,
        &[8u8; 32],
        Uuid::parse_str(&resend_id)?,
    )
    .await?;
    let creds = runtime.credentials.unwrap_or(Value::Null);
    ensure!(
        creds["api_key"] == "re_secret_value_2"
            && creds["webhook_signing_secret"] == signing_secret,
        "patch must merge credential keys"
    );

    // Validation errors.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        Some(&admin_key),
        Some(&json!({"provider_key": "resend", "public_config": {"from_email": "a@example.com"}})),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "secret_field_missing",
        "missing credential: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        Some(&admin_key),
        Some(&json!({
            "provider_key": "resend",
            "name": "bad",
            "public_config": {"from_email": "a@example.com"},
            "credentials": {"api_key": "k"},
            "extra": true
        })),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_payload",
        "unknown create field: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        Some(&admin_key),
        Some(&json!({"provider_key": "resend", "public_config": "not-an-object"})),
    )
    .await?;
    ensure!(
        resp.status == 422
            && resp.code() == "invalid_payload"
            && resp.json["errors"][0]["field"] == "public_config"
            && resp.json["errors"][0]["code"] == "invalid_public_config",
        "invalid public_config: {} {}",
        resp.status,
        resp.text
    );

    // Delete lifecycle.
    let (resp, expo_d) =
        create_connection(&client, base, &admin_key, "push", &expo_body("Expo D")).await?;
    ensure!(
        resp.status == 201,
        "create expo D: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::DELETE,
        &format!("{base}/v1/channels/connections/{expo_d}"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200
            && resp.json["deleted"] == true
            && resp.json["connection_id"] == expo_d.as_str(),
        "delete connection: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/connections/{expo_d}"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 404 && resp.code() == "connection_not_found",
        "get deleted: {} {}",
        resp.status,
        resp.text
    );

    // Summary reflects persisted state after lifecycle changes.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "final summary: {} {}",
        resp.status,
        resp.text
    );
    let push = channel_row(&resp.json, "push")?;
    ensure!(
        push["status"] == "configured_unverified",
        "push summary after lifecycle: {push}"
    );
    ensure!(
        push["needs_attention"] == 0 && push["unverified_connections"] == 1,
        "push summary counts: {push}"
    );
    ensure!(
        push["enabled_route_count"] == 2 && push["fallback_count"] == 2,
        "push route counts: {push}"
    );
    let email = channel_row(&resp.json, "email")?;
    ensure!(
        email["pending_connections"] == 1 && email["unverified_connections"] == 1,
        "email summary counts: {email}"
    );

    // Audit coverage and secret-free payloads.
    for event in [
        "connection.created",
        "connection.test",
        "connection.updated",
        "connection.disabled",
        "connection.enabled",
        "connection.deleted",
        "route.updated",
    ] {
        ensure!(
            audit_count(db, event).await? > 0,
            "missing audit event {event}"
        );
    }
    let audits = audit_payload_blob(db).await?;
    for secret in [
        "env-ses-secret-value",
        "expo-secret-token-value",
        "re_secret_value_2",
        &signing_secret,
    ] {
        ensure!(
            !audits.contains(secret),
            "audit log leaked secret `{secret}`"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Test 3: custom provider CRUD, validation, SSRF-safe errors, delete conflict
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_providers_crud_validation_and_delete_conflict() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db, |_origin| Vec::new()).await?;
    let result = exercise_custom_providers(&db, &server).await;
    finish(db, server, result).await
}

fn custom_email_definition(provider_key: &str, url: &str) -> Value {
    json!({
        "provider_key": provider_key,
        "channel": "email",
        "name": "Acme Mail",
        "description": "Custom SMTP HTTP bridge",
        "accent": "#112233",
        "initials": "AC",
        "auth_type": "bearer",
        "config_schema": [
            {"key": "tenant", "label": "Tenant", "kind": "text", "required": true},
            {"key": "api_key", "label": "API key", "kind": "secret", "required": true, "secret": true}
        ],
        "request_template": {
            "method": "POST",
            "url": url,
            "headers": {"X-Tenant": "{{config.tenant}}"},
            "body": {
                "to": "{{message.to}}",
                "subject": "{{message.subject}}",
                "body": "{{message.body}}"
            }
        },
        "response_mapping": {
            "provider_message_id": "/result/id",
            "status": "/status",
            "error_code": "/error/code",
            "retryable": "/error/retryable",
            "error_message": "/error/message"
        },
        "capabilities": {"direct_send": true}
    })
}

fn custom_webhook_definition(provider_key: &str) -> Value {
    json!({
        "provider_key": provider_key,
        "channel": "webhook",
        "name": "Custom Hook",
        "auth_type": "none",
        "config_schema": [],
        "request_template": {},
        "response_mapping": {},
        "capabilities": {"direct_send": false}
    })
}

async fn exercise_custom_providers(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, read_key) = seed_readers(db).await?;
    let client = http_client()?;

    // Draft validation succeeds without network access.
    let acme = custom_email_definition(
        "custom_acme",
        "https://mail.example.test/send?id={{message.data.id}}&to={{message.to}}",
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers/validate"),
        Some(&admin_key),
        Some(&acme),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "validate draft: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["valid"] == true
            && resp.json["manifest"]["provider_key"] == "custom_acme"
            && resp.json["manifest"]["source"] == "custom"
            && resp.json["manifest"]["oauth"]["supported"] == false,
        "validated manifest: {}",
        resp.text
    );

    // Draft validation failure shapes.
    let mut no_url = custom_email_definition("custom_bad", "https://mail.example.test/send");
    no_url["request_template"]["url"] = json!(123);
    let mut bad_key = acme.clone();
    bad_key["provider_key"] = json!("acme");
    let mut bad_channel = acme.clone();
    bad_channel["provider_key"] = json!("custom_inapp");
    bad_channel["channel"] = json!("in_app");
    let mut bad_var = acme.clone();
    bad_var["provider_key"] = json!("custom_badvar");
    bad_var["request_template"]["url"] = json!("https://mail.example.test/{{message.nope}}");
    let mut bad_ptr = acme.clone();
    bad_ptr["provider_key"] = json!("custom_badptr");
    bad_ptr["response_mapping"]["status"] = json!("status");
    for (label, definition) in [
        ("missing url", no_url),
        ("bad provider key", bad_key),
        ("in_app channel", bad_channel),
        ("unknown template var", bad_var),
        ("bad json pointer", bad_ptr),
    ] {
        let resp = send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/channels/custom-providers/validate"),
            Some(&admin_key),
            Some(&definition),
        )
        .await?;
        ensure!(
            resp.status == 422,
            "draft {label}: expected 422, got {} {}",
            resp.status,
            resp.text
        );
        ensure!(
            !resp.code().is_empty(),
            "draft {label}: missing safe error code: {}",
            resp.text
        );
    }

    // Create + duplicate + get + list.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&admin_key),
        Some(&acme),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create custom: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["provider"]["provider_key"] == "custom_acme"
            && resp.json["provider"]["status"] == "active",
        "created custom: {}",
        resp.text
    );
    ensure!(
        !resp.text.contains("api_key\":\""),
        "custom create leaked credential values"
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&admin_key),
        Some(&acme),
    )
    .await?;
    ensure!(
        resp.status == 409 && resp.code() == "custom_provider_exists",
        "duplicate custom: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/custom-providers/custom_acme"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "get custom: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["provider"]["provider_key"] == "custom_acme"
            && resp.json["manifest"]["provider_key"] == "custom_acme",
        "get custom body: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["count"] == 1,
        "list custom: {} {}",
        resp.status,
        resp.text
    );

    // Custom provider appears in the channel catalog.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/email/providers"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200
            && resp.json["data"]
                .as_array()
                .is_some_and(|items| items.iter().any(|m| m["provider_key"] == "custom_acme")),
        "custom provider missing from catalog: {}",
        resp.text
    );

    // Patch, validate existing, disable audit, and status transitions.
    let resp = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/channels/custom-providers/custom_acme"),
        Some(&admin_key),
        Some(&json!({"name": "Acme Mail v2", "status": "disabled"})),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "patch custom: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["provider"]["name"] == "Acme Mail v2"
            && resp.json["provider"]["status"] == "disabled",
        "patched custom: {}",
        resp.text
    );
    ensure!(
        audit_count(db, "custom_provider.updated").await? > 0
            && audit_count(db, "custom_provider.disabled").await? > 0,
        "missing custom provider update/disable audits"
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/custom-providers/custom_acme/validate"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["valid"] == true,
        "validate existing GET: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers/custom_acme/validate"),
        Some(&admin_key),
        Some(&json!({"name": "Acme Draft"})),
    )
    .await?;
    ensure!(
        resp.status == 200
            && resp.json["valid"] == true
            && resp.json["manifest"]["name"] == "Acme Draft",
        "validate existing POST: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers/custom_acme/validate"),
        Some(&admin_key),
        Some(&json!({"response_mapping": {"status": "bad-pointer"}})),
    )
    .await?;
    ensure!(
        resp.status == 422,
        "validate existing POST invalid: {} {}",
        resp.status,
        resp.text
    );

    // SSRF and invalid endpoint URLs map to safe codes and fixed details.
    let ssrf = custom_email_definition("custom_ssrf", "https://127.0.0.1/send");
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&admin_key),
        Some(&ssrf),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create ssrf custom: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        Some(&admin_key),
        Some(&json!({
            "provider_key": "custom_ssrf",
            "public_config": {"tenant": "t1"},
            "credentials": {"api_key": "custom-secret-value"}
        })),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "ssrf_blocked",
        "ssrf custom connection: expected 422 ssrf_blocked, got {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["detail"] == "provider endpoint URL is not allowed"
            && !resp.text.contains("127.0.0.1")
            && !resp.text.contains("custom-secret-value"),
        "ssrf error detail must be fixed and secret-free: {}",
        resp.text
    );

    let http_url = custom_email_definition("custom_http", "http://mail.example.test/send");
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&admin_key),
        Some(&http_url),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create http custom: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/email/connections"),
        Some(&admin_key),
        Some(&json!({
            "provider_key": "custom_http",
            "public_config": {"tenant": "t1"},
            "credentials": {"api_key": "custom-secret-value"}
        })),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_endpoint_url",
        "http custom connection: expected 422 invalid_endpoint_url, got {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["detail"] == "provider endpoint URL is not allowed"
            && !resp.text.contains("mail.example.test"),
        "invalid endpoint error detail must be fixed: {}",
        resp.text
    );

    // Delete conflict while referenced, then delete after removing connection.
    let hook = custom_webhook_definition("custom_hook");
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/custom-providers"),
        Some(&admin_key),
        Some(&hook),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create custom hook: {} {}",
        resp.status,
        resp.text
    );
    let (resp, hook_connection) = create_connection(
        &client,
        base,
        &admin_key,
        "webhook",
        &json!({"provider_key": "custom_hook", "name": "Custom hook connection"}),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create custom hook connection: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["connection"]["auth_type"] == "none",
        "custom none auth: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::DELETE,
        &format!("{base}/v1/channels/custom-providers/custom_hook"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 409 && resp.code() == "custom_provider_in_use",
        "delete in-use custom: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::DELETE,
        &format!("{base}/v1/channels/connections/{hook_connection}"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "delete hook connection: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::DELETE,
        &format!("{base}/v1/channels/custom-providers/custom_hook"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 200
            && resp.json["deleted"] == true
            && resp.json["provider_key"] == "custom_hook",
        "delete custom: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/custom-providers/custom_hook"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 404 && resp.code() == "custom_provider_not_found",
        "get deleted custom: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        audit_count(db, "custom_provider.created").await? > 0
            && audit_count(db, "custom_provider.deleted").await? > 0,
        "missing custom provider create/delete audits"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Test 4: OAuth start gate and callback redirects preserve marketing callback
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oauth_start_and_callback_redirects() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db, |_origin| Vec::new()).await?;
    let result = exercise_oauth(&db, &server).await;
    finish(db, server, result).await
}

fn urlencode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

async fn exercise_oauth(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, _read_key) = seed_readers(db).await?;
    let client = http_client()?;

    // Start requires admin and a valid channel.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/oauth/postmark/start?channel=email"),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 401,
        "oauth start unauth: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/oauth/postmark/start"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_channel",
        "oauth start missing channel: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/oauth/postmark/start?channel=in_app_webhook"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_channel",
        "oauth start bad channel: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/oauth/unknown/start?channel=email"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_provider",
        "oauth start unknown provider: {} {}",
        resp.status,
        resp.text
    );
    // No W2 manifest enables OAuth yet.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/channels/oauth/postmark/start?channel=email"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "provider_unsupported_capability",
        "oauth start unsupported: {} {}",
        resp.status,
        resp.text
    );

    // Callback is unauthenticated and never trusts unsigned state.
    let callback = format!("{base}/v1/channels/oauth/callback");
    for query in ["", "?state=", "?state=not-a-signed-token"] {
        let resp = send(
            &client,
            reqwest::Method::GET,
            &format!("{callback}{query}"),
            None,
            None,
        )
        .await?;
        ensure!(
            resp.status == 302
                && resp.location.as_deref()
                    == Some("/channels?oauth=error&code=oauth_state_invalid"),
            "callback {query}: expected state redirect, got {} {:?}",
            resp.status,
            resp.location
        );
    }

    // Valid signed state from W2 helper with the test master key.
    let now = chrono::Utc::now().timestamp();
    let (state, _) = create_oauth_state(
        &[8u8; 32],
        "postmark",
        ChannelKind::Email,
        "api_key:test",
        now,
    )?;
    let encoded = urlencode(&state);
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{callback}?state={encoded}"),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 302
            && resp.location.as_deref()
                == Some(
                    "/channels/email/setup?provider=postmark&oauth=error&code=provider_unsupported_capability"
                ),
        "callback signed unsupported: {} {:?}",
        resp.status,
        resp.location
    );

    let (error_state, _) = create_oauth_state(
        &[8u8; 32],
        "postmark",
        ChannelKind::Email,
        "api_key:test",
        now,
    )?;
    let error_encoded = urlencode(&error_state);
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{callback}?state={error_encoded}&error=access_denied"),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 302
            && resp.location.as_deref()
                == Some(
                    "/channels/email/setup?provider=postmark&oauth=error&code=oauth_exchange_failed"
                ),
        "callback error param: {} {:?}",
        resp.status,
        resp.location
    );

    // Expired state redirects as invalid.
    let (expired, _) = create_oauth_state(
        &[8u8; 32],
        "postmark",
        ChannelKind::Email,
        "api_key:test",
        now - 700,
    )?;
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{callback}?state={}", urlencode(&expired)),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 302
            && resp.location.as_deref() == Some("/channels?oauth=error&code=oauth_state_invalid"),
        "callback expired state: {} {:?}",
        resp.status,
        resp.location
    );

    // Marketing connector OAuth callback keeps its own behavior.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/integrations/oauth/callback"),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 302
            && resp.location.as_deref() == Some("/integrations/setup?oauth_error=missing_state"),
        "marketing callback changed: {} {:?}",
        resp.status,
        resp.location
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Test 5: per-connection callbacks, verification, dedupe, audit, legacy routes
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_callbacks_scoped_verification_and_legacy_routes() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db, |_origin| Vec::new()).await?;
    let result = exercise_callbacks(&db, &server).await;
    finish(db, server, result).await
}

fn sign_svix(secret: &[u8], id: &str, timestamp: i64, body: &[u8]) -> anyhow::Result<String> {
    let mut mac = HmacSha256::new_from_slice(secret)?;
    mac.update(id.as_bytes());
    mac.update(b".");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}

async fn post_callback(
    client: &reqwest::Client,
    url: &str,
    id: &str,
    timestamp: i64,
    signature: &str,
    body: &[u8],
) -> anyhow::Result<Resp> {
    let timestamp_text = timestamp.to_string();
    send_raw(
        client,
        reqwest::Method::POST,
        url,
        None,
        &[
            ("content-type", "application/json"),
            ("svix-id", id),
            ("svix-timestamp", &timestamp_text),
            ("svix-signature", signature),
        ],
        Some(body.to_vec()),
    )
    .await
}

async fn exercise_callbacks(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, _read_key) = seed_readers(db).await?;
    let client = http_client()?;
    let secret = b"super-secret-webhook-key-32bytes".to_vec();
    let signing_secret = base64::engine::general_purpose::STANDARD.encode(&secret);

    let (resp, connection_id) = create_connection(
        &client,
        base,
        &admin_key,
        "email",
        &json!({
            "provider_key": "resend",
            "name": "Resend Callback",
            "public_config": {"from_email": "ops@example.com"},
            "credentials": {
                "api_key": "re_callback_secret",
                "webhook_signing_secret": signing_secret
            }
        }),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create resend callback: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        !resp.text.contains("re_callback_secret") && !resp.text.contains(&signing_secret),
        "create leaked callback credentials"
    );

    let url = format!("{base}/webhooks/providers/resend/{connection_id}");
    let body = serde_json::to_vec(&json!({
        "type": "email.delivered",
        "data": {
            "email_id": "email_123",
            "to": ["user@example.com"],
            "created_at": "2026-12-31T00:00:00Z"
        }
    }))?;
    let timestamp = chrono::Utc::now().timestamp();
    let sig = sign_svix(&secret, "msg_abc", timestamp, &body)?;

    // First delivery applies the event.
    let resp = post_callback(
        &client,
        &url,
        "msg_abc",
        timestamp,
        &format!("v1,{sig}"),
        &body,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "callback success: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["received"] == true
            && resp.json["applied"] == true
            && resp.json["duplicate"] == false
            && resp.json["events"] == 1,
        "callback success body: {}",
        resp.text
    );
    ensure!(
        !resp.text.contains(&signing_secret) && !resp.text.contains("re_callback_secret"),
        "callback response leaked secrets"
    );

    // Replay is a duplicate, still 200 and idempotent.
    let resp = post_callback(
        &client,
        &url,
        "msg_abc",
        timestamp,
        &format!("v1,{sig}"),
        &body,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "callback duplicate: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["applied"] == false && resp.json["duplicate"] == true && resp.json["events"] == 0,
        "callback duplicate body: {}",
        resp.text
    );
    let event_rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT provider, provider_event_id, status FROM delivery.provider_events \
         WHERE connection_id = $1",
    )
    .bind(Uuid::parse_str(&connection_id)?)
    .fetch_all(&db.pool)
    .await?;
    ensure!(
        event_rows.len() == 1
            && event_rows[0]
                == (
                    "resend".to_string(),
                    "msg_abc".to_string(),
                    "processed".to_string()
                ),
        "scoped provider event row: {event_rows:?}"
    );

    // Bad signature -> 401, generic detail, no state mutation.
    let bad_sig = format!(
        "v1,{}",
        base64::engine::general_purpose::STANDARD.encode([0u8; 32])
    );
    let resp = post_callback(&client, &url, "msg_bad_sig", timestamp, &bad_sig, &body).await?;
    ensure!(
        resp.status == 401 && resp.code() == "callback_signature_invalid",
        "bad signature: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["detail"] == "provider signature verification failed",
        "bad signature detail: {}",
        resp.text
    );

    // Wrong provider key -> 400 provider mismatch.
    let wrong_provider_url = format!("{base}/webhooks/providers/postmark/{connection_id}");
    let sig_wrong = sign_svix(&secret, "msg_wrong_provider", timestamp, &body)?;
    let resp = post_callback(
        &client,
        &wrong_provider_url,
        "msg_wrong_provider",
        timestamp,
        &format!("v1,{sig_wrong}"),
        &body,
    )
    .await?;
    ensure!(
        resp.status == 400 && resp.code() == "callback_provider_mismatch",
        "provider mismatch: {} {}",
        resp.status,
        resp.text
    );

    // Unknown connection -> 404.
    let missing = Uuid::new_v4();
    let resp = post_callback(
        &client,
        &format!("{base}/webhooks/providers/resend/{missing}"),
        "msg_missing",
        timestamp,
        &format!("v1,{sig}"),
        &body,
    )
    .await?;
    ensure!(
        resp.status == 404 && resp.code() == "connection_not_found",
        "unknown connection: {} {}",
        resp.status,
        resp.text
    );

    // Malformed payload -> 400 invalid_callback_payload. Use text/plain so the
    // framework's JSON input loader does not reject it before the handler.
    let bad_body = b"not json".to_vec();
    let bad_json_sig = sign_svix(&secret, "msg_bad_json", timestamp, &bad_body)?;
    let timestamp_text = timestamp.to_string();
    let resp = send_raw(
        &client,
        reqwest::Method::POST,
        &url,
        None,
        &[
            ("content-type", "text/plain"),
            ("svix-id", "msg_bad_json"),
            ("svix-timestamp", &timestamp_text),
            ("svix-signature", &format!("v1,{bad_json_sig}")),
        ],
        Some(bad_body),
    )
    .await?;
    ensure!(
        resp.status == 400 && resp.code() == "invalid_callback_payload",
        "malformed payload: {} {}",
        resp.status,
        resp.text
    );

    // Oversized body is rejected before parsing with 413. Keep it valid JSON
    // so the framework's 2 MiB input loader passes it through to the 1 MiB cap.
    let mut oversized = b"{\"x\":\"".to_vec();
    oversized.extend(vec![b'a'; 1_048_600]);
    oversized.extend_from_slice(b"\"}");
    let resp = post_callback(
        &client,
        &url,
        "msg_oversized",
        timestamp,
        "v1,AAAA",
        &oversized,
    )
    .await?;
    ensure!(
        resp.status == 413 && resp.code() == "payload_too_large",
        "oversized callback: {} {}",
        resp.status,
        resp.text
    );

    // Rejected callbacks are audited with IDs/codes only.
    ensure!(
        audit_count(db, "provider_event.rejected").await? >= 4,
        "missing provider_event.rejected audit rows"
    );
    let audits = audit_payload_blob(db).await?;
    ensure!(
        !audits.contains(&signing_secret) && !audits.contains("re_callback_secret"),
        "callback audit leaked credentials"
    );

    // Legacy SES/Twilio webhook routes remain owned by delivery handlers.
    let resp = send_raw(
        &client,
        reqwest::Method::POST,
        &format!("{base}/webhooks/providers/ses"),
        None,
        &[("content-type", "application/json")],
        Some(b"{}".to_vec()),
    )
    .await?;
    ensure!(
        resp.status == 503,
        "legacy SES webhook route changed: {} {}",
        resp.status,
        resp.text
    );
    let resp = send_raw(
        &client,
        reqwest::Method::POST,
        &format!("{base}/webhooks/providers/twilio"),
        None,
        &[("content-type", "application/x-www-form-urlencoded")],
        Some(b"MessageSid=SM1&MessageStatus=delivered".to_vec()),
    )
    .await?;
    ensure!(
        resp.status == 503,
        "legacy Twilio webhook route changed: {} {}",
        resp.status,
        resp.text
    );
    Ok(())
}

//! Real-HTTP integration tests for W5: provider-agnostic sends/templates,
//! canonical channel filters (plus the read-only `in_app_webhook` alias),
//! persisted channel summary in `/console/nav`, marketplace channel cards,
//! governance channel rows/caps, and dashboard send/delivery-log filters.
//! Each test spawns the real `openengage` binary against a fresh database.

use std::net::TcpListener;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use base64::Engine;
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use uuid::Uuid;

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
    for key in [
        "OPENENGAGE_SES_ACCESS_KEY_ID",
        "OPENENGAGE_SES_SECRET_ACCESS_KEY",
        "OPENENGAGE_SES_REGION",
        "OPENENGAGE_SES_FROM_EMAIL",
        "OPENENGAGE_SES_ENDPOINT_URL",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_REGION",
        "TWILIO_ACCOUNT_SID",
        "TWILIO_AUTH_TOKEN",
        "TWILIO_FROM_NUMBER",
        "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON",
        "OPENENGAGE_FCM_SERVER_KEY",
        "OPENENGAGE_APNS_KEY_ID",
        "OPENENGAGE_APNS_TEAM_ID",
        "OPENENGAGE_APNS_BUNDLE_ID",
        "OPENENGAGE_APNS_PRIVATE_KEY",
        "OPENENGAGE_ALLOW_INSECURE_WEBHOOKS",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

async fn spawn_server(db: &TestDb) -> anyhow::Result<ServerProc> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let mut last_err = None;
    for _ in 0..2 {
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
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
                    && resp.status() == 200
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
            Err(elapsed) => last_err = Some(elapsed.into()),
        }
        let _ = child.kill().await;
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("server did not start")))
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
    replayed: bool,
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

async fn send(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    key: Option<&str>,
    idempotency: Option<&str>,
    body: Option<&Value>,
) -> anyhow::Result<Resp> {
    let mut req = client.request(method, url);
    if let Some(key) = key {
        req = req.bearer_auth(key);
    }
    if let Some(idem) = idempotency {
        req = req.header("Idempotency-Key", idem);
    }
    if let Some(value) = body {
        req = req.json(value);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let replayed = resp
        .headers()
        .get("idempotent-replayed")
        .and_then(|v| v.to_str().ok())
        == Some("true");
    let text = resp.text().await.unwrap_or_default();
    let json = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok(Resp {
        status,
        text,
        json,
        replayed,
    })
}

async fn seed_owner(db: &TestDb) -> anyhow::Result<(String, String, String)> {
    let owner = accounts::create_user(
        &db.pool,
        "w5-owner@example.invalid",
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
    Ok((
        admin_key,
        read_key.raw_key,
        "w5-owner@example.invalid".into(),
    ))
}

async fn seed_profile(db: &TestDb, user_id: &str) -> anyhow::Result<()> {
    sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, '{}')")
        .bind(user_id)
        .execute(&db.pool)
        .await?;
    for channel in ["email", "sms", "push", "in_app"] {
        sqlx::query(
            "INSERT INTO identity.consents (user_id, channel, purpose, status, occurred_at) \
             VALUES ($1, $2, 'marketing', 'granted', clock_timestamp())",
        )
        .bind(user_id)
        .bind(channel)
        .execute(&db.pool)
        .await?;
    }
    Ok(())
}

fn page_data(html: &str) -> anyhow::Result<Value> {
    let data = html
        .split_once(r#"<script data-page="app" type="application/json">"#)
        .and_then(|(_, tail)| tail.split_once("</script>"))
        .map(|(page, _)| page)
        .ok_or_else(|| anyhow::anyhow!("missing Inertia page"))?;
    Ok(serde_json::from_str(data)?)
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
        None,
        Some(body),
    )
    .await?;
    let id = resp.json["connection"]["connection_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    Ok((resp, id))
}

async fn test_connection(
    client: &reqwest::Client,
    base: &str,
    admin_key: &str,
    id: &str,
) -> anyhow::Result<Resp> {
    send(
        client,
        reqwest::Method::POST,
        &format!("{base}/v1/channels/connections/{id}/test"),
        Some(admin_key),
        None,
        None,
    )
    .await
}

async fn create_template(
    client: &reqwest::Client,
    base: &str,
    admin_key: &str,
    body: &Value,
) -> anyhow::Result<Resp> {
    send(
        client,
        reqwest::Method::POST,
        &format!("{base}/v1/templates"),
        Some(admin_key),
        None,
        Some(body),
    )
    .await
}

async fn send_message(
    client: &reqwest::Client,
    base: &str,
    admin_key: &str,
    idem: &str,
    body: &Value,
) -> anyhow::Result<Resp> {
    send(
        client,
        reqwest::Method::POST,
        &format!("{base}/v1/messages/send"),
        Some(admin_key),
        Some(idem),
        Some(body),
    )
    .await
}

fn ledger_messages(resp: &Resp) -> anyhow::Result<Vec<&Value>> {
    resp.json["data"]
        .as_array()
        .map(|rows| rows.iter().collect())
        .ok_or_else(|| anyhow::anyhow!("messages data missing: {}", resp.text))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sends_templates_and_canonical_filters() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db).await?;
    let result = exercise_sends_templates(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise_sends_templates(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, read_key, _) = seed_owner(db).await?;
    let client = http_client()?;
    let user_id = format!("usr_{}", Uuid::now_v7().simple());
    seed_profile(db, &user_id).await?;

    // Template channel contract: direct-send only, canonical channels only.
    for bad_channel in ["webhook", "in_app_webhook", "bogus"] {
        let resp = create_template(
            &client,
            base,
            &admin_key,
            &json!({"name": "Bad", "channel": bad_channel, "body": "Hello"}),
        )
        .await?;
        ensure!(
            resp.status == 422 && resp.code() == "invalid_channel",
            "template {bad_channel}: expected 422 invalid_channel, got {} {}",
            resp.status,
            resp.text
        );
    }
    let resp = create_template(
        &client,
        base,
        &admin_key,
        &json!({
            "name": "Bad subject", "channel": "push", "subject": "no", "body": "Hello"
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_payload",
        "push subject rejected: {} {}",
        resp.status,
        resp.text
    );

    let push_template = create_template(
        &client,
        base,
        &admin_key,
        &json!({"name": "Push Hello", "channel": "push", "body": "Hello push"}),
    )
    .await?;
    ensure!(
        push_template.status == 201,
        "create push template: {} {}",
        push_template.status,
        push_template.text
    );
    ensure!(
        push_template.json["connection_id"].is_null(),
        "push template connection_id: {}",
        push_template.text
    );
    let push_template_id = push_template.json["template_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("push template id missing"))?
        .to_string();
    let in_app_template = create_template(
        &client,
        base,
        &admin_key,
        &json!({"name": "In-app Hello", "channel": "in_app", "body": "Hello in-app"}),
    )
    .await?;
    ensure!(
        in_app_template.status == 201,
        "create in_app template: {} {}",
        in_app_template.status,
        in_app_template.text
    );
    let in_app_template_id = in_app_template.json["template_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("in_app template id missing"))?
        .to_string();
    let email_template = create_template(
        &client,
        base,
        &admin_key,
        &json!({
            "name": "Email Hello", "channel": "email", "subject": "Hi", "body": "Hello email"
        }),
    )
    .await?;
    ensure!(
        email_template.status == 201,
        "create email template: {} {}",
        email_template.status,
        email_template.text
    );
    let email_template_id = email_template.json["template_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("email template id missing"))?
        .to_string();

    // Unknown/unsupported provider and unconfigured routes reject before enqueue.
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-no-provider",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "provider_key": "ses"
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_provider",
        "provider wrong channel: expected 422 invalid_provider, got {} {}",
        resp.status,
        resp.text
    );
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-unconfigured",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "provider_key": "expo"
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "channel_not_configured",
        "unconfigured push: expected 422 channel_not_configured, got {} {}",
        resp.status,
        resp.text
    );
    // Webhook direct sends are rejected.
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-webhook",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "webhook"
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_channel",
        "webhook direct send: expected 422 invalid_channel, got {} {}",
        resp.status,
        resp.text
    );

    // Healthy Expo push connections (config-only test, no provider call).
    let (resp, expo_a) =
        create_connection(&client, base, &admin_key, "push", &expo_body("Expo A")).await?;
    ensure!(
        resp.status == 201,
        "create expo A: {} {}",
        resp.status,
        resp.text
    );
    let resp = test_connection(&client, base, &admin_key, &expo_a).await?;
    ensure!(
        resp.status == 200 && resp.json["ok"] == true,
        "test expo A: {} {}",
        resp.status,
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
    let resp = test_connection(&client, base, &admin_key, &expo_b).await?;
    ensure!(
        resp.status == 200 && resp.json["ok"] == true,
        "test expo B: {} {}",
        resp.status,
        resp.text
    );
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
        None,
    )
    .await?;
    ensure!(
        resp.status == 200,
        "disable expo C: {} {}",
        resp.status,
        resp.text
    );

    // Template connection_id validation and persistence.
    let missing = Uuid::now_v7();
    let resp = create_template(
        &client,
        base,
        &admin_key,
        &json!({
            "name": "Missing pin", "channel": "push", "body": "Hello",
            "connection_id": missing
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_not_found",
        "template missing connection: {} {}",
        resp.status,
        resp.text
    );
    let resp = create_template(
        &client,
        base,
        &admin_key,
        &json!({
            "name": "Mismatch pin", "channel": "email", "subject": "Hi", "body": "Hello",
            "connection_id": expo_a
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_channel_mismatch",
        "template mismatch connection: {} {}",
        resp.status,
        resp.text
    );
    let resp = create_template(
        &client,
        base,
        &admin_key,
        &json!({
            "name": "Disabled pin", "channel": "push", "body": "Hello",
            "connection_id": expo_c
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_unhealthy",
        "template disabled connection: {} {}",
        resp.status,
        resp.text
    );

    let pinned_template = create_template(
        &client,
        base,
        &admin_key,
        &json!({
            "name": "Pinned Push", "channel": "push", "body": "Hello pinned",
            "connection_id": expo_a
        }),
    )
    .await?;
    ensure!(
        pinned_template.status == 201,
        "pinned template: {} {}",
        pinned_template.status,
        pinned_template.text
    );
    ensure!(
        pinned_template.json["connection_id"] == expo_a.as_str(),
        "pinned template connection_id: {}",
        pinned_template.text
    );
    let pinned_template_id = pinned_template.json["template_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("pinned template id missing"))?
        .to_string();
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/templates/{pinned_template_id}"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && resp.json["connection_id"] == expo_a.as_str(),
        "get pinned template: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/templates?channel=push"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(resp.status == 200, "list templates push: {}", resp.text);
    let templates = resp.json["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("templates data missing"))?;
    ensure!(
        templates.iter().any(|t| {
            t["template_id"] == pinned_template_id.as_str() && t["connection_id"] == expo_a.as_str()
        }),
        "template list must include persisted connection_id: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/templates?channel=in_app_webhook"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_channel",
        "templates reject alias: {} {}",
        resp.status,
        resp.text
    );

    // Preview renders title/body and connection_id without enqueueing a send.
    let resp = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/templates/{pinned_template_id}/preview"),
        Some(&read_key),
        None,
        Some(&json!({})),
    )
    .await?;
    ensure!(
        resp.status == 200,
        "preview pinned push: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        resp.json["title"] == "Pinned Push"
            && resp.json["body"] == "Hello pinned"
            && resp.json["connection_id"] == expo_a.as_str(),
        "preview shape: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 200 && ledger_messages(&resp)?.is_empty(),
        "preview must not enqueue a send: {}",
        resp.text
    );

    // Send selector validation.
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-both",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "connection_id": expo_a, "provider_key": "expo"
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_payload",
        "mutually exclusive selector: {} {}",
        resp.status,
        resp.text
    );
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-missing-conn",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "connection_id": missing
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_not_found",
        "missing pin: {} {}",
        resp.status,
        resp.text
    );
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-mismatch",
        &json!({
            "user_id": user_id, "template_id": email_template_id, "channel": "email",
            "connection_id": expo_a
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_channel_mismatch",
        "pin channel mismatch: {} {}",
        resp.status,
        resp.text
    );
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-unhealthy",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "connection_id": expo_c
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "connection_unhealthy",
        "disabled pin: {} {}",
        resp.status,
        resp.text
    );

    // Pin send persists connection_id and disables fallback; replay is stable.
    let pin_body = json!({
        "user_id": user_id, "template_id": push_template_id, "channel": "push",
        "connection_id": expo_a
    });
    let pin_send = send_message(&client, base, &admin_key, "w5-pin", &pin_body).await?;
    ensure!(
        pin_send.status == 202,
        "pin send: {} {}",
        pin_send.status,
        pin_send.text
    );
    ensure!(
        pin_send.json["provider"] == "route"
            && pin_send.json["connection_id"] == expo_a.as_str()
            && pin_send.json["allow_fallback"] == false,
        "pin ledger fields: {}",
        pin_send.text
    );
    let pin_message_id = pin_send.json["message_id"].clone();
    let replay = send_message(&client, base, &admin_key, "w5-pin", &pin_body).await?;
    ensure!(
        replay.status == 202 && replay.replayed && replay.json["message_id"] == pin_message_id,
        "pin replay: {} {}",
        replay.status,
        replay.text
    );
    let conflict = send_message(
        &client,
        base,
        &admin_key,
        "w5-pin",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "connection_id": expo_b
        }),
    )
    .await?;
    ensure!(
        conflict.status == 409 && conflict.code() == "idempotency_key_conflict",
        "pin idempotency conflict: {} {}",
        conflict.status,
        conflict.text
    );

    // Provider override restricts to provider, allows fallback, records override.
    let override_send = send_message(
        &client,
        base,
        &admin_key,
        "w5-provider",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "provider_key": "expo"
        }),
    )
    .await?;
    ensure!(
        override_send.status == 202,
        "provider override send: {} {}",
        override_send.status,
        override_send.text
    );
    ensure!(
        override_send.json["provider"] == "expo"
            && override_send.json["connection_id"].is_null()
            && override_send.json["allow_fallback"] == true,
        "provider override ledger fields: {}",
        override_send.text
    );

    // Template default pin applies when no selector key is present.
    let template_default = send_message(
        &client,
        base,
        &admin_key,
        "w5-template-default",
        &json!({
            "user_id": user_id, "template_id": pinned_template_id, "channel": "push"
        }),
    )
    .await?;
    ensure!(
        template_default.status == 202,
        "template default pin: {} {}",
        template_default.status,
        template_default.text
    );
    ensure!(
        template_default.json["connection_id"] == expo_a.as_str()
            && template_default.json["allow_fallback"] == false,
        "template default pin ledger: {}",
        template_default.text
    );
    // Explicit selector key (even null) suppresses the template default pin.
    let selector_suppressed = send_message(
        &client,
        base,
        &admin_key,
        "w5-null-selector",
        &json!({
            "user_id": user_id, "template_id": pinned_template_id, "channel": "push",
            "connection_id": null
        }),
    )
    .await?;
    ensure!(
        selector_suppressed.status == 202,
        "null selector send: {} {}",
        selector_suppressed.status,
        selector_suppressed.text
    );
    ensure!(
        selector_suppressed.json["connection_id"].is_null()
            && selector_suppressed.json["allow_fallback"] == true,
        "null selector suppresses template pin: {}",
        selector_suppressed.text
    );
    // Explicit provider_key suppresses the template pin too.
    let provider_suppressed = send_message(
        &client,
        base,
        &admin_key,
        "w5-provider-suppress",
        &json!({
            "user_id": user_id, "template_id": pinned_template_id, "channel": "push",
            "provider_key": "expo"
        }),
    )
    .await?;
    ensure!(
        provider_suppressed.status == 202
            && provider_suppressed.json["provider"] == "expo"
            && provider_suppressed.json["connection_id"].is_null()
            && provider_suppressed.json["allow_fallback"] == true,
        "provider suppresses template pin: {} {}",
        provider_suppressed.status,
        provider_suppressed.text
    );

    // In-app direct send uses the built-in connectionless route.
    let in_app_send = send_message(
        &client,
        base,
        &admin_key,
        "w5-in-app",
        &json!({
            "user_id": user_id, "template_id": in_app_template_id, "channel": "in_app"
        }),
    )
    .await?;
    ensure!(
        in_app_send.status == 202,
        "in_app send: {} {}",
        in_app_send.status,
        in_app_send.text
    );
    ensure!(
        in_app_send.json["provider"] == "route"
            && in_app_send.json["connection_id"].is_null()
            && in_app_send.json["allow_fallback"] == true,
        "in_app ledger fields: {}",
        in_app_send.text
    );

    // Legacy email send still enqueues when no persisted email connections exist.
    let email_send = send_message(
        &client,
        base,
        &admin_key,
        "w5-email-legacy",
        &json!({
            "user_id": user_id, "template_id": email_template_id, "channel": "email"
        }),
    )
    .await?;
    ensure!(
        email_send.status == 202,
        "legacy email send: {} {}",
        email_send.status,
        email_send.text
    );

    // Canonical filters + provider/connection filters + read-only alias.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages?channel=push"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(resp.status == 200, "messages push: {}", resp.text);
    let push_rows = ledger_messages(&resp)?;
    ensure!(
        !push_rows.is_empty() && push_rows.iter().all(|row| row["channel"] == "push"),
        "push channel filter: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages?channel=in_app_webhook"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(resp.status == 200, "messages alias: {}", resp.text);
    let alias_rows = ledger_messages(&resp)?;
    ensure!(
        !alias_rows.is_empty()
            && alias_rows
                .iter()
                .all(|row| row["channel"] == "in_app" || row["channel"] == "webhook")
            && alias_rows.iter().any(|row| row["channel"] == "in_app"),
        "in_app_webhook alias rows: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages?channel=bogus"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_channel",
        "messages invalid channel: {} {}",
        resp.status,
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages?provider=expo"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    let provider_rows = ledger_messages(&resp)?;
    ensure!(
        provider_rows.len() >= 2
            && provider_rows.iter().all(|row| {
                row["provider"] == "expo"
                    || row["connection_id"] == expo_a.as_str()
                    || row["connection_id"] == expo_b.as_str()
            }),
        "provider filter rows: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages?connection_id={expo_a}"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    let connection_rows = ledger_messages(&resp)?;
    ensure!(
        connection_rows.len() == 2
            && connection_rows
                .iter()
                .all(|row| row["connection_id"] == expo_a.as_str()),
        "connection filter rows: {}",
        resp.text
    );
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/messages?connection_id=not-a-uuid"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "invalid_payload",
        "invalid connection filter: {} {}",
        resp.status,
        resp.text
    );

    // Dashboard sends page consumes canonical filters and exposes ledger routing.
    let html = client
        .get(format!("{base}/sends?channel=push&provider=expo"))
        .bearer_auth(&read_key)
        .send()
        .await?
        .text()
        .await?;
    let page = page_data(&html)?;
    ensure!(
        page["component"] == "Dashboard/Sends",
        "sends component: {}",
        page["component"]
    );
    ensure!(
        page["props"]["filters"]["provider"] == "expo"
            && page["props"]["filters"]["channel"] == "push",
        "sends filters: {}",
        page["props"]["filters"]
    );
    let sends = page["props"]["sends"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("sends data missing"))?;
    ensure!(
        !sends.is_empty()
            && sends.iter().all(|row| {
                row["provider"] == "expo"
                    || row["connection_id"] == expo_a.as_str()
                    || row["connection_id"] == expo_b.as_str()
            }),
        "sends filtered rows: {sends:?}"
    );
    let html = client
        .get(format!("{base}/sends?channel=in_app_webhook"))
        .bearer_auth(&read_key)
        .send()
        .await?
        .text()
        .await?;
    let page = page_data(&html)?;
    ensure!(
        page["props"]["filters"]["channel"] == "in_app_webhook",
        "sends alias filter echo: {}",
        page["props"]["filters"]
    );
    let alias_sends = page["props"]["sends"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("alias sends data missing"))?;
    ensure!(
        alias_sends.iter().any(|row| row["channel"] == "in_app")
            && alias_sends
                .iter()
                .all(|row| { row["channel"] == "in_app" || row["channel"] == "webhook" }),
        "sends alias rows: {alias_sends:?}"
    );
    let html = client
        .get(format!("{base}/sends?channel=bogus"))
        .bearer_auth(&read_key)
        .send()
        .await?;
    ensure!(
        html.status() == 422,
        "sends invalid channel: {}",
        html.status()
    );

    // Delivery logs page enriches send rows and applies provider/connection filters.
    let html = client
        .get(format!(
            "{base}/delivery-logs?channel=push&provider=expo&limit=50"
        ))
        .bearer_auth(&read_key)
        .send()
        .await?
        .text()
        .await?;
    let page = page_data(&html)?;
    ensure!(
        page["component"] == "Dashboard/DeliveryLogs",
        "delivery logs component: {}",
        page["component"]
    );
    ensure!(
        page["props"]["filters"]["provider"] == "expo"
            && page["props"]["filters"]["channel"] == "push",
        "delivery logs filters: {}",
        page["props"]["filters"]
    );
    let logs = page["props"]["deliveries"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("delivery logs data missing"))?;
    ensure!(
        !logs.is_empty()
            && logs.iter().all(|row| {
                row["source"] == "send"
                    && row["channel"] == "push"
                    && (row["provider"] == "expo"
                        || row["connection_id"] == expo_a.as_str()
                        || row["connection_id"] == expo_b.as_str())
                    && row.get("allow_fallback").is_some_and(Value::is_boolean)
            }),
        "delivery logs filtered rows: {logs:?}"
    );
    let total = page["props"]["summary"]["total"].as_i64().unwrap_or(-1);
    ensure!(
        total == logs.len() as i64,
        "filtered totals must match rows: total={total} rows={}",
        logs.len()
    );
    let html = client
        .get(format!(
            "{base}/delivery-logs?channel=push&connection_id={expo_a}"
        ))
        .bearer_auth(&read_key)
        .send()
        .await?
        .text()
        .await?;
    let page = page_data(&html)?;
    let logs = page["props"]["deliveries"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("delivery logs connection data missing"))?;
    ensure!(
        logs.len() == 2
            && logs
                .iter()
                .all(|row| row["connection_id"] == expo_a.as_str()),
        "delivery logs connection filter: {logs:?}"
    );
    let resp = client
        .get(format!(
            "{base}/delivery-logs?channel=in_app_webhook&limit=50"
        ))
        .bearer_auth(&read_key)
        .send()
        .await?;
    ensure!(resp.status() == 200, "delivery logs alias status");
    let page = page_data(&resp.text().await?)?;
    let logs = page["props"]["deliveries"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("delivery logs alias data missing"))?;
    ensure!(
        logs.iter().any(|row| row["channel"] == "in_app")
            && logs
                .iter()
                .all(|row| { row["channel"] == "in_app" || row["channel"] == "webhook" }),
        "delivery logs alias rows: {logs:?}"
    );
    let resp = client
        .get(format!("{base}/delivery-logs?channel=bogus"))
        .bearer_auth(&read_key)
        .send()
        .await?;
    ensure!(
        resp.status() == 422,
        "delivery logs invalid channel: {}",
        resp.status()
    );

    // Disabling every healthy push connection yields a safe no_healthy_provider.
    for id in [&expo_a, &expo_b] {
        let resp = send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/channels/connections/{id}/disable"),
            Some(&admin_key),
            None,
            None,
        )
        .await?;
        ensure!(
            resp.status == 200,
            "disable {id}: {} {}",
            resp.status,
            resp.text
        );
    }
    let resp = send_message(
        &client,
        base,
        &admin_key,
        "w5-no-healthy",
        &json!({
            "user_id": user_id, "template_id": push_template_id, "channel": "push",
            "provider_key": "expo"
        }),
    )
    .await?;
    ensure!(
        resp.status == 422 && resp.code() == "no_healthy_provider",
        "no healthy provider: {} {}",
        resp.status,
        resp.text
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nav_marketplace_governance_and_webhooks() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db).await?;
    let result = exercise_surfaces(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise_surfaces(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (admin_key, read_key, owner_email) = seed_owner(db).await?;
    let client = http_client()?;

    // Connected push connection (verified).
    let (resp, expo) =
        create_connection(&client, base, &admin_key, "push", &expo_body("Expo")).await?;
    ensure!(
        resp.status == 201,
        "create expo: {} {}",
        resp.status,
        resp.text
    );
    let resp = test_connection(&client, base, &admin_key, &expo).await?;
    ensure!(
        resp.status == 200 && resp.json["ok"] == true,
        "test expo: {} {}",
        resp.status,
        resp.text
    );
    // Pending email connection (credentials saved, not yet tested).
    let (resp, resend) = create_connection(
        &client,
        base,
        &admin_key,
        "email",
        &json!({
            "provider_key": "resend",
            "name": "Resend",
            "public_config": {"from_email": "ops@example.com"},
            "credentials": {
                "api_key": "re_secret_w5",
                "webhook_signing_secret": base64::engine::general_purpose::STANDARD
                    .encode(b"0123456789abcdef0123456789abcdef")
            }
        }),
    )
    .await?;
    ensure!(
        resp.status == 201,
        "create resend: {} {}",
        resp.status,
        resp.text
    );
    ensure!(
        !resp.text.contains("re_secret_w5") && !resp.text.contains("whsec_w5"),
        "create resend leaked secret"
    );
    let _ = resend;

    // Signed webhook destinations: one active passed, one disabled.
    sqlx::query(
        "INSERT INTO delivery.destinations \
         (name, endpoint_url, status, signing_secret_ciphertext, signing_secret_nonce, \
          event_types, last_tested_at, last_test_status) VALUES \
         ('Active Hook', 'https://example.test/hook', 'active', '\\x00'::bytea, \
          '\\x000000000000000000000000'::bytea, ARRAY['journey.entered'], now(), 'passed'), \
         ('Disabled Hook', 'https://example.test/off', 'disabled', '\\x00'::bytea, \
          '\\x000000000000000000000000'::bytea, ARRAY['journey.entered'], NULL, NULL)",
    )
    .execute(&db.pool)
    .await?;

    // /console/nav derives counts/status/default/logo from persisted summary only.
    let resp = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/console/nav"),
        Some(&read_key),
        None,
        None,
    )
    .await?;
    ensure!(resp.status == 200, "nav: {} {}", resp.status, resp.text);
    let nav = &resp.json;
    ensure!(
        nav["summary"]["channels_total"] == 5
            && nav["summary"]["provider_channels_total"] == 4
            && nav["summary"]["provider_channels_configured"] == 3
            && nav["summary"]["provider_channels_verified"] == 2
            && nav["summary"]["channels_connected"] == 3
            && nav["summary"]["channels_unverified"] == 1,
        "nav summary counts: {}",
        nav["summary"]
    );
    let channels = nav["channels"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("nav channels missing: {}", resp.text))?;
    ensure!(channels.len() == 5, "nav channel count: {}", channels.len());
    let chan = |name: &str| -> anyhow::Result<&Value> {
        channels
            .iter()
            .find(|row| row["channel"] == name)
            .ok_or_else(|| anyhow::anyhow!("nav missing channel {name}"))
    };
    let push = chan("push")?;
    ensure!(
        push["key"] == "push"
            && push["status"] == "connected"
            && push["default_provider_key"] == "expo"
            && push["default_provider"]["provider_key"] == "expo"
            && push["logo_key"] == "expo"
            && push["detail"]
                .as_str()
                .is_some_and(|detail| detail.contains("1 connected provider")),
        "nav push row: {push}"
    );
    let email = chan("email")?;
    ensure!(
        email["status"] == "configured_unverified"
            && email["default_provider_key"] == "resend"
            && email["detail"]
                .as_str()
                .is_some_and(|detail| detail.contains("not verified")),
        "nav email row: {email}"
    );
    let sms = chan("sms")?;
    ensure!(
        sms["status"] == "not_configured" && sms["connected"] == false,
        "nav sms row: {sms}"
    );
    let in_app = chan("in_app")?;
    ensure!(
        in_app["status"] == "builtin"
            && in_app["builtin"] == true
            && in_app["default_provider_key"] == "openengage_in_app",
        "nav in_app row: {in_app}"
    );
    let webhook = chan("webhook")?;
    ensure!(
        webhook["status"] == "connected"
            && webhook["webhook_bridge"]["active_destinations"] == 1
            && webhook["webhook_bridge"]["total_destinations"] == 2,
        "nav webhook row: {webhook}"
    );
    ensure!(
        !resp.text.contains("re_secret_w5") && !resp.text.contains("whsec_w5"),
        "nav leaked secrets"
    );

    // Marketplace channel cards use manifest/summary evidence and deep links.
    let html = client
        .get(format!("{base}/integrations"))
        .bearer_auth(&read_key)
        .send()
        .await?
        .text()
        .await?;
    ensure!(
        !html.contains("re_secret_w5") && !html.contains("whsec_w5"),
        "integrations page leaked secrets"
    );
    let page = page_data(&html)?;
    let cards = page["props"]["integrations"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("integrations data missing"))?;
    ensure!(
        cards.len() == 7,
        "marketplace builtin cards: {}",
        cards.len()
    );
    let card = |id: &str| -> anyhow::Result<&Value> {
        cards
            .iter()
            .find(|card| card["id"] == id)
            .ok_or_else(|| anyhow::anyhow!("marketplace missing card {id}"))
    };
    let push_card = card("push-notifications")?;
    ensure!(
        push_card["channel"] == "push"
            && push_card["provider_key"] == "expo"
            && push_card["status"] == "connected"
            && push_card["ui_status"] == "connected"
            && push_card["logo_key"] == "expo"
            && push_card["action_href"] == "/channels/push/setup"
            && push_card["manifest"].is_object()
            && push_card["manifest"].get("setup_fields").is_none()
            && push_card["manifest"].get("config_schema").is_none(),
        "push marketplace card: {push_card}"
    );
    let email_card = card("ses-email")?;
    ensure!(
        email_card["status"] == "configured_unverified"
            && email_card["ui_status"] == "configured_unverified"
            && email_card["provider_key"] == "resend"
            && email_card["action_href"] == "/channels/email/setup",
        "email marketplace card: {email_card}"
    );
    let sms_card = card("twilio-sms")?;
    ensure!(
        sms_card["status"] == "not_configured"
            && sms_card["ui_status"] == "not_connected"
            && sms_card["provider_key"] == "twilio"
            && sms_card["logo_key"] == "twilio",
        "sms marketplace card: {sms_card}"
    );
    let in_app_card = card("in-app-messages")?;
    ensure!(
        in_app_card["status"] == "available"
            && in_app_card["ui_status"] == "builtin"
            && in_app_card["action_href"] == "/delivery-logs?channel=in_app",
        "in_app marketplace card: {in_app_card}"
    );
    let webhook_card = card("signed-webhooks")?;
    ensure!(
        webhook_card["status"] == "configured"
            && webhook_card["verification"] == "last_test_delivered"
            && webhook_card["status_detail"]
                .as_str()
                .is_some_and(|detail| detail.contains("1 active") && detail.contains("1 disabled")),
        "webhook marketplace card: {webhook_card}"
    );
    let summary = &page["props"]["summary"];
    ensure!(
        summary["connected_apps"].is_number()
            && summary["channels_total"] == 5
            && summary["provider_channels_configured"] == 3
            && summary["provider_channels_verified"] == 2
            && summary["attention"]["channels"] == 0,
        "integrations summary: {summary}"
    );
    let text = page["props"]["integrations"].to_string();
    for forbidden in [
        "setup_fields",
        "config_schema",
        "credentials_ciphertext",
        "re_secret_w5",
        "whsec_w5",
    ] {
        ensure!(
            !text.contains(forbidden),
            "marketplace manifest leaked {forbidden}"
        );
    }

    // Governance page renders all five channels and read-only delivery caps.
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.caps.channel.sms', \
         '{\"max\":7,\"window\":\"P1D\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&db.pool)
    .await?;
    let html = client
        .get(format!("{base}/usage"))
        .bearer_auth(&read_key)
        .send()
        .await?
        .text()
        .await?;
    let page = page_data(&html)?;
    let gov_channels = page["props"]["channels"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("governance channels missing"))?;
    ensure!(
        gov_channels.len() == 5
            && gov_channels.iter().all(|row| row["key"]
                .as_str()
                .is_some_and(|k| k == row["channel"].as_str().unwrap_or(""))),
        "governance channel rows: {gov_channels:?}"
    );
    let gov = |name: &str| -> anyhow::Result<&Value> {
        gov_channels
            .iter()
            .find(|row| row["channel"] == name)
            .ok_or_else(|| anyhow::anyhow!("governance missing channel {name}"))
    };
    ensure!(
        gov("push")?["status"] == "connected"
            && gov("push")?["source"] == "persisted connection"
            && gov("in_app")?["status"] == "builtin"
            && gov("in_app")?["source"] == "builtin"
            && gov("webhook")?["source"] == "database (signed webhook destinations)",
        "governance channel sources/statuses: {gov_channels:?}"
    );
    let rows = page["props"]["limit_rows"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("limit rows missing"))?;
    let cap = |key: &str| -> anyhow::Result<&Value> {
        rows.iter()
            .find(|row| row["key"] == key)
            .ok_or_else(|| anyhow::anyhow!("missing limit row {key}"))
    };
    for (key, default_value, value) in [
        ("delivery.caps.global", 5, 5),
        ("delivery.caps.channel.email", 5, 5),
        ("delivery.caps.channel.sms", 2, 7),
        ("delivery.caps.channel.push", 5, 5),
        ("delivery.caps.channel.in_app", 5, 5),
        ("delivery.caps.channel.webhook", 5, 5),
    ] {
        let row = cap(key)?;
        ensure!(
            row["default_value"] == default_value
                && row["value"] == value
                && row["mutable"] == false
                && row["enforced"] == true,
            "cap row {key}: {row}"
        );
    }
    ensure!(
        cap("delivery.caps.channel.sms")?["source"] == "app.settings",
        "sms cap source: {}",
        cap("delivery.caps.channel.sms")?
    );
    ensure!(
        cap("delivery.caps.channel.email")?["source"] == "contract default",
        "email cap source: {}",
        cap("delivery.caps.channel.email")?
    );
    ensure!(
        cap("delivery.caps.global")?["enforcement"]
            .as_str()
            .is_some_and(|value| value.contains("SendPolicyGate")),
        "cap enforcement: {}",
        cap("delivery.caps.global")?
    );

    // Channel limit mutation validates canonical writes and rejects the alias.
    let login = client
        .post(format!("{base}/console/login"))
        .form(&[
            ("email", owner_email.as_str()),
            ("password", "local-only-fixture"),
        ])
        .send()
        .await?;
    ensure!(login.status() == 200, "owner login: {}", login.status());
    let login = client
        .post(format!("{base}/console/login"))
        .form(&[
            ("email", owner_email.as_str()),
            ("password", "local-only-fixture"),
        ])
        .send()
        .await?;
    let cookie = login
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .map(str::trim)
        .find(|part| part.starts_with("oe_session="))
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("missing session cookie"))?;
    let session: Value = client
        .get(format!("{base}/console/session"))
        .header("cookie", &cookie)
        .send()
        .await?
        .json()
        .await?;
    let csrf = session["csrf"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing csrf"))?
        .to_string();
    let resp = client
        .put(format!("{base}/console/channel-limits/in_app_webhook"))
        .header("cookie", &cookie)
        .header("x-csrf-token", &csrf)
        .json(&json!({"rate_per_second": 10, "concurrency": 2, "expected_version": 1}))
        .send()
        .await?;
    ensure!(
        resp.status() == 422,
        "channel limit alias rejected: {}",
        resp.status()
    );
    let limit = page["props"]["channel_limits"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["channel"] == "webhook"))
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("webhook channel limit missing"))?;
    let version = limit["version"].as_i64().unwrap_or(1);
    let resp = client
        .put(format!("{base}/console/channel-limits/webhook"))
        .header("cookie", &cookie)
        .header("x-csrf-token", &csrf)
        .json(&json!({"rate_per_second": 60, "concurrency": 5, "expected_version": version}))
        .send()
        .await?;
    ensure!(
        resp.status() == 200,
        "canonical channel limit update: {} {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );
    Ok(())
}

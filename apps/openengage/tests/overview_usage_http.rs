//! Overview renders only usage counters, while Governance and `/v1/usage`
//! retain exact profile and event totals.

use anyhow::{Context, bail, ensure};
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::process::{Child, Command};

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
    use base64::Engine;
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
    cmd
}

async fn spawn_server(db: &TestDb) -> anyhow::Result<ServerProc> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let mut last_err = None;
    for _ in 0..2 {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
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

fn page_data(html: &str) -> anyhow::Result<Value> {
    let data = html
        .split_once(r#"<script data-page="app" type="application/json">"#)
        .and_then(|(_, tail)| tail.split_once("</script>"))
        .map(|(page, _)| page)
        .ok_or_else(|| anyhow::anyhow!("missing Inertia page payload"))?;
    Ok(serde_json::from_str(data)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overview_loads_counters_only_while_governance_and_api_stay_exact() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db).await?;
    let result = exercise(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let owner = accounts::create_user(
        &db.pool,
        "owner@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let read_key =
        accounts::create_api_key(&db.pool, "reader", &["read".into()], owner, None).await?;
    sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_overview_counter_test')")
        .execute(&db.pool)
        .await?;
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
         VALUES (clock_timestamp(), uuidv7(), 'usr_overview_counter_test', 'page_viewed')",
    )
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO app.usage_counters \
           (counter_key, bucket_kind, bucket_start, shard, value, expires_at) \
         VALUES ('ingest.events.1m', '1m', date_trunc('hour', clock_timestamp()), 0, 42, \
                 clock_timestamp() + interval '1 hour')",
    )
    .execute(&db.pool)
    .await?;

    let base = server.base_url.clone();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let get = |path: String| {
        client
            .get(format!("{base}{path}"))
            .bearer_auth(&read_key.raw_key)
            .send()
    };

    let resp = get("/console/overview".to_string()).await?;
    let status = resp.status().as_u16();
    let html = resp.text().await?;
    ensure!(
        status == 200,
        "overview: expected 200, got {status}: {html}"
    );
    let page = page_data(&html)?;
    let usage = page["props"]["usage"]
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("overview usage missing: {}", page["props"]))?;
    ensure!(
        usage.len() == 1 && usage.contains_key("counters"),
        "overview usage must contain only counters: {usage:?}"
    );
    let counters = usage["counters"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("overview counters missing: {usage:?}"))?;
    ensure!(
        counters.len() == 1
            && counters[0]["counter_key"] == json!("ingest.events.1m")
            && counters[0]["used"] == json!(42),
        "overview counters: {counters:?}"
    );

    let resp = get("/usage".to_string()).await?;
    let status = resp.status().as_u16();
    let html = resp.text().await?;
    ensure!(status == 200, "/usage: expected 200, got {status}: {html}");
    let governance = page_data(&html)?;
    let usage = &governance["props"]["usage"];
    ensure!(
        usage["profiles_total"] == json!(1) && usage["events_total"] == json!(1),
        "/usage: exact totals changed: {usage}"
    );
    ensure!(
        usage["counters"][0]["used"] == json!(42),
        "/usage: counters changed: {usage}"
    );

    let resp = get("/v1/usage".to_string()).await?;
    let status = resp.status().as_u16();
    let usage: Value = resp.json().await?;
    ensure!(
        status == 200,
        "/v1/usage: expected 200, got {status}: {usage}"
    );
    ensure!(
        usage["profiles_total"] == json!(1) && usage["events_total"] == json!(1),
        "/v1/usage: exact totals changed: {usage}"
    );
    ensure!(
        usage["counters"][0]["used"] == json!(42),
        "/v1/usage: counters changed: {usage}"
    );

    // Exact event totals require the event store; Overview does not.
    sqlx::query("DROP TABLE events.events CASCADE")
        .execute(&db.pool)
        .await?;

    let resp = get("/console/overview".to_string()).await?;
    let status = resp.status().as_u16();
    let html = resp.text().await?;
    ensure!(
        status == 200,
        "overview without event store: expected 200, got {status}: {html}"
    );
    let page = page_data(&html)?;
    ensure!(
        page["props"]["usage"]["counters"][0]["used"] == json!(42),
        "overview counters after dropping events: {}",
        page["props"]["usage"]
    );
    ensure!(
        page["props"]["usage"].get("events_total").is_none()
            && page["props"]["usage"].get("profiles_total").is_none(),
        "overview introduced totals: {}",
        page["props"]["usage"]
    );

    for path in ["/usage", "/v1/usage"] {
        let resp = get(path.to_string()).await?;
        ensure!(
            resp.status().as_u16() == 500,
            "{path}: exact totals must still fail when event count is unavailable"
        );
    }
    Ok(())
}

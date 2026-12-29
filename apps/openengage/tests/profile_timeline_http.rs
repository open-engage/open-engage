//! Real-HTTP profile timeline checks: malformed event dates return 422, filters
//! survive the round trip into form defaults, and sends paginate via the
//! existing signed cursor.

use anyhow::{Context, bail, ensure};
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::Value;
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
async fn profile_event_filters_validate_and_sends_paginate() -> anyhow::Result<()> {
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
    let user_id = "usr_00000000000000000000000000000001";
    sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ($1)")
        .bind(user_id)
        .execute(&db.pool)
        .await?;
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES \
         ('2026-12-29T10:00:00Z', uuidv7(), $1, 'order_completed'), \
         ('2026-12-28T10:00:00Z', uuidv7(), $1, 'page_viewed')",
    )
    .bind(user_id)
    .execute(&db.pool)
    .await?;
    for n in 0..55 {
        let message_id = format!("{:064x}", 1000 + n);
        let idem = format!("api:{message_id}");
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
             (message_id, user_id, channel, origin, idempotency_key, provider, status, attempts, created_at, updated_at, delivered_at) \
             VALUES ($1, $2, 'email', 'api', $3, 'ses', 'delivered', 1, \
                     timestamp with time zone '2026-12-29T10:00:00Z' - make_interval(secs => $4), \
                     timestamp with time zone '2026-12-29T10:00:00Z', \
                     timestamp with time zone '2026-12-29T10:00:00Z')",
        )
        .bind(&message_id)
        .bind(user_id)
        .bind(&idem)
        .bind(n)
        .execute(&db.pool)
        .await?;
    }
    let base = server.base_url.clone();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    {
        let get = |path: String| {
            client
                .get(format!("{base}{path}"))
                .bearer_auth(&read_key.raw_key)
                .send()
        };

        // Malformed dates reject explicitly (422) instead of showing all events.
        for query in ["from=yesterday", "to=2026-99-99T00:00:00Z"] {
            let resp = get(format!("/profiles/{user_id}?{query}")).await?;
            let status = resp.status().as_u16();
            let html = resp.text().await?;
            ensure!(
                status == 422,
                "bad date {query}: expected 422, got {status}"
            );
            let page = page_data(&html)?;
            ensure!(
                page["props"]["error"]["code"] == "invalid_filter",
                "bad date {query}: error code {page}"
            );
        }

        // Valid filters stay in props so the form defaults remain populated.
        let resp = get(format!(
            "/profiles/{user_id}?type=order_completed&from=2026-12-29T00:00:00Z&to=2026-12-30T00:00:00Z"
        ))
        .await?;
        let status = resp.status().as_u16();
        let html = resp.text().await?;
        ensure!(
            status == 200,
            "filtered profile: expected 200, got {status}: {html}"
        );
        let page = page_data(&html)?;
        ensure!(
            page["props"]["filters"]["type"] == "order_completed"
                && page["props"]["filters"]["from"] == "2026-12-29T00:00:00Z"
                && page["props"]["filters"]["to"] == "2026-12-30T00:00:00Z",
            "filters not returned: {}",
            page["props"]["filters"]
        );
        let events = page["props"]["events"]["data"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("events missing: {page}"))?;
        ensure!(
            events.len() == 1 && events[0]["type"] == "order_completed",
            "events: {events:?}"
        );

        // Sends default page is bounded and exposes a signed cursor; following
        // the cursor returns the remaining rows instead of silently hiding them.
        let resp = get(format!("/profiles/{user_id}")).await?;
        let status = resp.status().as_u16();
        let html = resp.text().await?;
        ensure!(
            status == 200,
            "profile sends: expected 200, got {status}: {html}"
        );
        let page = page_data(&html)?;
        let first_sends = page["props"]["sends"]["data"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("sends missing: {page}"))?;
        ensure!(
            first_sends.len() == 50,
            "first sends page len {}",
            first_sends.len()
        );
        let cursor = page["props"]["sends"]["next_cursor"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("sends next_cursor missing: {page}"))?
            .to_string();
        let encoded: String = cursor
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                other => format!("%{other:02X}"),
            })
            .collect();
        let resp = get(format!("/profiles/{user_id}?cursor={encoded}")).await?;
        let status = resp.status().as_u16();
        let html = resp.text().await?;
        ensure!(
            status == 200,
            "profile sends page 2: expected 200, got {status}: {html}"
        );
        let page = page_data(&html)?;
        let second_sends = page["props"]["sends"]["data"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("sends page 2 missing: {page}"))?;
        ensure!(
            second_sends.len() == 5,
            "second sends page len {}",
            second_sends.len()
        );
        ensure!(
            page["props"]["sends"]["next_cursor"].is_null(),
            "last sends page must not expose a cursor: {}",
            page["props"]["sends"]
        );
        let first_ids: Vec<&str> = first_sends
            .iter()
            .filter_map(|row| row["message_id"].as_str())
            .collect();
        ensure!(
            second_sends
                .iter()
                .filter_map(|row| row["message_id"].as_str())
                .all(|id| !first_ids.contains(&id)),
            "send pages must not overlap"
        );
        Ok(())
    }
}

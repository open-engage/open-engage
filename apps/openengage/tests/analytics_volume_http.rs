//! Authenticated event-volume report over real app HTTP and PG18:
//! read scope, strict bounds, dense UTC buckets, rollup-backed counts,
//! PostgreSQL-only response shape, and 503 when rollup storage fails.

use std::time::Duration;

use anyhow::{Context, bail, ensure};
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::process::{Child, Command};
use uuid::Uuid;

type TestResult<T = ()> = anyhow::Result<T>;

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

async fn spawn_server(db: &TestDb) -> TestResult<ServerProc> {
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
            Ok(Err(error)) => last_err = Some(error),
            Err(elapsed) => last_err = Some(elapsed.into()),
        }
        let _ = child.kill().await;
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("server did not start")))
}

async fn finish<T>(db: TestDb, mut server: ServerProc, result: TestResult<T>) -> TestResult<T> {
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

async fn keys(db: &TestDb) -> TestResult<(String, String)> {
    let owner = accounts::create_user(
        &db.pool,
        "owner@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let read =
        accounts::create_api_key(&db.pool, "analytics-read", &["read".into()], owner, None).await?;
    let ingest = accounts::create_api_key(
        &db.pool,
        "ingest-only",
        &["ingest:write".into()],
        owner,
        None,
    )
    .await?;
    Ok((read.raw_key, ingest.raw_key))
}

async fn get_volume(
    client: &reqwest::Client,
    origin: &str,
    key: Option<&str>,
    query: &str,
) -> TestResult<(u16, Value)> {
    let mut request = client.get(format!("{origin}/v1/analytics/event-volume{query}"));
    if let Some(key) = key {
        request = request.bearer_auth(key);
    }
    let response = request.send().await?;
    let status = response.status().as_u16();
    let text = response.text().await?;
    let body = serde_json::from_str(&text)
        .with_context(|| format!("response not JSON (status {status}): {text}"))?;
    Ok((status, body))
}

async fn seed_event(pool: &PgPool, bucket: i64, source: &str) -> TestResult<()> {
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
         VALUES (to_timestamp($1::bigint), $2, $3, 'test_event', $4)",
    )
    .bind(bucket)
    .bind(Uuid::now_v7())
    .bind(format!("usr_{}", Uuid::now_v7().simple()))
    .bind(source)
    .execute(pool)
    .await?;
    Ok(())
}

fn bucket_at(body: &Value, index: usize) -> TestResult<&Value> {
    body["buckets"]
        .get(index)
        .ok_or_else(|| anyhow::anyhow!("missing bucket {index}: {body}"))
}

fn assert_counts(
    body: &Value,
    index: usize,
    bucket: i64,
    http: i64,
    batch: i64,
    sdk: i64,
    imported: i64,
) -> TestResult<()> {
    let row = bucket_at(body, index)?;
    ensure!(
        row["bucket"] == json!(bucket)
            && row["http"] == json!(http)
            && row["batch"] == json!(batch)
            && row["sdk"] == json!(sdk)
            && row["imported"] == json!(imported),
        "bucket {index} mismatch: {row}"
    );
    Ok(())
}

fn assert_report_shape(body: &Value) -> TestResult<()> {
    let object = body
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("report is not an object: {body}"))?;
    ensure!(
        object.len() == 4
            && object.contains_key("start")
            && object.contains_key("end")
            && object.contains_key("hours")
            && object.contains_key("buckets"),
        "unexpected report keys: {:?}",
        object.keys().collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_volume_auth_bounds_dense_counts_and_shape() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db).await?;
    let result: TestResult = async {
        let (read_key, ingest_key) = keys(&db).await?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;

        let (status, body) = get_volume(&client, &server.base_url, None, "?hours=3").await?;
        ensure!(
            status == 401 && body["code"] == "missing_credentials",
            "{body}"
        );
        let (status, body) = get_volume(
            &client,
            &server.base_url,
            Some("oe_test_unknown_key_12345678"),
            "?hours=3",
        )
        .await?;
        ensure!(status == 401 && body["code"] == "invalid_api_key", "{body}");
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&ingest_key), "?hours=3").await?;
        ensure!(
            status == 403 && body["code"] == "insufficient_scope",
            "{body}"
        );
        for query in [
            "?hours=0",
            "?hours=721",
            "?hours=abc",
            "?hours=-1",
            "?hours=1.5",
            "?hours=+24",
            "?hours=",
        ] {
            let (status, body) =
                get_volume(&client, &server.base_url, Some(&read_key), query).await?;
            ensure!(
                status == 422
                    && body["code"] == "invalid_payload"
                    && body["errors"][0]["field"] == "hours",
                "{query} => {status} {body}"
            );
        }

        // Empty tables still return dense zero buckets in UTC order.
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=3").await?;
        ensure!(status == 200 && body["hours"] == 3, "{status} {body}");
        assert_report_shape(&body)?;
        let end = body["end"]
            .as_i64()
            .ok_or_else(|| anyhow::anyhow!("missing end"))?;
        let start = body["start"]
            .as_i64()
            .ok_or_else(|| anyhow::anyhow!("missing start"))?;
        ensure!(
            end % 3600 == 0 && start == end - 3 * 3600,
            "bounds: {start}..{end}"
        );
        ensure!(
            body["buckets"].as_array().is_some_and(|b| b.len() == 3),
            "{body}"
        );
        for index in 0..3 {
            assert_counts(&body, index, start + index as i64 * 3600, 0, 0, 0, 0)?;
        }

        // Counts include late/backdated sources and exclude the current hour.
        seed_event(&db.pool, start, "http").await?;
        seed_event(&db.pool, start, "http").await?;
        seed_event(&db.pool, start, "import").await?;
        seed_event(&db.pool, start + 3600, "batch").await?;
        seed_event(&db.pool, start + 3600, "sdk").await?;
        seed_event(&db.pool, end + 60, "http").await?;

        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=3").await?;
        ensure!(status == 200, "{body}");
        assert_report_shape(&body)?;
        let report_start = body["start"]
            .as_i64()
            .ok_or_else(|| anyhow::anyhow!("missing start"))?;
        ensure!(report_start == start, "hour boundary shifted during test");
        assert_counts(&body, 0, start, 2, 0, 0, 1)?;
        assert_counts(&body, 1, start + 3600, 0, 1, 1, 0)?;
        assert_counts(&body, 2, start + 7200, 0, 0, 0, 0)?;

        // The API reads the maintained rollup, not raw events.
        sqlx::query("UPDATE analytics.event_volume_hourly SET http = http + 5 WHERE bucket = $1")
            .bind(start)
            .execute(&db.pool)
            .await?;
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=3").await?;
        ensure!(status == 200, "{body}");
        assert_counts(&body, 0, start, 7, 0, 0, 1)?;

        // Default 24 hours and the maximum 720 hours are accepted and dense.
        let (status, body) = get_volume(&client, &server.base_url, Some(&read_key), "").await?;
        ensure!(
            status == 200
                && body["hours"] == 24
                && body["buckets"].as_array().is_some_and(|b| b.len() == 24),
            "default report: {body}"
        );
        assert_report_shape(&body)?;
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=720").await?;
        ensure!(
            status == 200
                && body["hours"] == 720
                && body["buckets"].as_array().is_some_and(|b| b.len() == 720),
            "max report buckets: {body}"
        );
        assert_report_shape(&body)?;
        Ok(())
    }
    .await;
    finish(db, server, result).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_volume_returns_503_when_rollup_storage_fails() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db).await?;
    let result: TestResult = async {
        let (read_key, _) = keys(&db).await?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=2").await?;
        ensure!(status == 200, "{body}");

        sqlx::query(
            "ALTER TABLE analytics.event_volume_hourly RENAME TO event_volume_hourly_offline",
        )
        .execute(&db.pool)
        .await?;
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=2").await?;
        ensure!(
            status == 503 && body["code"] == "service_unavailable",
            "unavailable rollup: {status} {body}"
        );

        sqlx::query(
            "ALTER TABLE analytics.event_volume_hourly_offline RENAME TO event_volume_hourly",
        )
        .execute(&db.pool)
        .await?;
        let (status, body) =
            get_volume(&client, &server.base_url, Some(&read_key), "?hours=2").await?;
        ensure!(status == 200, "recovered rollup: {status} {body}");
        Ok(())
    }
    .await;
    finish(db, server, result).await
}

//! Real-HTTP integration tests for the third-party connector marketplace:
//! `/v1/connectors/*` API scope matrix + secret non-leakage, connection/flow
//! test lifecycle against a loopback mock Meta server, OAuth start/callback
//! redirect safety, and the Inertia marketplace pages. Each test spawns the
//! real `openengage` binary on a random loopback port against its own fresh
//! PostgreSQL database (spawn/auth conventions copied from `runtime.rs`).

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use uuid::Uuid;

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
    // Never inherit host OAuth/provider env into the spawned server.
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

/// Spawn the real server; `make_env(origin)` yields extra env vars (the
/// origin is known before spawn so `OPENENGAGE_PUBLIC_URL` can be set).
/// Retries once on a fresh port if the server never becomes ready.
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
// Loopback mock provider server (Meta-shaped responses)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MockState {
    /// `"ok"` | `"auth_bad"` for ad-account/audience GETs.
    mode: String,
    /// Whether `/oauth/access_token` exchanges succeed.
    oauth_ok: bool,
}

struct MockServer {
    base_url: String,
    state: Arc<Mutex<MockState>>,
    recorded: Arc<Mutex<Vec<String>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl MockServer {
    fn start() -> anyhow::Result<MockServer> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        listener
            .set_nonblocking(true)
            .context("setting mock listener nonblocking")?;
        let state = Arc::new(Mutex::new(MockState {
            mode: "ok".to_string(),
            oauth_ok: false,
        }));
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_state = Arc::clone(&state);
        let thread_recorded = Arc::clone(&recorded);
        let thread_shutdown = Arc::clone(&shutdown);
        let handle = std::thread::spawn(move || {
            while !thread_shutdown.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let s = Arc::clone(&thread_state);
                        let r = Arc::clone(&thread_recorded);
                        std::thread::spawn(move || handle_connection(stream, &s, &r));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(MockServer {
            base_url: format!("http://127.0.0.1:{port}"),
            state,
            recorded,
            shutdown,
            handle: Some(handle),
        })
    }

    fn set_mode(&self, mode: &str) {
        if let Ok(mut guard) = self.state.lock() {
            guard.mode = mode.to_string();
        }
    }

    fn set_oauth_ok(&self, ok: bool) {
        if let Ok(mut guard) = self.state.lock() {
            guard.oauth_ok = ok;
        }
    }

    fn clear_recorded(&self) {
        if let Ok(mut guard) = self.recorded.lock() {
            guard.clear();
        }
    }

    fn recorded_lines(&self) -> Vec<String> {
        self.recorded
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(
    mut stream: std::net::TcpStream,
    state: &Arc<Mutex<MockState>>,
    recorded: &Arc<Mutex<Vec<String>>>,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        match stream.read(&mut chunk) {
            Ok(0) => return,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                    break pos + 4;
                }
                if buf.len() > 1_048_576 {
                    return;
                }
            }
            Err(_) => return,
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default().to_string();
    let content_length: usize = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse().ok())
        .unwrap_or(0);
    while buf.len() < header_end + content_length {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    if let Ok(mut guard) = recorded.lock() {
        guard.push(format!("{method} {path}"));
    }
    let (status, body) = mock_respond(state, &path);
    let response = format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn mock_respond(state: &Arc<Mutex<MockState>>, path: &str) -> (u16, String) {
    let snapshot = state
        .lock()
        .map(|guard| guard.clone())
        .unwrap_or(MockState {
            mode: "ok".to_string(),
            oauth_ok: false,
        });
    if path.contains("/oauth/access_token") {
        if snapshot.oauth_ok {
            return (
                200,
                json!({"access_token": "oauth_tok_secret_777", "expires_in": 5184000}).to_string(),
            );
        }
        return (
            400,
            json!({"error": {"message": "invalid code", "type": "OAuthException", "code": 100}})
                .to_string(),
        );
    }
    if snapshot.mode == "auth_bad" {
        return (
            400,
            json!({"error": {"code": 190, "type": "OAuthException", "message": "Invalid OAuth access token"}})
                .to_string(),
        );
    }
    if path.contains("aud_42") {
        return (
            200,
            json!({"id": "aud_42", "name": "Existing Audience"}).to_string(),
        );
    }
    if path.contains("/users") {
        return (200, json!({"id": "aud_42"}).to_string());
    }
    (200, json!({"id": "act_123", "name": "Acme"}).to_string())
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

fn http_client() -> anyhow::Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

/// Sends one request (never follows redirects) and returns
/// `(status, raw_text, parsed_json_or_null)`.
async fn send(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    api_key: Option<&str>,
    body: Option<&Value>,
) -> anyhow::Result<(u16, String, Value)> {
    let mut req = client.request(method, url);
    if let Some(key) = api_key {
        req = req.bearer_auth(key);
    }
    if let Some(value) = body {
        req = req.json(value);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok((status, text, parsed))
}

fn str_field<'a>(value: &'a Value, key: &str, ctx: &str) -> anyhow::Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("{ctx}: missing string field `{key}` in {value}"))
}

/// Extracts the Inertia page object embedded in the initial HTML payload
/// (same pattern as `runtime.rs`).
fn page_data(html: &str) -> anyhow::Result<Value> {
    let data = html
        .split_once(r#"<script data-page="app" type="application/json">"#)
        .and_then(|(_, tail)| tail.split_once("</script>"))
        .map(|(page, _)| page)
        .ok_or_else(|| anyhow::anyhow!("missing Inertia page payload"))?;
    Ok(serde_json::from_str(data)?)
}

async fn seed_users(db: &TestDb) -> anyhow::Result<(Uuid, String, String)> {
    let owner = accounts::create_user(
        &db.pool,
        "owner@example.invalid",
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
    .await?;
    let read_key =
        accounts::create_api_key(&db.pool, "reader", &["read".into()], owner, None).await?;
    Ok((owner, admin_key.raw_key, read_key.raw_key))
}

// ---------------------------------------------------------------------------
// Test 1: auth matrix, connection CRUD, secret non-leakage, validation
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_matrix_connection_crud_and_secret_non_leakage() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let server = spawn_server(&db, |_origin| Vec::new()).await?;
    let result = exercise_auth_matrix(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise_auth_matrix(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (_owner, admin_key, read_key) = seed_users(db).await?;
    let client = http_client()?;

    let (status, text, _) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/catalog"),
        None,
        None,
    )
    .await?;
    ensure!(
        status == 401,
        "unauthenticated catalog: expected 401, got {status}: {text}"
    );

    let (status, text, catalog) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/catalog"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "read catalog: expected 200, got {status}: {text}"
    );
    let items = catalog
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("catalog data missing: {catalog}"))?;
    ensure!(
        items.len() == 7,
        "catalog should have 7 providers, got {}",
        items.len()
    );
    let ids: Vec<&str> = items
        .iter()
        .filter_map(|item| item.get("id").and_then(Value::as_str))
        .collect();
    for expected in [
        "meta",
        "google_ads",
        "tiktok",
        "google_analytics",
        "hubspot",
        "mailchimp",
        "slack",
    ] {
        ensure!(
            ids.contains(&expected),
            "catalog missing provider {expected}; ids={ids:?}"
        );
    }
    ensure!(
        catalog.get("env").is_some_and(Value::is_object),
        "catalog env object missing: {catalog}"
    );

    let create_body = json!({
        "provider": "meta",
        "name": "Test Meta Conn",
        "credentials": {"access_token": "http_secret_tok_1234567890"},
        "public_config": {"ad_account_id": "act_123"}
    });
    let (status, text, _) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&read_key),
        Some(&create_body),
    )
    .await?;
    ensure!(
        status == 403,
        "read-only create: expected 403, got {status}: {text}"
    );

    let (status, text, created) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&admin_key),
        Some(&create_body),
    )
    .await?;
    ensure!(
        status == 201,
        "admin create: expected 201, got {status}: {text}"
    );
    ensure!(
        !text.contains("http_secret_tok_1234567890"),
        "create response leaked the access token: {text}"
    );
    ensure!(
        !text.contains("credentials_ciphertext"),
        "create response leaked ciphertext column: {text}"
    );
    let connection_id = str_field(&created, "connection_id", "create response")?.to_string();
    ensure!(
        created.get("status").and_then(Value::as_str) == Some("connected"),
        "new connection status should be connected: {created}"
    );

    let (status, text, _) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/connections"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "read list connections: expected 200, got {status}: {text}"
    );
    ensure!(
        !text.contains("http_secret_tok_1234567890"),
        "list connections leaked the access token: {text}"
    );

    let (status, text, _) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/connections/{connection_id}"),
        Some(&read_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "read connection detail: expected 200, got {status}: {text}"
    );
    ensure!(
        !text.contains("http_secret_tok_1234567890"),
        "connection detail leaked the access token: {text}"
    );

    let bad_public = json!({
        "provider": "meta",
        "name": "Bad Public",
        "credentials": {"access_token": "tok_abcdef123456"},
        "public_config": {"api_token": "should_not_store"}
    });
    let (status, text, _) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&admin_key),
        Some(&bad_public),
    )
    .await?;
    ensure!(
        status == 422,
        "secret key in public_config: expected 422, got {status}: {text}"
    );

    let bad_provider = json!({
        "provider": "not_a_provider",
        "name": "Nope",
        "credentials": {"access_token": "tok_abcdef123456"},
        "public_config": {}
    });
    let (status, text, _) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&admin_key),
        Some(&bad_provider),
    )
    .await?;
    ensure!(
        status == 422,
        "unsupported provider: expected 422, got {status}: {text}"
    );

    let rotate = json!({"credentials": {"access_token": "new_rotated_token_abcdef123456"}});
    let (status, text, _) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/connections/{connection_id}"),
        Some(&admin_key),
        Some(&rotate),
    )
    .await?;
    ensure!(
        status == 200,
        "rotate credentials: expected 200, got {status}: {text}"
    );
    ensure!(
        !text.contains("new_rotated_token_abcdef123456"),
        "patch response leaked the rotated token: {text}"
    );

    let rename = json!({"name": "Renamed Conn"});
    let (status, text, renamed) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/connections/{connection_id}"),
        Some(&admin_key),
        Some(&rename),
    )
    .await?;
    ensure!(
        status == 200,
        "rename connection: expected 200, got {status}: {text}"
    );
    ensure!(
        renamed.get("name").and_then(Value::as_str) == Some("Renamed Conn"),
        "rename response name mismatch: {renamed}"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Test 2: mock-backed connection/flow tests, activation gate, sync, deliveries
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mock_backed_tests_activation_gate_sync_and_deliveries() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let mock = MockServer::start()?;
    let mock_url = mock.base_url.clone();
    let server = spawn_server(&db, |_origin| {
        vec![("OPENENGAGE_META_BASE_URL".to_string(), mock_url.clone())]
    })
    .await?;
    let result = exercise_mock_backed(&db, &server, &mock).await;
    finish(db, server, result).await
}

async fn exercise_mock_backed(
    db: &TestDb,
    server: &ServerProc,
    mock: &MockServer,
) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (_owner, admin_key, _read_key) = seed_users(db).await?;
    let client = http_client()?;

    let segment_id: String = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs(name,kind,mode) \
         VALUES ('Cart abandoners','static','static') RETURNING segment_id::text",
    )
    .fetch_one(&db.pool)
    .await?;
    ensure!(!segment_id.is_empty(), "seeded segment id is empty");

    let create_body = json!({
        "provider": "meta",
        "name": "Mock Meta Conn",
        "credentials": {"access_token": "meta_api_test_tok_abcdef"},
        "public_config": {"ad_account_id": "act_123"}
    });
    let (status, text, created) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&admin_key),
        Some(&create_body),
    )
    .await?;
    ensure!(
        status == 201,
        "create connection: expected 201, got {status}: {text}"
    );
    let connection_id = str_field(&created, "connection_id", "create connection")?.to_string();

    let test_url = format!("{base}/v1/connectors/connections/{connection_id}/test");
    let empty = json!({});

    mock.set_mode("ok");
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &test_url,
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 200,
        "connection test (ok): expected 200, got {status}: {text}"
    );
    ensure!(
        body.get("ok") == Some(&json!(true)),
        "connection test (ok) ok!=true: {body}"
    );
    ensure!(
        body["connection"]["status"] == json!("connected"),
        "connection test (ok) status mismatch: {body}"
    );
    ensure!(
        body["connection"]["last_test_status"] == json!("passed"),
        "connection test (ok) last_test_status mismatch: {body}"
    );

    mock.set_mode("auth_bad");
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &test_url,
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 200,
        "connection test (auth_bad): expected 200, got {status}: {text}"
    );
    ensure!(
        body.get("ok") == Some(&json!(false)),
        "connection test (auth_bad) ok!=false: {body}"
    );
    ensure!(
        body["connection"]["status"] == json!("needs_attention"),
        "connection test (auth_bad) status mismatch: {body}"
    );

    mock.set_mode("ok");
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &test_url,
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 200,
        "connection test (recover): expected 200, got {status}: {text}"
    );
    ensure!(
        body.get("ok") == Some(&json!(true)),
        "connection test (recover) ok!=true: {body}"
    );
    ensure!(
        body["connection"]["status"] == json!("connected"),
        "connection test (recover) status not restored: {body}"
    );

    let flow_body = json!({
        "connection_id": connection_id,
        "name": "Sync cart abandoners",
        "kind": "audience_sync",
        "segment_id": segment_id,
        "target": {"audience_id": "aud_42", "identifier_priority": ["email"]}
    });
    let (status, text, flow) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows"),
        Some(&admin_key),
        Some(&flow_body),
    )
    .await?;
    ensure!(
        status == 201,
        "create flow: expected 201, got {status}: {text}"
    );
    ensure!(
        !text.contains("meta_api_test_tok_abcdef"),
        "create flow response leaked the access token: {text}"
    );
    let flow_id = str_field(&flow, "flow_id", "create flow")?.to_string();
    ensure!(
        flow.get("status") == Some(&json!("paused")),
        "new flow should be paused: {flow}"
    );
    ensure!(
        flow.get("tested_ok") == Some(&json!(false)),
        "new flow tested_ok should be false: {flow}"
    );
    ensure!(
        flow.get("test_status") == Some(&json!("untested")),
        "new flow test_status should be untested: {flow}"
    );

    let activate = json!({"status": "active"});
    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{flow_id}"),
        Some(&admin_key),
        Some(&activate),
    )
    .await?;
    ensure!(
        status == 409,
        "activate untested flow: expected 409, got {status}: {text}"
    );
    ensure!(
        body.get("code").and_then(Value::as_str) == Some("flow_test_required"),
        "activate untested flow code mismatch: {body}"
    );

    mock.clear_recorded();
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows/{flow_id}/test"),
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 200,
        "flow test: expected 200, got {status}: {text}"
    );
    ensure!(
        body.get("ok") == Some(&json!(true)),
        "flow test ok!=true: {body}"
    );
    ensure!(
        body["flow"]["tested_ok"] == json!(true),
        "flow test tested_ok should be true: {body}"
    );
    ensure!(
        body["flow"]["status"] == json!("paused"),
        "flow test must not activate the flow: {body}"
    );
    let recorded = mock.recorded_lines();
    let posts_to_users: Vec<&String> = recorded
        .iter()
        .filter(|line| line.contains("/users") && !line.starts_with("GET"))
        .collect();
    ensure!(
        posts_to_users.is_empty(),
        "flow test must be non-destructive (GET only); mutating mock calls: {posts_to_users:?}; all recorded: {recorded:?}"
    );
    ensure!(
        recorded.iter().all(|line| line.starts_with("GET")),
        "flow test made non-GET provider calls: {recorded:?}"
    );

    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{flow_id}"),
        Some(&admin_key),
        Some(&activate),
    )
    .await?;
    ensure!(
        status == 200,
        "activate tested flow: expected 200, got {status}: {text}"
    );
    ensure!(
        body.get("status") == Some(&json!("active")),
        "activated flow status mismatch: {body}"
    );
    ensure!(
        body.get("tested_ok") == Some(&json!(true)),
        "activated flow tested_ok mismatch: {body}"
    );

    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows/{flow_id}/sync"),
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 202,
        "sync now: expected 202, got {status}: {text}"
    );
    let delivery_id = str_field(&body, "delivery_id", "sync now")?.to_string();

    let kind: String = sqlx::query_scalar(
        "SELECT kind FROM delivery.connector_deliveries WHERE delivery_id = $1::uuid",
    )
    .bind(&delivery_id)
    .fetch_one(&db.pool)
    .await
    .context("querying sync delivery kind")?;
    ensure!(
        kind == "audience_snapshot",
        "sync delivery kind should be audience_snapshot, got {kind}"
    );

    let (status, text, body) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/deliveries"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "list deliveries: expected 200, got {status}: {text}"
    );
    let listed = body
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("deliveries data missing: {body}"))?;
    ensure!(
        listed.iter().any(|row| row.get("delivery_id").and_then(Value::as_str) == Some(delivery_id.as_str())),
        "sync delivery {delivery_id} missing from deliveries list: {body}"
    );

    let (status, text, body) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/deliveries/{delivery_id}"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "get delivery: expected 200, got {status}: {text}"
    );
    ensure!(
        body["delivery"]["delivery_id"] == json!(delivery_id),
        "delivery detail id mismatch: {body}"
    );

    let retarget =
        json!({"target": {"audience_id": "aud_CHANGED", "identifier_priority": ["email"]}});
    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{flow_id}"),
        Some(&admin_key),
        Some(&retarget),
    )
    .await?;
    ensure!(
        status == 200,
        "retarget flow: expected 200, got {status}: {text}"
    );
    ensure!(
        body.get("status") == Some(&json!("paused")),
        "material target edit should auto-pause the flow: {body}"
    );
    ensure!(
        body.get("tested_ok") == Some(&json!(false)),
        "material target edit should invalidate the test fingerprint: {body}"
    );

    for query in [
        format!("connection_id={connection_id}"),
        format!("segment_id={segment_id}"),
    ] {
        let (status, text, body) = send(
            &client,
            reqwest::Method::GET,
            &format!("{base}/v1/connectors/flows?{query}"),
            Some(&admin_key),
            None,
        )
        .await?;
        ensure!(
            status == 200,
            "list flows ?{query}: expected 200, got {status}: {text}"
        );
        let rows = body
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow::anyhow!("flows data missing for ?{query}: {body}"))?;
        ensure!(
            rows.iter()
                .any(|row| row.get("flow_id").and_then(Value::as_str) == Some(flow_id.as_str())),
            "flow {flow_id} missing from ?{query} results: {body}"
        );
    }

    let (status, text, _) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/deliveries?status=invalid_status"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        status == 422,
        "invalid delivery status filter: expected 422, got {status}: {text}"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Test 3: OAuth redirects + Inertia pages
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oauth_redirects_and_inertia_pages() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let mock = MockServer::start()?;
    let mock_url = mock.base_url.clone();
    let server = spawn_server(&db, |origin| {
        vec![
            (
                "OPENENGAGE_META_APP_ID".to_string(),
                "test_meta_app_123".to_string(),
            ),
            (
                "OPENENGAGE_META_APP_SECRET".to_string(),
                "test_meta_app_secret_do_not_leak".to_string(),
            ),
            ("OPENENGAGE_META_BASE_URL".to_string(), mock_url.clone()),
            ("OPENENGAGE_PUBLIC_URL".to_string(), origin.to_string()),
        ]
    })
    .await?;
    let result = exercise_oauth_and_pages(&db, &server, &mock).await;
    finish(db, server, result).await
}

fn header_str(headers: &reqwest::header::HeaderMap, name: &str) -> String {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

fn query_param(url: &reqwest::Url, key: &str) -> Option<String> {
    url.query_pairs()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.into_owned())
}

async fn fresh_state(
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
    ctx: &str,
) -> anyhow::Result<String> {
    let resp = client
        .get(format!("{base}/v1/connectors/oauth/meta/start"))
        .header("cookie", cookie)
        .send()
        .await?;
    let status = resp.status().as_u16();
    let location = header_str(resp.headers(), "location");
    ensure!(
        status == 302,
        "{ctx}: oauth start expected 302, got {status} location={location}"
    );
    let parsed = reqwest::Url::parse(&location)
        .with_context(|| format!("{ctx}: unparseable oauth location {location}"))?;
    query_param(&parsed, "state")
        .ok_or_else(|| anyhow::anyhow!("{ctx}: no state param in oauth location {location}"))
}

async fn exercise_oauth_and_pages(
    db: &TestDb,
    server: &ServerProc,
    mock: &MockServer,
) -> anyhow::Result<()> {
    let base = server.base_url.clone();
    let owner = accounts::create_user(
        &db.pool,
        "owner@example.invalid",
        None,
        "local-only-fixture",
        "owner",
    )
    .await?;
    let _ = owner;
    let client = http_client()?;

    // Real browser session login (form POST sets the oe_session cookie).
    let login = client
        .post(format!("{base}/console/login"))
        .form(&[
            ("email", "owner@example.invalid"),
            ("password", "local-only-fixture"),
        ])
        .send()
        .await?;
    let login_status = login.status().as_u16();
    let login_text = login.text().await.unwrap_or_default();
    ensure!(
        login_status == 200,
        "console login: expected 200, got {login_status}: {login_text}"
    );
    // The cookie is forwarded manually (deterministic regardless of the
    // Secure attribute); fetch the CSRF token from the session endpoint.
    let cookie = login_cookie(&client, &base).await?;

    let start = client
        .get(format!("{base}/v1/connectors/oauth/meta/start"))
        .header("cookie", &cookie)
        .send()
        .await?;
    let start_status = start.status().as_u16();
    let location = header_str(start.headers(), "location");
    ensure!(
        start_status == 302,
        "meta oauth start: expected 302, got {start_status} location={location}"
    );
    ensure!(
        location.starts_with("https://www.facebook.com/"),
        "meta oauth start location should target facebook.com, got {location}"
    );
    ensure!(
        location.contains("client_id=test_meta_app_123"),
        "meta oauth start missing client_id: {location}"
    );
    ensure!(
        location.contains("state="),
        "meta oauth start missing state: {location}"
    );
    ensure!(
        location.contains("redirect_uri="),
        "meta oauth start missing redirect_uri: {location}"
    );
    ensure!(
        !location.contains("test_meta_app_secret_do_not_leak"),
        "meta oauth start leaked the app secret in the location: {location}"
    );
    let start_url = reqwest::Url::parse(&location).context("parsing oauth start location")?;
    ensure!(
        query_param(&start_url, "state").is_some_and(|state| !state.is_empty()),
        "meta oauth start state param empty: {location}"
    );

    let tiktok = client
        .get(format!("{base}/v1/connectors/oauth/tiktok/start"))
        .header("cookie", &cookie)
        .send()
        .await?;
    let tiktok_status = tiktok.status().as_u16();
    let tiktok_text = tiktok.text().await.unwrap_or_default();
    ensure!(
        !(200..300).contains(&tiktok_status) && tiktok_status != 500,
        "tiktok oauth start (unconfigured): expected non-2xx non-500, got {tiktok_status}: {tiktok_text}"
    );
    ensure!(
        tiktok_text.contains("oauth_not_configured") || tiktok_text.contains("oauth"),
        "tiktok oauth start body should mention oauth_not_configured/oauth: {tiktok_text}"
    );

    // Tampered state: safe redirect back to setup, no 500, no external hop.
    let tampered = client
        .get(format!(
            "{base}/integrations/oauth/callback?state=tampered.invalid&code=abc"
        ))
        .send()
        .await?;
    let tampered_status = tampered.status().as_u16();
    let tampered_loc = header_str(tampered.headers(), "location");
    ensure!(
        tampered_status == 302,
        "tampered callback: expected 302, got {tampered_status} location={tampered_loc}"
    );
    ensure!(
        tampered_loc.starts_with("/integrations/setup") && tampered_loc.contains("oauth_error"),
        "tampered callback should redirect to setup with oauth_error, got {tampered_loc}"
    );

    // Provider error with a script payload: must stay percent-encoded.
    let denied = client
        .get(format!(
            "{base}/integrations/oauth/callback?error=access_denied&error_description=%3Cscript%3Ealert(1)%3C/script%3E"
        ))
        .send()
        .await?;
    let denied_status = denied.status().as_u16();
    let denied_loc = header_str(denied.headers(), "location");
    ensure!(
        denied_status == 302,
        "denied callback: expected 302, got {denied_status} location={denied_loc}"
    );
    ensure!(
        denied_loc.starts_with("/integrations/setup"),
        "denied callback should redirect to setup, got {denied_loc}"
    );
    ensure!(
        !denied_loc.contains("<script>"),
        "denied callback location contains a literal <script> tag: {denied_loc}"
    );

    // Valid state but failing code exchange (mock rejects): safe error redirect.
    mock.set_oauth_ok(false);
    let state = fresh_state(&client, &base, &cookie, "exchange-fail callback").await?;
    let failed = client
        .get(format!(
            "{base}/integrations/oauth/callback?state={}&code=fake_code",
            urlencode_state(&state)
        ))
        .send()
        .await?;
    let failed_status = failed.status().as_u16();
    let failed_loc = header_str(failed.headers(), "location");
    ensure!(
        failed_status == 302,
        "failed-exchange callback: expected 302, got {failed_status} location={failed_loc}"
    );
    ensure!(
        failed_loc.starts_with("/integrations/setup?provider=meta")
            && failed_loc.contains("oauth_error="),
        "failed-exchange callback should redirect to meta setup with oauth_error, got {failed_loc}"
    );

    // Successful exchange: connection created, token never in the URL.
    mock.set_oauth_ok(true);
    let state = fresh_state(&client, &base, &cookie, "exchange-ok callback").await?;
    let ok_cb = client
        .get(format!(
            "{base}/integrations/oauth/callback?state={}&code=good_code",
            urlencode_state(&state)
        ))
        .send()
        .await?;
    let ok_status = ok_cb.status().as_u16();
    let ok_loc = header_str(ok_cb.headers(), "location");
    ensure!(
        ok_status == 302,
        "successful callback: expected 302, got {ok_status} location={ok_loc}"
    );
    ensure!(
        ok_loc.starts_with("/integrations/setup?provider=meta&connection_id="),
        "successful callback should redirect to setup with connection_id, got {ok_loc}"
    );
    ensure!(
        !ok_loc.contains("oauth_tok_secret_777"),
        "successful callback location leaked the access token: {ok_loc}"
    );
    let ok_url = reqwest::Url::parse(&format!("http://127.0.0.1{ok_loc}"))
        .context("parsing successful callback location")?;
    let connection_id = query_param(&ok_url, "connection_id")
        .ok_or_else(|| anyhow::anyhow!("callback location missing connection_id: {ok_loc}"))?;

    let detail = client
        .get(format!("{base}/v1/connectors/connections/{connection_id}"))
        .header("cookie", &cookie)
        .send()
        .await?;
    let detail_status = detail.status().as_u16();
    let detail_text = detail.text().await.unwrap_or_default();
    ensure!(
        detail_status == 200,
        "oauth connection detail: expected 200, got {detail_status}: {detail_text}"
    );
    ensure!(
        !detail_text.contains("oauth_tok_secret_777"),
        "oauth connection detail leaked the access token: {detail_text}"
    );
    let detail_json: Value = serde_json::from_str(&detail_text).unwrap_or(Value::Null);
    ensure!(
        detail_json["connection"]["auth_type"] == json!("oauth"),
        "oauth connection auth_type should be oauth: {detail_json}"
    );
    let public_config = detail_json["connection"]["public_config"].to_string();
    ensure!(
        !public_config.contains("oauth_tok_secret_777")
            && !public_config.to_lowercase().contains("access_token"),
        "oauth connection public_config leaked a secret: {public_config}"
    );

    // Inertia marketplace page.
    let page_html = client
        .get(format!("{base}/integrations"))
        .header("cookie", &cookie)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    ensure!(
        !page_html.contains("oauth_tok_secret_777"),
        "integrations page leaked the oauth token"
    );
    let page = page_data(&page_html)?;
    ensure!(
        page.get("component").and_then(Value::as_str) == Some("Dashboard/Integrations"),
        "integrations page component mismatch: {}",
        page.get("component").cloned().unwrap_or(Value::Null)
    );
    let cards = page["props"]["connector_cards"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("connector_cards props data missing: {}", page["props"]))?;
    let builtin_cards = page["props"]["integrations"]["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("integrations props data missing: {}", page["props"]))?;
    ensure!(
        builtin_cards.len() == 7,
        "builtin integrations prop should keep 7 entries, got {}",
        builtin_cards.len()
    );
    let mut card_ids: Vec<&str> = cards
        .iter()
        .filter_map(|card| card.get("id").and_then(Value::as_str))
        .collect();
    card_ids.extend(
        builtin_cards
            .iter()
            .filter_map(|card| card.get("id").and_then(Value::as_str)),
    );
    for expected in [
        "connector-meta",
        "connector-google_ads",
        "connector-tiktok",
        "signed-webhooks",
    ] {
        ensure!(
            card_ids.contains(&expected),
            "integrations page missing card {expected}; ids={card_ids:?}"
        );
    }
    ensure!(
        page["props"]["connections"].is_object(),
        "integrations props connections missing: {}",
        page["props"]
    );
    ensure!(
        page["props"]["summary"]["connected_apps"].is_number(),
        "integrations summary.connected_apps should be a number: {}",
        page["props"]["summary"]
    );

    // Inertia setup wizard page.
    let setup_html = client
        .get(format!(
            "{base}/integrations/setup?provider=meta&connection_id={connection_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let setup_page = page_data(&setup_html)?;
    ensure!(
        setup_page["props"]["provider"] == json!("meta"),
        "setup page provider mismatch: {}",
        setup_page["props"]
    );
    ensure!(
        !setup_page["props"]["manifest"].is_null(),
        "setup page manifest must be non-null: {}",
        setup_page["props"]
    );
    ensure!(
        setup_page["props"].get("segments").is_some(),
        "setup page segments prop missing: {}",
        setup_page["props"]
    );
    ensure!(
        setup_page["props"].get("session").is_some(),
        "setup page session prop missing: {}",
        setup_page["props"]
    );

    // Inertia sync-runs page.
    let runs_html = client
        .get(format!("{base}/integrations/sync-runs"))
        .header("cookie", &cookie)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let runs_page = page_data(&runs_html)?;
    ensure!(
        runs_page["props"]["deliveries"]["data"].is_array(),
        "sync-runs deliveries.data should be an array: {}",
        runs_page["props"]["deliveries"]
    );
    for key in ["delivered_24h", "needs_action", "retrying"] {
        ensure!(
            runs_page["props"]["summary"].get(key).is_some(),
            "sync-runs summary missing {key}: {}",
            runs_page["props"]["summary"]
        );
    }
    Ok(())
}

/// Logs in again over a plain (header-forwarding) client to capture the
/// `oe_session` cookie value deterministically. The first login already
/// proved the credentials; this second login only reads the cookie.
async fn login_cookie(client: &reqwest::Client, base: &str) -> anyhow::Result<String> {
    let resp = client
        .post(format!("{base}/console/login"))
        .form(&[
            ("email", "owner@example.invalid"),
            ("password", "local-only-fixture"),
        ])
        .send()
        .await?;
    let status = resp.status().as_u16();
    ensure!(
        status == 200,
        "console login (cookie capture): expected 200, got {status}"
    );
    let set_cookie = header_str(resp.headers(), "set-cookie");
    let cookie = set_cookie
        .split(';')
        .next()
        .map(str::trim)
        .filter(|part| part.starts_with("oe_session="))
        .ok_or_else(|| anyhow::anyhow!("login response missing oe_session cookie: {set_cookie}"))?;
    // Prove the captured cookie yields a CSRF token.
    let session = client
        .get(format!("{base}/console/session"))
        .header("cookie", cookie)
        .send()
        .await?;
    let session_status = session.status().as_u16();
    let session_text = session.text().await.unwrap_or_default();
    ensure!(
        session_status == 200 && session_text.contains("\"csrf\""),
        "console session with captured cookie: expected 200 with csrf, got {session_status}: {session_text}"
    );
    Ok(cookie.to_string())
}

fn urlencode_state(state: &str) -> String {
    let mut out = String::with_capacity(state.len());
    for byte in state.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Test 4: activation reliability — readiness, coalescing, fingerprint,
// consent gate and replay restrictions
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activation_reliability_http_checks() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    let mock = MockServer::start()?;
    let mock_url = mock.base_url.clone();
    let server = spawn_server(&db, |_origin| {
        vec![("OPENENGAGE_META_BASE_URL".to_string(), mock_url.clone())]
    })
    .await?;
    let result = exercise_activation_reliability(&db, &server, &mock).await;
    finish(db, server, result).await
}

async fn exercise_activation_reliability(
    db: &TestDb,
    server: &ServerProc,
    mock: &MockServer,
) -> anyhow::Result<()> {
    let base = &server.base_url;
    let (_owner, admin_key, _read_key) = seed_users(db).await?;
    let client = http_client()?;
    let empty = json!({});

    let segment_id: String = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs \
         (name, kind, mode, membership_origin, membership_status) \
         VALUES ('Ready gate list', 'static', 'static', 'list', 'pending') \
         RETURNING segment_id::text",
    )
    .fetch_one(&db.pool)
    .await?;

    // Connection + Meta flow.
    let (status, text, created) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&admin_key),
        Some(&json!({
            "provider": "meta",
            "name": "HTTP Reliability Meta",
            "credentials": {"access_token": "meta_http_tok_reliability"},
            "public_config": {"ad_account_id": "act_123"}
        })),
    )
    .await?;
    ensure!(status == 201, "create connection: {status}: {text}");
    let connection_id = str_field(&created, "connection_id", "connection")?.to_string();

    let (status, text, flow) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows"),
        Some(&admin_key),
        Some(&json!({
            "connection_id": connection_id,
            "name": "Reliability audience",
            "kind": "audience_sync",
            "segment_id": segment_id,
            "target": {"audience_id": "aud_42", "identifier_priority": ["email"]}
        })),
    )
    .await?;
    ensure!(status == 201, "create flow: {status}: {text}");
    let flow_id = str_field(&flow, "flow_id", "flow")?.to_string();

    // Test + activate via API (mock Meta GETs).
    mock.set_mode("ok");
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows/{flow_id}/test"),
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 200 && body.get("ok") == Some(&json!(true)),
        "flow test: {status}: {text}"
    );
    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{flow_id}"),
        Some(&admin_key),
        Some(&json!({"status": "active"})),
    )
    .await?;
    ensure!(status == 200, "activate flow: {status}: {text}");
    ensure!(
        body.get("status") == Some(&json!("active")),
        "flow active: {body}"
    );

    // Sync now rejects a not-ready segment.
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows/{flow_id}/sync"),
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 409,
        "sync now on pending segment: expected 409, got {status}: {text}"
    );
    ensure!(
        body.get("code").and_then(Value::as_str) == Some("segment_not_ready"),
        "not-ready code mismatch: {body}"
    );

    // Ready segment + active snapshot coalesces instead of overlapping.
    sqlx::query(
        "UPDATE segments.segment_defs SET membership_status='ready' WHERE segment_id=$1::uuid",
    )
    .bind(&segment_id)
    .execute(&db.pool)
    .await?;
    let existing_delivery: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count) \
         VALUES ($1::uuid, 'audience_snapshot', 'add', 'existing-snapshot', '{\"trigger\":\"test\"}'::jsonb, 'pending', 0) \
         RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows/{flow_id}/sync"),
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 202,
        "coalesced sync: expected 202, got {status}: {text}"
    );
    ensure!(
        body.get("delivery_id").and_then(Value::as_str)
            == Some(existing_delivery.to_string().as_str()),
        "sync must coalesce to existing active snapshot: {body}"
    );
    ensure!(
        body.get("coalesced") == Some(&json!(true)),
        "coalesced flag missing: {body}"
    );

    // Changing effective connection public_config pauses active flows and invalidates tests.
    let (status, text, updated_conn) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/connections/{connection_id}"),
        Some(&admin_key),
        Some(&json!({"public_config": {"ad_account_id": "act_999"}})),
    )
    .await?;
    ensure!(status == 200, "patch public_config: {status}: {text}");
    ensure!(
        updated_conn["public_config"]["ad_account_id"] == json!("act_999"),
        "public_config not updated: {updated_conn}"
    );
    let (status, text, flow_after) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/flows/{flow_id}"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "get flow after config change: {status}: {text}"
    );
    ensure!(
        flow_after.get("status") == Some(&json!("paused")),
        "public_config change must pause active flow: {flow_after}"
    );
    ensure!(
        flow_after.get("tested_ok") == Some(&json!(false)),
        "public_config change must invalidate flow test: {flow_after}"
    );
    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{flow_id}"),
        Some(&admin_key),
        Some(&json!({"status": "active"})),
    )
    .await?;
    ensure!(
        status == 409,
        "reactivate after config change: expected 409, got {status}: {text}"
    );
    ensure!(
        body.get("code").and_then(Value::as_str) == Some("flow_test_required"),
        "reactivation code mismatch: {body}"
    );

    // Replay is refused for delivered and erasure-marker deliveries.
    let delivered_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count, success_count, failed_count, delivered_at) \
         VALUES ($1::uuid, 'audience_batch', 'add', 'http-delivered', '{\"user_ids\":[\"u1\"]}'::jsonb, 'delivered', 1, 1, 0, clock_timestamp()) RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    let (status, text, body) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/deliveries/{delivered_id}/replay"),
        Some(&admin_key),
        Some(&empty),
    )
    .await?;
    ensure!(
        status == 409,
        "replay delivered: expected 409, got {status}: {text}"
    );
    ensure!(
        body.get("code").and_then(Value::as_str) == Some("delivery_has_accepted_items"),
        "delivered replay code mismatch: {body}"
    );

    // Replayable flag is server-derived and matches the actual replay guards.
    let ambiguous_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count, failed_count, last_error, failure_summary) \
         VALUES ($1::uuid, 'audience_batch', 'add', 'http-ambiguous', '{\"user_ids\":[\"u1\"]}'::jsonb, \
                 'dead', 1, 1, 'ambiguous_provider_outcome', \
                 '[{\"reason\":\"ambiguous_provider_outcome\",\"count\":1,\"retriable\":false}]'::jsonb) \
         RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    let erasure_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count, failed_count, last_error) \
         VALUES ($1::uuid, 'audience_batch', 'remove', 'http-erasure', \
                 '{\"__oe_erasure_removal\":{\"request_id\":\"test\"}}'::jsonb, \
                 'dead', 1, 1, 'provider_config') RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    let snapshot_parent_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count) \
         VALUES ($1::uuid, 'audience_snapshot', 'add', 'http-snapshot-parent', \
                 '{\"trigger\":\"test\"}'::jsonb, 'pending', 0) RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    let safe_dead_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count, failed_count, last_error, failure_summary) \
         VALUES ($1::uuid, 'audience_batch', 'add', 'http-safe-dead', '{\"user_ids\":[\"u1\"]}'::jsonb, \
                 'dead', 1, 1, 'provider_permanent', \
                 '[{\"reason\":\"provider_permanent\",\"count\":1,\"retriable\":false}]'::jsonb) \
         RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    let active_job_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_deliveries \
         (flow_id, kind, op, dedupe_key, payload, status, item_count, failed_count, last_error, failure_summary) \
         VALUES ($1::uuid, 'audience_batch', 'add', 'http-active-job', '{\"user_ids\":[\"u1\"]}'::jsonb, \
                 'failed', 1, 1, 'retryable_error', \
                 '[{\"reason\":\"retryable_error\",\"count\":1,\"retriable\":true}]'::jsonb) \
         RETURNING delivery_id",
    )
    .bind(&flow_id)
    .fetch_one(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (kind, payload, dedupe_key, due_at) \
         VALUES ('connector.deliver', jsonb_build_object('delivery_id', $1::text), $2, \
                 clock_timestamp() + interval '1 hour')",
    )
    .bind(active_job_id.to_string())
    .bind(format!("test-active-{}", active_job_id))
    .execute(&db.pool)
    .await?;
    let (status, text, list_body) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/deliveries?flow_id={flow_id}&limit=200"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(
        status == 200,
        "delivery list for replayable flags: {status}: {text}"
    );
    let rows = list_body["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("delivery list data missing: {list_body}"))?;
    let replayable_of = |id: &Uuid| -> Option<bool> {
        rows.iter()
            .find(|row| row["delivery_id"].as_str() == Some(id.to_string().as_str()))
            .and_then(|row| row["replayable"].as_bool())
    };
    ensure!(
        replayable_of(&delivered_id) == Some(false),
        "delivered must not be replayable in list: {list_body}"
    );
    ensure!(
        replayable_of(&ambiguous_id) == Some(false),
        "ambiguous dead must not be replayable"
    );
    ensure!(
        replayable_of(&erasure_id) == Some(false),
        "erasure marker must not be replayable"
    );
    ensure!(
        replayable_of(&snapshot_parent_id) == Some(false),
        "snapshot parent must not be replayable"
    );
    ensure!(
        replayable_of(&safe_dead_id) == Some(true),
        "safe dead without accepted items or active job should be replayable"
    );
    ensure!(
        replayable_of(&active_job_id) == Some(false),
        "failed delivery with active retry job must not offer replay"
    );
    let (status, text, detail_body) = send(
        &client,
        reqwest::Method::GET,
        &format!("{base}/v1/connectors/deliveries/{safe_dead_id}"),
        Some(&admin_key),
        None,
    )
    .await?;
    ensure!(status == 200, "safe dead detail: {status}: {text}");
    ensure!(
        detail_body["delivery"]["replayable"] == json!(true),
        "detail should expose the same replayable flag: {detail_body}"
    );

    // Google Ads drafts require explicit consent choices at activation.
    let (status, text, gconn) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/connections"),
        Some(&admin_key),
        Some(&json!({
            "provider": "google_ads",
            "name": "HTTP Google Ads",
            "credentials": {"access_token": "google_http_tok"},
            "public_config": {"customer_id": "1234567890"}
        })),
    )
    .await?;
    ensure!(status == 201, "create google connection: {status}: {text}");
    let google_conn_id = str_field(&gconn, "connection_id", "google connection")?.to_string();
    let (status, text, gflow) = send(
        &client,
        reqwest::Method::POST,
        &format!("{base}/v1/connectors/flows"),
        Some(&admin_key),
        Some(&json!({
            "connection_id": google_conn_id,
            "name": "Google draft missing consent",
            "kind": "audience_sync",
            "segment_id": segment_id,
            "target": {"customer_id": "1234567890", "identifier_priority": ["email"]}
        })),
    )
    .await?;
    ensure!(status == 201, "create google flow: {status}: {text}");
    let google_flow_id = str_field(&gflow, "flow_id", "google flow")?.to_string();
    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{google_flow_id}"),
        Some(&admin_key),
        Some(&json!({"status": "active"})),
    )
    .await?;
    ensure!(
        status == 422,
        "google activation without explicit consent: expected 422, got {status}: {text}"
    );
    ensure!(
        body.get("code").and_then(Value::as_str) == Some("google_ads_consent_required")
            || text.contains("google_ads_consent_required"),
        "google consent code missing: {body}"
    );
    let (status, text, _) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{google_flow_id}"),
        Some(&admin_key),
        Some(&json!({
            "target": {
                "customer_id": "1234567890",
                "identifier_priority": ["email"],
                "ad_user_data_consent": "GRANTED",
                "ad_personalization_consent": "GRANTED"
            }
        })),
    )
    .await?;
    ensure!(
        status == 200,
        "save explicit google consents: {status}: {text}"
    );
    let (status, text, body) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{google_flow_id}"),
        Some(&admin_key),
        Some(&json!({"status": "active"})),
    )
    .await?;
    ensure!(
        status == 409 && body.get("code").and_then(Value::as_str) == Some("flow_test_required"),
        "google activation after consents should require flow test: {status}: {text}"
    );
    // Replace sync mode is rejected at create/update.
    let (status, text, _) = send(
        &client,
        reqwest::Method::PATCH,
        &format!("{base}/v1/connectors/flows/{google_flow_id}"),
        Some(&admin_key),
        Some(&json!({"target": {"customer_id": "1234567890", "sync_mode": "replace"}})),
    )
    .await?;
    ensure!(
        status == 422 && text.contains("replace"),
        "replace sync must be rejected: {status}: {text}"
    );
    Ok(())
}

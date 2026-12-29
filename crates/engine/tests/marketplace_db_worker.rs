//! PostgreSQL-backed integration tests for the connector marketplace:
//! migrations, storage repository invariants, transactional fan-out from
//! segment / ingestion events, journey partner-sync queueing, and the real
//! `open_engage_engine::connectors::tick` worker against a loopback mock
//! HTTP provider.
//!
//! Run serialized (env vars are process-wide in the worker scenarios):
//!   OPENENGAGE_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:28771/postgres' \
//!   OPENENGAGE_DB_MAX_CONNECTIONS=4 \
//!   cargo test -p open-engage-engine --test marketplace_db_worker -- --test-threads=1
//!
//! Note on scenario 3/5/6: `fan_out_lifecycle` currently reads the envelope
//! at the top level of each event (`ev.data`, `ev.event_id`), while
//! `enqueue_outbound_for_event` wraps it under `ev.payload`. Segment
//! fan-out assertions below therefore document that mismatch; the worker
//! scenarios fall back to a direct `insert_delivery_and_job` only when the
//! fan-out produced no delivery, so the tick worker itself stays covered.

// sqlx's generic Executor bound does not deref-coerce `&mut Transaction`;
// direct sqlx calls on a transaction need the explicit `&mut *tx`.
#![allow(clippy::explicit_auto_deref)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::Utc;
use open_engage_contracts::Config;
use open_engage_engine::delivery::encrypt_secret;
use open_engage_storage::delivery as store;
use open_engage_storage::StorageError;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use store::{
    ConnectionPatch, ConnectionRecord, ConnectorDeliveryRecord, DeliveryFilter, DeliveryFinish,
    FlowPatch, FlowRecord, NewConnection, NewDelivery,
};
use uuid::Uuid;

type BResult<T> = Result<T, Box<dyn std::error::Error>>;
type TestResult = BResult<()>;

/// The engine crate has no `open-engage-migrators` dependency (and this
/// task may not edit Cargo.toml), so compile the real migrators source as a
/// test-local module to exercise the genuine `up()` migration entry point.
#[path = "../../migrators/src/lib.rs"]
#[allow(dead_code)]
mod migrators;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn req<T>(x: Option<T>, msg: &str) -> BResult<T> {
    match x {
        Some(v) => Ok(v),
        None => Err(msg.into()),
    }
}

/// Always tear the database down, even when the inner result failed.
async fn finish<T>(db: TestDb, res: BResult<T>) -> BResult<T> {
    match (res, db.teardown().await) {
        (Ok(v), Ok(())) => Ok(v),
        (Ok(_), Err(c)) => Err(c.into()),
        (Err(e), Ok(())) => Err(e),
        (Err(e), Err(c)) => Err(format!("{e}; teardown also failed: {c}").into()),
    }
}

fn test_cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7u8; 32],
        pii_hash_key: vec![9u8; 32],
        kdl_dsn: None,
        export_dir: std::env::temp_dir().to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: true,
    }
}

// ---------------------------------------------------------------------------
// Setup helpers (SQL only where the storage API has no repository call)
// ---------------------------------------------------------------------------

async fn make_connection(
    conn: &mut sqlx::PgConnection,
    cfg: &Config,
    provider: &str,
    name: &str,
    token: &str,
    public_config: Value,
) -> BResult<ConnectionRecord> {
    let plaintext = json!({"access_token": token}).to_string();
    let (ct, nonce) = req(
        encrypt_secret(&cfg.master_key, &plaintext),
        "encrypt_secret failed",
    )?;
    let rec = store::insert_connection(
        conn,
        &NewConnection {
            provider: provider.to_string(),
            name: name.to_string(),
            auth_type: "token".to_string(),
            credentials_ciphertext: ct,
            credentials_nonce: nonce,
            public_config,
            created_by: None,
            initial_status: None,
        },
    )
    .await?;
    Ok(rec)
}

async fn make_flow(
    conn: &mut sqlx::PgConnection,
    connection_id: Uuid,
    name: &str,
    kind: &str,
    segment_id: Option<Uuid>,
    target: Value,
) -> BResult<FlowRecord> {
    let rec = store::insert_flow(
        conn,
        &store::NewFlow {
            connection_id,
            name: name.to_string(),
            kind: kind.to_string(),
            segment_id,
            target,
        },
    )
    .await?;
    Ok(rec)
}

/// Record a passing flow test at the current fingerprint, then activate.
async fn test_and_activate(
    conn: &mut sqlx::PgConnection,
    flow: &FlowRecord,
    conn_rec: &ConnectionRecord,
) -> BResult<FlowRecord> {
    let fp = store::flow_fingerprint(
        &flow.kind,
        &flow.target,
        flow.connection_id,
        conn_rec.secret_version,
        &conn_rec.public_config,
    );
    store::record_flow_test(conn, flow.flow_id, &fp, true, None).await?;
    let updated = store::update_flow(
        conn,
        flow.flow_id,
        &FlowPatch {
            status: Some("active".to_string()),
            ..Default::default()
        },
    )
    .await?;
    req(updated, "update_flow returned None")
}

async fn make_segment(pool: &PgPool, name: &str) -> BResult<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs (name, kind, rule, mode) \
         VALUES ($1, 'dynamic', $2::jsonb, 'incremental') RETURNING segment_id",
    )
    .bind(name)
    .bind(json!({"type": "attribute", "attribute": "country", "op": "exists"}))
    .fetch_one(pool)
    .await?;
    Ok(id)
}

async fn make_profile(pool: &PgPool, user_id: &str, attributes: Value) -> BResult<()> {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user_id)
    .bind(attributes)
    .execute(pool)
    .await?;
    // Delivery-mechanics tests use advertising flows; provide explicit ad
    // grants so dispatch eligibility does not mask provider behavior.
    for purpose in ["ads_user_data", "ads_personalization", "analytics"] {
        sqlx::query(
            "INSERT INTO identity.consents \
               (user_id, channel, purpose, status, source, occurred_at) \
             VALUES ($1, 'webhook', $2, 'granted', 'api', clock_timestamp())",
        )
        .bind(user_id)
        .bind(purpose)
        .execute(pool)
        .await?;
    }
    Ok(())
}

async fn make_membership(pool: &PgPool, segment_id: Uuid, user_id: &str) -> BResult<()> {
    sqlx::query(
        "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version) \
         VALUES ($1, $2, 1) ON CONFLICT (segment_id, user_id) DO NOTHING",
    )
    .bind(segment_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn deliveries_for(pool: &PgPool, flow_id: Uuid) -> BResult<Vec<ConnectorDeliveryRecord>> {
    let rows = store::list_deliveries(
        pool,
        &DeliveryFilter {
            flow_id: Some(flow_id),
            limit: 50,
            ..Default::default()
        },
    )
    .await?;
    Ok(rows)
}

async fn delivery_count(pool: &PgPool, flow_id: Uuid) -> BResult<i64> {
    let n: i64 =
        sqlx::query_scalar("SELECT count(*) FROM delivery.connector_deliveries WHERE flow_id = $1")
            .bind(flow_id)
            .fetch_one(pool)
            .await?;
    Ok(n)
}

async fn delivery_count_op(pool: &PgPool, flow_id: Uuid, op: &str) -> BResult<i64> {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.connector_deliveries WHERE flow_id = $1 AND op = $2",
    )
    .bind(flow_id)
    .bind(op)
    .fetch_one(pool)
    .await?;
    Ok(n)
}

async fn processing_job_count(pool: &PgPool) -> BResult<i64> {
    let n: i64 =
        sqlx::query_scalar("SELECT count(*) FROM delivery.jobs WHERE status = 'processing'")
            .fetch_one(pool)
            .await?;
    Ok(n)
}

/// Emit a lifecycle event through the real outbox choke point.
async fn emit_lifecycle(
    pool: &PgPool,
    event_type: &str,
    subject: Option<&str>,
    dedupe_key: &str,
    envelope: &Value,
) -> BResult<Vec<Uuid>> {
    let mut tx = pool.begin().await?;
    let ids = store::enqueue_outbound_for_event(&mut tx, event_type, subject, dedupe_key, envelope)
        .await?;
    tx.commit().await?;
    Ok(ids)
}

fn entered_envelope(segment_id: Uuid, user_id: &str, action: &str) -> Value {
    store::outbound_envelope(
        "segment.membership.changed",
        Utc::now(),
        json!({
            "segment_id": segment_id,
            "user_id": user_id,
            "action": action,
            "rule_version": 1,
            "changed_at": Utc::now().to_rfc3339(),
        }),
    )
}

/// Enqueue a segment-change delivery via the real fan-out; fall back to a
/// direct transactional insert (same payload fan-out would build) only when
/// the fan-out produced no delivery for this flow, so worker scenarios keep
/// exercising `tick` even if fan-out is broken (see scenario 3).
async fn ensure_segment_delivery(
    pool: &PgPool,
    flow_id: Uuid,
    segment_id: Uuid,
    user_id: &str,
    action: &str,
    dedupe_tag: &str,
) -> BResult<Uuid> {
    let envelope = entered_envelope(segment_id, user_id, action);
    let before = delivery_count(pool, flow_id).await?;
    emit_lifecycle(
        pool,
        "segment.membership.changed",
        Some(user_id),
        &format!("worker-{dedupe_tag}"),
        &envelope,
    )
    .await?;
    let after = deliveries_for(pool, flow_id).await?;
    if i64::try_from(after.len()).unwrap_or(0) > before {
        let newest = after.into_iter().next();
        return req(newest.map(|d| d.delivery_id), "fan-out delivery missing");
    }
    // Fallback path only (fan-out created nothing for this flow).
    let op = if action == "exited" { "remove" } else { "add" };
    let mut tx = pool.begin().await?;
    let inserted = store::insert_delivery_and_job(
        &mut tx,
        &NewDelivery {
            flow_id,
            kind: "audience_batch".to_string(),
            op: op.to_string(),
            subject_id: Some(user_id.to_string()),
            dedupe_key: format!("fallback:{dedupe_tag}:{flow_id}"),
            payload: json!({
                "user_ids": [user_id],
                "user_id": user_id,
                "event_id": format!("fallback-{dedupe_tag}"),
                "source_event": "segment.membership.changed",
            }),
            max_attempts: None,
            due_at: None,
            item_count: 1,
        },
    )
    .await?;
    tx.commit().await?;
    req(inserted, "insert_delivery_and_job returned None")
}

async fn tick_until_settled(pool: &PgPool, cfg: &Config, flow_id: Uuid) -> BResult<()> {
    for _ in 0..10 {
        open_engage_engine::connectors::tick(pool, cfg).await?;
        let open: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.connector_deliveries \
             WHERE flow_id = $1 AND status IN ('pending', 'processing')",
        )
        .bind(flow_id)
        .fetch_one(pool)
        .await?;
        if open == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Mock HTTP provider (loopback)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: String,
}

type MockHandler =
    Arc<dyn Fn(&RecordedRequest) -> (u16, Vec<(String, String)>, String) + Send + Sync>;

struct MockServer {
    base_url: String,
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

fn reason_phrase(code: u16) -> &'static str {
    match code {
        200 => "OK",
        400 => "Bad Request",
        429 => "Too Many Requests",
        _ => "Status",
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Returns Some((header_end, header_text, content_length)) once the full
/// request (headers + Content-Length body) is buffered.
fn try_parse(buf: &[u8]) -> Option<(usize, String, usize)> {
    let pos = find_subsequence(buf, b"\r\n\r\n")?;
    let header = String::from_utf8_lossy(&buf[..pos]).to_string();
    let mut content_length: usize = 0;
    for line in header.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }
    if buf.len() >= pos + 4 + content_length {
        Some((pos, header, content_length))
    } else {
        None
    }
}

fn handle_stream(
    stream: &mut TcpStream,
    handler: &MockHandler,
    records: &Arc<Mutex<Vec<RecordedRequest>>>,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let parsed = loop {
        if let Some(p) = try_parse(&buf) {
            break Some(p);
        }
        match stream.read(&mut chunk) {
            Ok(0) => break None,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.len() > 1_000_000 {
                    break None;
                }
            }
            Err(_) => break None,
        }
    };
    let Some((pos, header, _len)) = parsed else {
        return;
    };
    let body = String::from_utf8_lossy(&buf[pos + 4..]).to_string();
    let mut lines = header.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    let recorded = RecordedRequest {
        method,
        target,
        headers,
        body,
    };
    let (code, resp_headers, resp_body) = handler(&recorded);
    lock(records).push(recorded);
    let mut out = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        code,
        reason_phrase(code),
        resp_body.len()
    );
    for (k, v) in resp_headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    let _ = stream.write_all(out.as_bytes());
    let _ = stream.write_all(resp_body.as_bytes());
    let _ = stream.flush();
}

impl MockServer {
    fn start(handler: MockHandler) -> BResult<MockServer> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_requests = Arc::clone(&requests);
        let thread_stop = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !thread_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        handle_stream(&mut stream, &handler, &thread_requests);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            }
        });
        Ok(MockServer {
            base_url: format!("http://{addr}"),
            addr,
            requests,
            stop,
            handle: Some(handle),
        })
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        lock(&self.requests).clone()
    }

    fn count_matching(&self, needle: &str) -> usize {
        lock(&self.requests)
            .iter()
            .filter(|r| r.target.contains(needle))
            .count()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Restores the previous `OPENENGAGE_META_BASE_URL` (usually unset) on drop.
struct EnvGuard(Option<String>);

impl EnvGuard {
    fn set_meta_base(url: &str) -> EnvGuard {
        let prev = std::env::var("OPENENGAGE_META_BASE_URL").ok();
        std::env::set_var("OPENENGAGE_META_BASE_URL", url);
        EnvGuard(prev)
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.0 {
            Some(v) => std::env::set_var("OPENENGAGE_META_BASE_URL", v),
            None => std::env::remove_var("OPENENGAGE_META_BASE_URL"),
        }
    }
}

// ---------------------------------------------------------------------------
// 1. Migrations
// ---------------------------------------------------------------------------

static TEST_ENV_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn migration_fresh_then_idempotent_upgrades() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::empty().await?;
    let result: TestResult = async {
        let outcome = migrators::up(&db.pool).await?;
        assert!(
            matches!(outcome, migrators::UpOutcome::Applied),
            "fresh database must migrate as Applied, got {outcome:?}"
        );
        for table in [
            "connector_connections",
            "connector_flows",
            "connector_deliveries",
        ] {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables \
                 WHERE table_schema = 'delivery' AND table_name = $1)",
            )
            .bind(table)
            .fetch_one(&db.pool)
            .await?;
            assert!(exists, "delivery.{table} must exist after migration");
        }
        assert!(
            open_engage_storage::schema_ready(&db.pool).await?,
            "schema_ready must be true after fresh migration"
        );
        // New + old job kinds both accepted by the 12-value CHECK.
        for kind in ["connector.deliver", "delivery.send", "segment.reconcile"] {
            sqlx::query(
                "INSERT INTO delivery.jobs (kind, payload) VALUES ($1, '{\"test\":true}'::jsonb)",
            )
            .bind(kind)
            .execute(&db.pool)
            .await?;
        }
        // AlreadyApplied branch re-runs every upgrade; must stay idempotent.
        for _ in 0..2 {
            let outcome = migrators::up(&db.pool).await?;
            assert!(
                matches!(outcome, migrators::UpOutcome::AlreadyApplied),
                "second up() must be AlreadyApplied, got {outcome:?}"
            );
            assert!(
                open_engage_storage::schema_ready(&db.pool).await?,
                "schema_ready must stay true after idempotent upgrade"
            );
        }
        let jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE payload = '{\"test\":true}'::jsonb",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(jobs, 3, "seeded jobs must survive idempotent upgrades");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn migration_fresh_db_reupgrade_is_already_applied() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        for _ in 0..2 {
            let outcome = migrators::up(&db.pool).await?;
            assert!(
                matches!(outcome, migrators::UpOutcome::AlreadyApplied),
                "up() on a migrated DB must be AlreadyApplied, got {outcome:?}"
            );
        }
        assert!(open_engage_storage::schema_ready(&db.pool).await?);
        sqlx::query(
            "INSERT INTO delivery.jobs (kind, payload) VALUES ('connector.deliver', '{\"test\":true}'::jsonb)",
        )
        .execute(&db.pool)
        .await?;
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 2. Storage repository invariants & secret hygiene
// ---------------------------------------------------------------------------

#[tokio::test]
async fn storage_connection_and_flow_invariants() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let mut tx = db.pool.begin().await?;
        let conn_rec = make_connection(
            &mut tx,
            &cfg,
            "meta",
            "Meta test",
            "db_secret_tok_999",
            json!({"ad_account_id": "act_42"}),
        )
        .await?;
        assert_eq!(conn_rec.secret_version, 1);
        assert_eq!(conn_rec.status, "connected");
        assert_eq!(conn_rec.active_flow_count, 0);
        assert_eq!(conn_rec.credentials_nonce.len(), 12);
        let ct_text = String::from_utf8_lossy(&conn_rec.credentials_ciphertext).to_string();
        assert!(
            !ct_text.contains("db_secret_tok_999"),
            "stored ciphertext must not contain the plaintext token"
        );
        assert!(
            !format!("{conn_rec:?}").contains("db_secret_tok_999"),
            "Debug output must not expose the plaintext token"
        );

        let segment_id = {
            // FK needs a real segment row; insert it inside this tx.
            let id: Uuid = sqlx::query_scalar(
                "INSERT INTO segments.segment_defs (name, kind, rule, mode) \
                 VALUES ('Seg repo', 'dynamic', $1::jsonb, 'incremental') RETURNING segment_id",
            )
            .bind(json!({"type": "attribute", "attribute": "country", "op": "exists"}))
            .fetch_one(&mut *tx)
            .await?;
            id
        };

        let flow = make_flow(
            &mut tx,
            conn_rec.connection_id,
            "Audience flow",
            "audience_sync",
            Some(segment_id),
            json!({"audience_id": "aud_1"}),
        )
        .await?;
        assert_eq!(flow.status, "paused");
        assert!(flow.tested_config_sha256.is_none());
        assert!(!store::flow_tested_ok(&flow, &conn_rec));

        let fp = store::flow_fingerprint(
            &flow.kind,
            &flow.target,
            flow.connection_id,
            conn_rec.secret_version,
            &conn_rec.public_config,
        );
        let fp_next_secret = store::flow_fingerprint(
            &flow.kind,
            &flow.target,
            flow.connection_id,
            conn_rec.secret_version + 1,
            &conn_rec.public_config,
        );
        assert_ne!(
            fp, fp_next_secret,
            "fingerprint must change with secret_version"
        );
        store::record_flow_test(&mut tx, flow.flow_id, &fp, true, None).await?;
        let tested = req(
            store::get_flow_tx(&mut tx, flow.flow_id).await?,
            "flow missing",
        )?;
        assert!(store::flow_tested_ok(&tested, &conn_rec));

        // Activation without touching target keeps the test fingerprint.
        let active = test_and_activate(&mut tx, &tested, &conn_rec).await?;
        assert_eq!(active.status, "active");
        assert!(store::flow_tested_ok(&active, &conn_rec));

        // Any target change auto-pauses and clears the tested fingerprint.
        let changed = req(
            store::update_flow(
                &mut tx,
                flow.flow_id,
                &FlowPatch {
                    target: Some(json!({"audience_id": "aud_2"})),
                    ..Default::default()
                },
            )
            .await?,
            "update_flow returned None",
        )?;
        assert_eq!(
            changed.status, "paused",
            "target change must auto-pause the flow"
        );
        assert!(changed.tested_config_sha256.is_none());
        assert!(!store::flow_tested_ok(&changed, &conn_rec));
        tx.commit().await?;

        // Credential rotation bumps secret_version and clears last test state.
        let mut tx = db.pool.begin().await?;
        let touched = req(
            store::touch_connection_test(
                &mut tx,
                conn_rec.connection_id,
                true,
                12,
                None,
                "connected",
                None,
                None,
            )
            .await?,
            "touch_connection_test returned None",
        )?;
        assert_eq!(touched.last_test_status.as_deref(), Some("passed"));
        let (ct, nonce) = req(
            encrypt_secret(
                &cfg.master_key,
                &json!({"access_token": "db_secret_tok_rotated"}).to_string(),
            ),
            "encrypt_secret failed",
        )?;
        let rotated = req(
            store::update_connection(
                &mut tx,
                conn_rec.connection_id,
                &ConnectionPatch {
                    credentials_ciphertext: Some(ct),
                    credentials_nonce: Some(nonce),
                    ..Default::default()
                },
            )
            .await?,
            "update_connection returned None",
        )?;
        assert_eq!(rotated.secret_version, 2);
        assert_eq!(
            rotated.last_test_status, None,
            "rotation must clear last_test_status"
        );
        tx.commit().await?;

        // Stats/list smoke checks over the same rows.
        let flows =
            store::list_flows(&db.pool, Some(conn_rec.connection_id), Some(segment_id)).await?;
        assert_eq!(flows.len(), 1);
        assert!(store::flow_exists(&db.pool, flow.flow_id).await?);
        let stats = store::delivery_stats(&db.pool).await?;
        assert_eq!(stats.queued, 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 3. Transactional segment fan-out
// ---------------------------------------------------------------------------

#[tokio::test]
async fn segment_fanout_enter_exit_dedupe_and_erasure() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let seg = make_segment(&db.pool, "Seg fanout").await?;
        let seg_other = make_segment(&db.pool, "Seg fanout other").await?;

        let (flow_a, flow_b, flow_c, flow_record) = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(&mut tx, &cfg, "meta", "Meta fanout", "fanout_tok", json!({})).await?;
            let a = make_flow(&mut tx, conn_rec.connection_id, "A aud", "audience_sync", Some(seg), json!({"audience_id": "aud_1", "remove_on_exit": true})).await?;
            let a = test_and_activate(&mut tx, &a, &conn_rec).await?;
            // Paused flow on same segment: never tested, never activated.
            let b = make_flow(&mut tx, conn_rec.connection_id, "B paused", "audience_sync", Some(seg), json!({"audience_id": "aud_1"})).await?;
            let c = make_flow(&mut tx, conn_rec.connection_id, "C other-seg", "audience_sync", Some(seg_other), json!({"audience_id": "aud_9"})).await?;
            let c = test_and_activate(&mut tx, &c, &conn_rec).await?;
            let r = make_flow(&mut tx, conn_rec.connection_id, "R record", "record_sync", Some(seg), json!({})).await?;
            let r = test_and_activate(&mut tx, &r, &conn_rec).await?;
            tx.commit().await?;
            (a, b, c, r)
        };

        // entered -> exactly one audience_batch/add for A, none for B/C.
        let env_entered = entered_envelope(seg, "usr_1", "entered");
        emit_lifecycle(&db.pool, "segment.membership.changed", Some("usr_1"), "test-dedupe-1", &env_entered).await?;
        let a_rows = deliveries_for(&db.pool, flow_a.flow_id).await?;
        assert_eq!(
            a_rows.len(),
            1,
            "active matching audience_sync flow must get exactly 1 delivery on entered, got {} (fan_out_lifecycle reads ev.data/ev.event_id but enqueue_outbound_for_event wraps the envelope under ev.payload)",
            a_rows.len()
        );
        let d0 = &a_rows[0];
        assert_eq!(d0.op, "add");
        assert_eq!(d0.kind, "audience_batch");
        assert_eq!(d0.status, "pending");
        let job_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver' \
             AND status = 'pending' AND payload->>'delivery_id' = $1",
        )
        .bind(d0.delivery_id.to_string())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_count, 1, "a pending connector.deliver job must reference the delivery");
        assert_eq!(delivery_count(&db.pool, flow_b.flow_id).await?, 0, "paused flow must get nothing");
        assert_eq!(delivery_count(&db.pool, flow_c.flow_id).await?, 0, "other-segment flow must get nothing");

        // Identical envelope (same event_id), different outbox dedupe_key:
        // (flow_id, event_id) fan-out dedupe must prevent a duplicate.
        emit_lifecycle(&db.pool, "segment.membership.changed", Some("usr_1"), "test-dedupe-1b", &env_entered).await?;
        assert_eq!(
            delivery_count(&db.pool, flow_a.flow_id).await?,
            1,
            "re-emitting the same envelope event_id must not duplicate the connector delivery"
        );

        // exited with remove_on_exit=true -> remove delivery for A.
        let env_exited = entered_envelope(seg, "usr_1", "exited");
        emit_lifecycle(&db.pool, "segment.membership.changed", Some("usr_1"), "test-dedupe-2", &env_exited).await?;
        assert_eq!(delivery_count_op(&db.pool, flow_a.flow_id, "remove").await?, 1);

        // A remove_on_exit=false flow created now must not get the exit.
        {
            let mut tx = db.pool.begin().await?;
            let conn_rec = req(store::get_connection(&db.pool, flow_a.connection_id).await?, "connection missing")?;
            let d = make_flow(&mut tx, conn_rec.connection_id, "D keep", "audience_sync", Some(seg), json!({"audience_id": "aud_1", "remove_on_exit": false})).await?;
            let flow_d = test_and_activate(&mut tx, &d, &conn_rec).await?;
            tx.commit().await?;
            let env_exited2 = entered_envelope(seg, "usr_1", "exited");
            emit_lifecycle(&db.pool, "segment.membership.changed", Some("usr_1"), "test-dedupe-3", &env_exited2).await?;
            assert_eq!(
                delivery_count(&db.pool, flow_d.flow_id).await?,
                0,
                "remove_on_exit=false flow must be skipped on exit"
            );
        }
        assert_eq!(delivery_count_op(&db.pool, flow_a.flow_id, "remove").await?, 2);

        // profile.deleted -> erasure remove for audience_sync, not record_sync.
        let record_before = delivery_count(&db.pool, flow_record.flow_id).await?;
        let env_deleted = store::outbound_envelope(
            "profile.deleted",
            Utc::now(),
            json!({"user_id": "usr_1"}),
        );
        emit_lifecycle(&db.pool, "profile.deleted", Some("usr_1"), "test-dedupe-4", &env_deleted).await?;
        assert_eq!(
            delivery_count_op(&db.pool, flow_a.flow_id, "remove").await?,
            3,
            "profile.deleted must enqueue an erasure remove for the audience_sync flow"
        );
        assert_eq!(
            delivery_count(&db.pool, flow_record.flow_id).await?,
            record_before,
            "record_sync flow must not receive profile.deleted fan-out"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 4. Tracked custom-event fan-out & PII scrubbing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tracked_event_fanout_scrubs_pii_and_dedupes() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let (meta_purchase, meta_signup, slack_flow) = {
            let mut tx = db.pool.begin().await?;
            let meta = make_connection(&mut tx, &cfg, "meta", "Meta events", "meta_evt_tok", json!({})).await?;
            let p = make_flow(&mut tx, meta.connection_id, "Purchase forward", "event_forward", None, json!({"pixel_id": "px_1", "event_names": ["Purchase"], "event_mappings": {"Purchase": "Purchase"}})).await?;
            let p = test_and_activate(&mut tx, &p, &meta).await?;
            let s = make_flow(&mut tx, meta.connection_id, "Signup forward", "event_forward", None, json!({"pixel_id": "px_1", "event_names": ["Signup"]})).await?;
            let s = test_and_activate(&mut tx, &s, &meta).await?;
            let slack = make_connection(&mut tx, &cfg, "slack", "Slack notify", "xoxb-test", json!({})).await?;
            let n = make_flow(&mut tx, slack.connection_id, "Slack purchase", "notification", None, json!({"channel": "C1", "event_types": ["Purchase"]})).await?;
            let n = test_and_activate(&mut tx, &n, &slack).await?;
            tx.commit().await?;
            (p, s, n)
        };

        let event_id = Uuid::now_v7();
        let payload = json!({
            "event_type": "Purchase",
            "properties": {"value": 19.99, "currency": "USD", "email": "raw_pii@example.com"},
        });
        {
            let mut tx = db.pool.begin().await?;
            open_engage_storage::ingestion::insert_journey_signal(
                &mut tx, event_id, "usr_1", "Purchase", Utc::now(), &payload,
            )
            .await?;
            tx.commit().await?;
        }

        let purchase_rows = deliveries_for(&db.pool, meta_purchase.flow_id).await?;
        assert_eq!(purchase_rows.len(), 1, "Purchase flow must get exactly 1 event delivery");
        let d = &purchase_rows[0];
        assert_eq!(d.kind, "event");
        assert_eq!(d.op, "send");
        let props = d.payload.get("properties").cloned().unwrap_or(Value::Null);
        assert_eq!(props.get("value").and_then(Value::as_f64), Some(19.99));
        assert_eq!(props.get("currency").and_then(Value::as_str), Some("USD"));
        assert!(
            !d.payload.to_string().contains("raw_pii@example.com"),
            "delivery payload must not contain raw PII email: {}",
            d.payload
        );
        assert!(props.get("email").is_none(), "sanitized properties must drop the email key");
        assert_eq!(delivery_count(&db.pool, meta_signup.flow_id).await?, 0, "Signup-only flow must not match Purchase");
        let slack_rows = deliveries_for(&db.pool, slack_flow.flow_id).await?;
        assert_eq!(slack_rows.len(), 1, "Slack notification flow must get 1 delivery");
        assert_eq!(slack_rows[0].kind, "notification");

        // Same event_id again: journey_signals dedupe suppresses re-fan-out.
        {
            let mut tx = db.pool.begin().await?;
            open_engage_storage::ingestion::insert_journey_signal(
                &mut tx, event_id, "usr_1", "Purchase", Utc::now(), &payload,
            )
            .await?;
            tx.commit().await?;
        }
        assert_eq!(delivery_count(&db.pool, meta_purchase.flow_id).await?, 1, "retried ingestion must not double-forward");
        assert_eq!(delivery_count(&db.pool, slack_flow.flow_id).await?, 1);

        // Unmapped custom event matches nothing.
        {
            let mut tx = db.pool.begin().await?;
            open_engage_storage::ingestion::insert_journey_signal(
                &mut tx,
                Uuid::now_v7(),
                "usr_1",
                "UnmappedEvent",
                Utc::now(),
                &json!({"event_type": "UnmappedEvent", "properties": {"value": 1}}),
            )
            .await?;
            tx.commit().await?;
        }
        assert_eq!(delivery_count(&db.pool, meta_purchase.flow_id).await?, 1, "UnmappedEvent must not reach the Purchase flow");
        assert_eq!(delivery_count(&db.pool, slack_flow.flow_id).await?, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 5. Engine worker happy path: Meta auto-create audience + hashed add
// ---------------------------------------------------------------------------

#[tokio::test]
async fn worker_meta_auto_create_audience_and_delivers() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|r: &RecordedRequest| {
            if r.target.contains("customaudiences") {
                (200, vec![], r#"{"id":"aud_created_123"}"#.to_string())
            } else if r.target.contains("/users") {
                (200, vec![], r#"{"success":true}"#.to_string())
            } else {
                (200, vec![], "{}".to_string())
            }
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg worker").await?;
        make_membership(&db.pool, seg, "usr_w1").await?;
        make_profile(&db.pool, "usr_w1", json!({"email": "WorkerUser@Example.com"})).await?;

        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta worker",
                "worker_secret_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Auto audience",
                "audience_sync",
                Some(seg),
                json!({"audience_name": "Auto Audience", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };

        let delivery_id = ensure_segment_delivery(&db.pool, flow.flow_id, seg, "usr_w1", "entered", "happy").await?;
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;

        let delivered = req(store::get_delivery(&db.pool, delivery_id).await?, "delivery missing")?;
        assert_eq!(delivered.status, "delivered", "delivery must be delivered, last_error={:?}", delivered.last_error);
        assert_eq!(delivered.failed_count, 0);
        assert!(delivered.delivered_at.is_some());

        let reqs = server.requests();
        assert!(
            reqs.iter().any(|r| r.method == "POST" && r.target.contains("customaudiences")),
            "mock must receive the customaudiences create POST, got: {:?}",
            reqs.iter().map(|r| r.target.as_str()).collect::<Vec<_>>()
        );
        assert!(
            reqs.iter().any(|r| r.method == "POST" && r.target.contains("/aud_created_123/users")),
            "mock must receive POST /aud_created_123/users, got: {:?}",
            reqs.iter().map(|r| r.target.as_str()).collect::<Vec<_>>()
        );
        assert!(
            reqs.iter().any(|r| r.headers.iter().any(|(k, v)| {
                k.eq_ignore_ascii_case("authorization") && v.contains("worker_secret_tok_abc")
            })),
            "provider calls must carry the decrypted bearer token in the Authorization header"
        );
        let expected_hash = format!("{:x}", Sha256::digest(b"workeruser@example.com"));
        let users_bodies: Vec<&str> = reqs
            .iter()
            .filter(|r| r.target.contains("/users"))
            .map(|r| r.body.as_str())
            .collect();
        assert!(
            users_bodies.iter().any(|b| b.contains(&expected_hash)),
            "users body must contain sha256(workeruser@example.com)={expected_hash}, got: {users_bodies:?}"
        );
        assert!(
            !users_bodies.iter().any(|b| b.contains("WorkerUser@Example.com")),
            "users body must not contain the plaintext email"
        );

        let fresh_flow = req(store::get_flow(&db.pool, flow.flow_id).await?, "flow missing")?;
        assert_eq!(fresh_flow.target.get("audience_id").and_then(Value::as_str), Some("aud_created_123"), "auto-created audience_id must be merged into flow.target");
        assert_eq!(fresh_flow.status, "active");
        let fresh_conn = req(store::get_connection(&db.pool, flow.connection_id).await?, "connection missing")?;
        assert!(
            store::flow_tested_ok(&fresh_flow, &fresh_conn),
            "fingerprint must be refreshed after auto-create so flow_tested_ok stays true"
        );

        let previews = format!(
            "{} {} {}",
            delivered.request_preview, delivered.response_preview, delivered.payload
        );
        assert!(!previews.contains("worker_secret_tok_abc"), "DB previews/payload must not contain the access token");
        assert!(!previews.contains("WorkerUser@Example.com"), "DB previews/payload must not contain the plaintext email");
        assert_eq!(processing_job_count(&db.pool).await?, 0, "no job may be left in processing");
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 6. Worker gates: auth-invalid (190), retryable 429, stale fingerprint
// ---------------------------------------------------------------------------

#[tokio::test]
async fn worker_auth_invalid_pauses_flow_and_dead_letters() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|_r: &RecordedRequest| {
            (
                400,
                vec![],
                r#"{"error":{"code":190,"type":"OAuthException","message":"Invalid token"}}"#
                    .to_string(),
            )
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg auth").await?;
        make_membership(&db.pool, seg, "usr_w1").await?;
        make_profile(
            &db.pool,
            "usr_w1",
            json!({"email": "WorkerUser@Example.com"}),
        )
        .await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta auth",
                "worker_secret_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Auth aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_preset", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };
        let delivery_id =
            ensure_segment_delivery(&db.pool, flow.flow_id, seg, "usr_w1", "entered", "auth")
                .await?;
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;

        let d = req(
            store::get_delivery(&db.pool, delivery_id).await?,
            "delivery missing",
        )?;
        assert_eq!(
            d.status, "dead",
            "auth-invalid delivery must be dead, got {}",
            d.status
        );
        let conn_rec = req(
            store::get_connection(&db.pool, flow.connection_id).await?,
            "connection missing",
        )?;
        assert_eq!(conn_rec.status, "needs_attention");
        let f = req(
            store::get_flow(&db.pool, flow.flow_id).await?,
            "flow missing",
        )?;
        assert_eq!(
            f.status, "paused",
            "auth-invalid must pause active flows on the connection"
        );
        assert_eq!(processing_job_count(&db.pool).await?, 0);
        assert!(
            server.count_matching("/users") >= 1,
            "mock must have been called"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn worker_retryable_429_reschedules_without_hammering() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|_r: &RecordedRequest| {
            (
                429,
                vec![("Retry-After".to_string(), "60".to_string())],
                r#"{"error":{"code":17,"message":"rate"}}"#.to_string(),
            )
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg 429").await?;
        make_membership(&db.pool, seg, "usr_w1").await?;
        make_profile(
            &db.pool,
            "usr_w1",
            json!({"email": "WorkerUser@Example.com"}),
        )
        .await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta 429",
                "worker_secret_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "429 aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_preset", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };
        let delivery_id =
            ensure_segment_delivery(&db.pool, flow.flow_id, seg, "usr_w1", "entered", "429")
                .await?;

        // Exactly one tick.
        open_engage_engine::connectors::tick(&db.pool, &cfg).await?;

        let d = req(
            store::get_delivery(&db.pool, delivery_id).await?,
            "delivery missing",
        )?;
        assert_eq!(
            d.status, "pending",
            "429 retryable delivery must be rescheduled to pending, got {}",
            d.status
        );
        assert!(
            d.due_at > Utc::now(),
            "rescheduled delivery due_at must be in the future, due_at={}",
            d.due_at
        );
        assert_eq!(
            processing_job_count(&db.pool).await?,
            0,
            "no job may be stuck in processing"
        );
        assert_eq!(
            server.requests().len(),
            1,
            "worker must call the provider exactly once, got {} requests; status={} last_error={:?} code={:?} preview={} attempts={} base={} env={:?}",
            server.requests().len(),
            d.status,
            d.last_error,
            d.last_status_code,
            d.response_preview,
            d.attempts,
            server.base_url,
            std::env::var("OPENENGAGE_META_BASE_URL")
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn worker_stale_fingerprint_after_rotation_cancels_without_sending() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler =
            Arc::new(|_r: &RecordedRequest| (200, vec![], r#"{"success":true}"#.to_string()));
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg stale").await?;
        make_profile(
            &db.pool,
            "usr_w1",
            json!({"email": "WorkerUser@Example.com"}),
        )
        .await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta stale",
                "worker_secret_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Stale aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_preset", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };

        // Rotate credentials: secret_version bumps, tested fingerprint stale.
        {
            let mut tx = db.pool.begin().await?;
            let (ct, nonce) = req(
                encrypt_secret(
                    &cfg.master_key,
                    &json!({"access_token": "rotated_tok_xyz"}).to_string(),
                ),
                "encrypt_secret failed",
            )?;
            let rotated = req(
                store::update_connection(
                    &mut tx,
                    flow.connection_id,
                    &ConnectionPatch {
                        credentials_ciphertext: Some(ct),
                        credentials_nonce: Some(nonce),
                        ..Default::default()
                    },
                )
                .await?,
                "update_connection returned None",
            )?;
            assert_eq!(rotated.secret_version, 2);
            tx.commit().await?;
        }
        let fresh_flow = req(
            store::get_flow(&db.pool, flow.flow_id).await?,
            "flow missing",
        )?;
        let fresh_conn = req(
            store::get_connection(&db.pool, flow.connection_id).await?,
            "connection missing",
        )?;
        assert!(
            !store::flow_tested_ok(&fresh_flow, &fresh_conn),
            "rotated credentials must invalidate the tested fingerprint"
        );

        let delivery_id =
            ensure_segment_delivery(&db.pool, flow.flow_id, seg, "usr_w1", "entered", "stale")
                .await?;
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;

        let d = req(
            store::get_delivery(&db.pool, delivery_id).await?,
            "delivery missing",
        )?;
        assert_eq!(
            d.status, "cancelled",
            "stale-fingerprint delivery must be cancelled, got {}",
            d.status
        );
        let reason = d.last_error.clone().unwrap_or_default();
        assert!(
            reason.contains("test"),
            "cancel reason should mention that a flow test is required, got: {reason}"
        );
        let f = req(
            store::get_flow(&db.pool, flow.flow_id).await?,
            "flow missing",
        )?;
        assert_eq!(
            f.status, "paused",
            "stale-fingerprint gate must pause the flow"
        );
        assert_eq!(
            server.requests().len(),
            0,
            "no provider call may happen with an untested rotated config"
        );
        assert_eq!(processing_job_count(&db.pool).await?, 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 7. Journey partner_sync queueing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn journey_partner_sync_queueing_lease_and_missing_flow() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let seg = make_segment(&db.pool, "Seg journey").await?;
        let (active_flow, paused_flow) = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(&mut tx, &cfg, "meta", "Meta journey", "journey_tok", json!({})).await?;
            let a = make_flow(&mut tx, conn_rec.connection_id, "Journey aud", "audience_sync", Some(seg), json!({"audience_id": "aud_j"})).await?;
            let a = test_and_activate(&mut tx, &a, &conn_rec).await?;
            let p = make_flow(&mut tx, conn_rec.connection_id, "Journey paused", "audience_sync", Some(seg), json!({"audience_id": "aud_j"})).await?;
            tx.commit().await?;
            (a, p)
        };

        // Minimal journey chain: def -> revision v1 -> running run with lease.
        let lease_id = Uuid::now_v7();
        let (journey_id, run_id) = {
            let mut tx = db.pool.begin().await?;
            let journey_id: Uuid = sqlx::query_scalar(
                "INSERT INTO journeys.journey_defs (name) VALUES ('Journey ts3') RETURNING journey_id",
            )
            .fetch_one(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO journeys.journey_revisions (journey_id, version, definition) \
                 VALUES ($1, 1, '{}'::jsonb)",
            )
            .bind(journey_id)
            .execute(&mut *tx)
            .await?;
            let run_id: Uuid = sqlx::query_scalar(
                "INSERT INTO journeys.journey_runs (journey_id, journey_version, user_id, status, lease_id, lease_until) \
                 VALUES ($1, 1, 'usr_j1', 'running', $2, clock_timestamp() + interval '5 minutes') \
                 RETURNING run_id",
            )
            .bind(journey_id)
            .bind(lease_id)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            (journey_id, run_id)
        };

        store::enqueue_partner_sync_for_run(
            &db.pool, run_id, lease_id, journey_id, "usr_j1", "node_1", active_flow.flow_id, "add", "fail",
        )
        .await?;
        let rows = deliveries_for(&db.pool, active_flow.flow_id).await?;
        assert_eq!(rows.len(), 1, "partner sync must create exactly 1 journey_step delivery");
        assert_eq!(rows[0].kind, "journey_step");
        assert_eq!(rows[0].op, "add");
        assert_eq!(
            rows[0].payload.get("user_ids"),
            Some(&json!(["usr_j1"])),
            "payload.user_ids must be [usr_j1], got {}",
            rows[0].payload
        );
        let job_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver' \
             AND payload->>'delivery_id' = $1",
        )
        .bind(rows[0].delivery_id.to_string())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_count, 1, "a connector.deliver job must exist for the journey_step");

        // Idempotent re-call with the same args: no duplicate delivery.
        store::enqueue_partner_sync_for_run(
            &db.pool, run_id, lease_id, journey_id, "usr_j1", "node_1", active_flow.flow_id, "add", "fail",
        )
        .await?;
        assert_eq!(delivery_count(&db.pool, active_flow.flow_id).await?, 1, "partner sync must be dedupe-idempotent");

        // Wrong lease -> Conflict.
        let wrong = store::enqueue_partner_sync_for_run(
            &db.pool, run_id, Uuid::now_v7(), journey_id, "usr_j1", "node_1", active_flow.flow_id, "add", "fail",
        )
        .await;
        assert!(
            matches!(wrong, Err(StorageError::Conflict(_))),
            "wrong lease must return StorageError::Conflict, got {wrong:?}"
        );

        // Inactive flow: "continue" is a no-op Ok, "fail" is NotFound.
        store::enqueue_partner_sync_for_run(
            &db.pool, run_id, lease_id, journey_id, "usr_j1", "node_1", paused_flow.flow_id, "add", "continue",
        )
        .await?;
        assert_eq!(delivery_count(&db.pool, paused_flow.flow_id).await?, 0, "continue must insert no delivery for an inactive flow");
        let failed = store::enqueue_partner_sync_for_run(
            &db.pool, run_id, lease_id, journey_id, "usr_j1", "node_1", paused_flow.flow_id, "add", "fail",
        )
        .await;
        assert!(
            matches!(failed, Err(StorageError::NotFound(_))),
            "inactive flow with on_missing_flow=fail must return StorageError::NotFound, got {failed:?}"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

// ---------------------------------------------------------------------------
// 7. Activation reliability regressions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn worker_erasure_removal_paused_flow_and_action_required() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|r: &RecordedRequest| {
            if r.method == "DELETE" && r.target.contains("/users") {
                (200, vec![], r#"{"success":true}"#.to_string())
            } else {
                (200, vec![], "{}".to_string())
            }
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg erasure").await?;
        let (paused_flow, missing_target_flow) = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta erasure",
                "erasure_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let paused = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Paused audience",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_erase", "identifier_priority": ["email"]}),
            )
            .await?;
            let missing = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "No target yet",
                "audience_sync",
                Some(seg),
                json!({"audience_name": "Not created yet"}),
            )
            .await?;
            tx.commit().await?;
            (paused, missing)
        };
        let hash = format!("{:x}", Sha256::digest(b"erased@example.com"));
        let payload = open_engage_engine::connectors::removal::build_erasure_removal_payload(
            Uuid::now_v7(),
            "meta",
            vec![json!({"email_sha256": hash})],
            json!({"audience_id": "aud_erase"}),
        );
        let delivery_id = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: paused_flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "remove".to_string(),
                        subject_id: None,
                        dedupe_key: format!("erasure:test:{}", paused_flow.flow_id.simple()),
                        payload: payload.clone(),
                        max_attempts: None,
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "erasure delivery not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, paused_flow.flow_id).await?;
        let delivered = req(
            store::get_delivery(&db.pool, delivery_id).await?,
            "erasure delivery missing",
        )?;
        assert_eq!(
            delivered.status, "delivered",
            "paused flow erasure removal should deliver, last_error={:?}",
            delivered.last_error
        );
        let requests = server.requests();
        assert!(
            requests.iter().any(|r| r.method == "DELETE"
                && r.target.contains("/aud_erase/users")
                && r.body.contains(&hash)),
            "provider must receive hashed DELETE for paused flow"
        );
        let paused_fresh = req(
            store::get_flow(&db.pool, paused_flow.flow_id).await?,
            "flow missing",
        )?;
        assert_eq!(
            paused_fresh.status, "paused",
            "erasure removal must not reactivate a paused flow"
        );

        // Missing existing target: terminal action required, never success.
        let before = server.requests().len();
        let missing_delivery = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: missing_target_flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "remove".to_string(),
                        subject_id: None,
                        dedupe_key: format!(
                            "erasure:test:{}",
                            missing_target_flow.flow_id.simple()
                        ),
                        payload,
                        max_attempts: None,
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "missing-target erasure delivery not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, missing_target_flow.flow_id).await?;
        let blocked = req(
            store::get_delivery(&db.pool, missing_delivery).await?,
            "missing-target delivery missing",
        )?;
        assert_eq!(blocked.status, "dead");
        assert_eq!(
            blocked.last_error.as_deref(),
            Some("erasure_removal_remote_target_missing")
        );
        assert_eq!(
            server.requests().len(),
            before,
            "missing target erasure removal must not call provider"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn worker_eligibility_gating_all_and_mixed() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|r: &RecordedRequest| {
            if r.method == "POST" && r.target.contains("/users") {
                (200, vec![], r#"{"success":true}"#.to_string())
            } else {
                (200, vec![], "{}".to_string())
            }
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg gate").await?;
        make_membership(&db.pool, seg, "usr_ok").await?;
        make_membership(&db.pool, seg, "usr_gated").await?;
        make_profile(&db.pool, "usr_ok", json!({"email": "ok@example.com"})).await?;
        // Deliberately no ads consents for this profile.
        sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_gated', $1)")
            .bind(json!({"email": "gated@example.com"}))
            .execute(&db.pool)
            .await?;

        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta gate",
                "gate_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Gate aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_gate", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };

        let mixed = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "gate-mixed".to_string(),
                        payload: json!({"user_ids": ["usr_ok", "usr_gated"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 2,
                    },
                )
                .await?,
                "mixed delivery not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let d = req(store::get_delivery(&db.pool, mixed).await?, "mixed missing")?;
        assert_eq!(d.status, "partial", "last_error={:?}", d.last_error);
        assert_eq!(d.success_count, 1);
        assert_eq!(d.failed_count, 1);
        let summary = d.failure_summary.to_string();
        assert!(summary.contains("eligibility_gated"), "summary={summary}");
        let preview = d.request_preview.to_string();
        assert!(!preview.contains("usr_ok") && !preview.contains("usr_gated"));
        let ok_hash = format!("{:x}", Sha256::digest(b"ok@example.com"));
        let gated_hash = format!("{:x}", Sha256::digest(b"gated@example.com"));
        let bodies: String = server
            .requests()
            .iter()
            .filter(|r| r.method == "POST" && r.target.contains("/users"))
            .map(|r| r.body.clone())
            .collect();
        assert!(
            bodies.contains(&ok_hash),
            "allowed user missing from provider call"
        );
        assert!(!bodies.contains(&gated_hash), "gated user reached provider");
        let calls_before_all_gated = server
            .requests()
            .iter()
            .filter(|r| r.method == "POST" && r.target.contains("/users"))
            .count();

        let all_gated = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "gate-all".to_string(),
                        payload: json!({"user_ids": ["usr_gated"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "gated delivery not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let g = req(
            store::get_delivery(&db.pool, all_gated).await?,
            "gated missing",
        )?;
        assert_eq!(g.status, "cancelled", "last_error={:?}", g.last_error);
        assert_eq!(g.last_error.as_deref(), Some("eligibility_gated"));
        assert_eq!(g.success_count, 0);
        assert!(g.failure_summary.to_string().contains("eligibility_gated"));
        let calls_after = server
            .requests()
            .iter()
            .filter(|r| r.method == "POST" && r.target.contains("/users"))
            .count();
        assert_eq!(
            calls_after, calls_before_all_gated,
            "all-gated delivery must not call provider"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn worker_membership_fence_stale_add_and_retained_remove() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|r: &RecordedRequest| {
            if r.method == "POST" && r.target.contains("/users") {
                (200, vec![], r#"{"success":true}"#.to_string())
            } else {
                (200, vec![], "{}".to_string())
            }
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg fence").await?;
        make_membership(&db.pool, seg, "usr_member").await?;
        make_profile(
            &db.pool,
            "usr_member",
            json!({"email": "member@example.com"}),
        )
        .await?;
        make_profile(&db.pool, "usr_left", json!({"email": "left@example.com"})).await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta fence",
                "fence_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Fence aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_fence", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };

        let stale_add = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "fence-stale-add".to_string(),
                        payload: json!({"user_ids": ["usr_left"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "stale add not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let d = req(
            store::get_delivery(&db.pool, stale_add).await?,
            "stale add missing",
        )?;
        assert_eq!(d.status, "cancelled");
        assert_eq!(d.last_error.as_deref(), Some("membership_stale"));
        assert!(
            server.count_matching("/users") == 0,
            "stale add must not call provider"
        );

        let retained_remove = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "remove".to_string(),
                        subject_id: None,
                        dedupe_key: "fence-retained-remove".to_string(),
                        payload: json!({"user_ids": ["usr_member"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "retained remove not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let r = req(
            store::get_delivery(&db.pool, retained_remove).await?,
            "retained remove missing",
        )?;
        assert_eq!(r.status, "cancelled");
        assert_eq!(r.last_error.as_deref(), Some("membership_retained"));
        assert!(
            server.count_matching("/users") == 0,
            "retained member removal must not call provider"
        );

        // Mixed batch only sends the currently qualified member.
        let mixed = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "fence-mixed".to_string(),
                        payload: json!({"user_ids": ["usr_member", "usr_left"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 2,
                    },
                )
                .await?,
                "mixed fence delivery not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let m = req(store::get_delivery(&db.pool, mixed).await?, "mixed missing")?;
        assert_eq!(m.status, "partial", "mixed delivery status={} last_error={:?} code={:?} preview={} attempts={} base={} env={:?}", m.status, m.last_error, m.last_status_code, m.response_preview, m.attempts, server.base_url, std::env::var("OPENENGAGE_META_BASE_URL"));
        assert_eq!(m.success_count, 1);
        assert!(m.failure_summary.to_string().contains("membership_stale"));
        let bodies: String = server
            .requests()
            .iter()
            .filter(|r| r.method == "POST" && r.target.contains("/users"))
            .map(|r| r.body.clone())
            .collect();
        let member_hash = format!("{:x}", Sha256::digest(b"member@example.com"));
        let left_hash = format!("{:x}", Sha256::digest(b"left@example.com"));
        assert!(bodies.contains(&member_hash));
        assert!(!bodies.contains(&left_hash));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn worker_replay_guards_and_expired_job_recovery() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let seg = make_segment(&db.pool, "Seg replay").await?;
        make_profile(&db.pool, "usr_r", json!({"email": "replay@example.com"})).await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta replay",
                "replay_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Replay aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_replay", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };

        let insert_raw = |dedupe: &'static str, status: &'static str, success: i32, failed: i32, last_error: Option<&'static str>, payload: Value| {
            let pool = db.pool.clone();
            let flow_id = flow.flow_id;
            async move {
                let id: Uuid = sqlx::query_scalar(
                    "INSERT INTO delivery.connector_deliveries \
                     (flow_id, kind, op, dedupe_key, payload, status, item_count, success_count, failed_count, last_error, failure_summary, delivered_at) \
                     VALUES ($1, 'audience_batch', 'add', $2, $3, $4, $5, $6, $7, $8, $9, \
                       CASE WHEN $4 IN ('delivered','partial') THEN clock_timestamp() ELSE NULL END) RETURNING delivery_id",
                )
                .bind(flow_id)
                .bind(dedupe)
                .bind(payload)
                .bind(status)
                .bind(success + failed)
                .bind(success)
                .bind(failed)
                .bind(last_error)
                .bind(if status == "dead" {
                    json!([{"reason": last_error.unwrap_or("provider_permanent"), "count": 1, "retriable": false}])
                } else {
                    json!([])
                })
                .fetch_one(&pool)
                .await?;
                Ok::<Uuid, sqlx::Error>(id)
            }
        };

        let delivered = insert_raw("r-delivered", "delivered", 1, 0, None, json!({"user_ids":["usr_r"]})).await?;
        let partial = insert_raw("r-partial", "partial", 1, 1, Some("provider_permanent"), json!({"user_ids":["usr_r"]})).await?;
        let ambiguous = insert_raw("r-ambiguous", "dead", 0, 1, Some("ambiguous_provider_outcome"), json!({"user_ids":["usr_r"]})).await?;
        let erasure = insert_raw(
            "r-erasure",
            "dead",
            0,
            1,
            Some("provider_config"),
            open_engage_engine::connectors::removal::build_erasure_removal_payload(
                Uuid::now_v7(),
                "meta",
                vec![json!({"email_sha256": format!("{:x}", Sha256::digest(b"replay@example.com"))})],
                json!({"audience_id": "aud_replay"}),
            ),
        ).await?;
        let safe_dead = insert_raw("r-safe", "dead", 0, 1, Some("provider_permanent"), json!({"user_ids":["usr_r"]})).await?;

        let delivered_rec = req(store::get_delivery(&db.pool, delivered).await?, "delivered missing")?;
        let partial_rec = req(store::get_delivery(&db.pool, partial).await?, "partial missing")?;
        let ambiguous_rec = req(store::get_delivery(&db.pool, ambiguous).await?, "ambiguous missing")?;
        let erasure_rec = req(store::get_delivery(&db.pool, erasure).await?, "erasure missing")?;
        assert_eq!(store::replay_block_reason(&delivered_rec), Some("delivery_has_accepted_items"));
        assert_eq!(store::replay_block_reason(&partial_rec), Some("delivery_has_accepted_items"));
        assert_eq!(store::replay_block_reason(&ambiguous_rec), Some("ambiguous_outcome_not_replayable"));
        assert_eq!(store::replay_block_reason(&erasure_rec), Some("erasure_removal_not_replayable"));
        for id in [delivered, partial, ambiguous, erasure] {
            let mut tx = db.pool.begin().await?;
            assert!(
                store::replay_delivery(&mut tx, id).await?.is_none(),
                "blocked delivery {id} must not replay"
            );
            tx.rollback().await?;
        }
        let replayed = store::replay_retriable(&db.pool, Some(flow.flow_id), 100).await?;
        assert!(replayed.len() == 1, "only safe dead delivery should replay, got {replayed:?}");
        let replay_row = req(store::get_delivery(&db.pool, replayed[0]).await?, "replay missing")?;
        assert_eq!(replay_row.status, "pending");
        assert_ne!(replayed[0], safe_dead);

        // Lease fencing: stale finish must not mutate the delivery.
        let lease1 = Uuid::now_v7();
        let lease2 = Uuid::now_v7();
        let due = Utc::now();
        let fenced_id = {
            let mut tx = db.pool.begin().await?;
            let id: Uuid = sqlx::query_scalar(
                "INSERT INTO delivery.connector_deliveries \
                 (flow_id, kind, op, dedupe_key, payload, status, item_count) \
                 VALUES ($1,'audience_batch','add','r-fence',$2,'pending',1) RETURNING delivery_id",
            )
            .bind(flow.flow_id)
            .bind(json!({"user_ids": ["usr_r"]}))
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            id
        };
        {
            let mut tx = db.pool.begin().await?;
            let claimed = store::claim_delivery(&mut tx, fenced_id, lease1, due).await?;
            assert!(claimed.is_some());
            let finish = DeliveryFinish {
                status: "delivered".to_string(),
                last_status_code: Some(200),
                last_error: None,
                provider_ref: None,
                item_count: 1,
                success_count: 1,
                failed_count: 0,
                failure_summary: json!([]),
                request_preview: json!({}),
                response_preview: json!({}),
            };
            assert!(
                !store::finish_delivery_fenced(&mut tx, fenced_id, lease2, &finish).await?,
                "wrong lease must not finish"
            );
            assert!(store::finish_delivery_fenced(&mut tx, fenced_id, lease1, &finish).await?);
            tx.commit().await?;
        }

        // Expired processing job+delivery (non-snapshot) => ambiguous dead, never resubmitted.
        let orphan_id = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "r-orphan".to_string(),
                        payload: json!({"user_ids": ["usr_r"]}),
                        max_attempts: None,
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "orphan not inserted",
            )?;
            tx.commit().await?;
            id
        };
        sqlx::query(
            "UPDATE delivery.connector_deliveries SET status='processing', attempts=1, \
             lease_id=gen_random_uuid(), lease_until=clock_timestamp() - interval '1 minute' \
             WHERE delivery_id=$1",
        )
        .bind(orphan_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE delivery.jobs SET status='processing', lease_id=gen_random_uuid(), \
             lease_until=clock_timestamp() - interval '1 minute' \
             WHERE kind='connector.deliver' AND payload->>'delivery_id'=$1",
        )
        .bind(orphan_id.to_string())
        .execute(&db.pool)
        .await?;
        let recovered = store::recover_connector_work(&db.pool).await?;
        assert!(recovered >= 1);
        let orphan = req(store::get_delivery(&db.pool, orphan_id).await?, "orphan missing")?;
        assert_eq!(orphan.status, "dead");
        assert_eq!(orphan.last_error.as_deref(), Some("ambiguous_provider_outcome"));
        let job_status: String = sqlx::query_scalar(
            "SELECT status FROM delivery.jobs WHERE kind='connector.deliver' \
             AND payload->>'delivery_id'=$1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(orphan_id.to_string())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_status, "dead");

        // Expired snapshot expansion without children is safe to requeue.
        let snapshot_id = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_snapshot".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "r-snapshot-orphan".to_string(),
                        payload: json!({"trigger": "test"}),
                        max_attempts: None,
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "snapshot orphan not inserted",
            )?;
            tx.commit().await?;
            id
        };
        sqlx::query(
            "UPDATE delivery.connector_deliveries SET status='processing', attempts=1, \
             lease_id=gen_random_uuid(), lease_until=clock_timestamp() - interval '1 minute' \
             WHERE delivery_id=$1",
        )
        .bind(snapshot_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE delivery.jobs SET status='processing', lease_id=gen_random_uuid(), \
             lease_until=clock_timestamp() - interval '1 minute' \
             WHERE kind='connector.deliver' AND payload->>'delivery_id'=$1",
        )
        .bind(snapshot_id.to_string())
        .execute(&db.pool)
        .await?;
        let _ = store::recover_connector_work(&db.pool).await?;
        let snap = req(store::get_delivery(&db.pool, snapshot_id).await?, "snapshot missing")?;
        assert_eq!(snap.status, "pending");
        let snap_job: String = sqlx::query_scalar(
            "SELECT status FROM delivery.jobs WHERE kind='connector.deliver' \
             AND payload->>'delivery_id'=$1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(snapshot_id.to_string())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(snap_job, "pending");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn snapshot_expansion_aggregates_children_and_reconciles_removals() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|r: &RecordedRequest| {
            if r.method == "POST" && r.target.contains("/users") {
                (200, vec![], r#"{"success":true}"#.to_string())
            } else if r.method == "DELETE" && r.target.contains("/users") {
                (
                    400,
                    vec![],
                    r#"{"error":{"code":100,"message":"removal rejected"}}"#.to_string(),
                )
            } else {
                (200, vec![], "{}".to_string())
            }
        });
        let server = MockServer::start(handler)?;
        let _env = EnvGuard::set_meta_base(&server.base_url);

        let seg = make_segment(&db.pool, "Seg snapshot").await?;
        for user in ["u1", "u2", "u3"] {
            make_membership(&db.pool, seg, user).await?;
            make_profile(&db.pool, user, json!({"email": format!("{user}@example.com")})).await?;
        }
        make_profile(&db.pool, "usr_left", json!({"email": "left@example.com"})).await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection(
                &mut tx,
                &cfg,
                "meta",
                "Meta snapshot",
                "snap_tok_abc",
                json!({"ad_account_id": "act_42"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Snapshot aud",
                "audience_sync",
                Some(seg),
                json!({"audience_id": "aud_snap", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };
        // Local history: usr_left was previously delivered to this flow and is no longer a member.
        sqlx::query(
            "INSERT INTO delivery.connector_deliveries \
             (flow_id, kind, op, dedupe_key, payload, status, item_count, success_count, failed_count, delivered_at) \
             VALUES ($1, 'audience_batch', 'add', 'history-left', $2, 'delivered', 1, 1, 0, clock_timestamp())",
        )
        .bind(flow.flow_id)
        .bind(json!({"user_ids": ["usr_left"]}))
        .execute(&db.pool)
        .await?;

        let parent_id = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_snapshot".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "snap-parent-test".to_string(),
                        payload: json!({"trigger": "manual_sync_now"}),
                        max_attempts: None,
                        due_at: None,
                        item_count: 3,
                    },
                )
                .await?,
                "parent not inserted",
            )?;
            tx.commit().await?;
            id
        };
        for _ in 0..12 {
            open_engage_engine::connectors::tick(&db.pool, &cfg).await?;
            let status: String = sqlx::query_scalar(
                "SELECT status FROM delivery.connector_deliveries WHERE delivery_id=$1",
            )
            .bind(parent_id)
            .fetch_one(&db.pool)
            .await?;
            if matches!(status.as_str(), "delivered" | "partial" | "dead" | "cancelled") {
                break;
            }
        }
        let parent = req(store::get_delivery(&db.pool, parent_id).await?, "parent missing")?;
        let kids: Vec<(String, String, Option<String>, i32, i32)> = sqlx::query_as(
            "SELECT delivery_id::text, status, last_error, success_count, failed_count \
             FROM delivery.connector_deliveries WHERE payload->>'snapshot_parent'=$1 \
             ORDER BY created_at, delivery_id",
        )
        .bind(parent_id.to_string())
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            parent.status, "partial",
            "parent must reflect child removal failure, last_error={:?}, kids={kids:?}, payload={}",
            parent.last_error, parent.payload
        );
        assert_eq!(parent.success_count, 3);
        assert_eq!(parent.failed_count, 1);
        assert!(parent.delivered_at.is_some());
        let requests = server.requests();
        let add_req = requests
            .iter()
            .find(|r| r.method == "POST" && r.target.contains("/aud_snap/users"))
            .ok_or("snapshot add request missing")?;
        let left_hash = format!("{:x}", Sha256::digest(b"left@example.com"));
        assert!(!add_req.body.contains(&left_hash), "left member must not be added");
        assert!(
            requests
                .iter()
                .any(|r| r.method == "DELETE" && r.target.contains("/aud_snap/users") && r.body.contains(&left_hash)),
            "local-history removal must be sent"
        );
        assert!(
            !requests
                .iter()
                .any(|r| r.method == "POST" && r.target.contains("/customaudiences")),
            "existing target must not auto-create a new audience"
        );
        let flow_fresh = req(store::get_flow(&db.pool, flow.flow_id).await?, "flow missing")?;
        assert!(flow_fresh.last_success_at.is_some(), "successful partial parent records last success");
        assert_eq!(flow_fresh.last_success_status.as_deref(), Some("partial"));
        // Snapshot parents at every stage (queued/never-expanded, failed/dead,
        // and the partial parent above) stay in history but never enter
        // provider-batch KPI counts.
        for (key, status, error) in [
            ("snap-parent-queued", "pending", None),
            ("snap-parent-dead", "dead", Some("replace_sync_unsupported")),
        ] {
            sqlx::query(
                "INSERT INTO delivery.connector_deliveries \
                 (flow_id, kind, op, dedupe_key, payload, status, item_count, last_error) \
                 VALUES ($1, 'audience_snapshot', 'add', $2, '{\"trigger\":\"manual_sync_now\"}'::jsonb, $3, 0, $4)",
            )
            .bind(flow.flow_id)
            .bind(key)
            .bind(status)
            .bind(error)
            .execute(&db.pool)
            .await?;
        }
        let stats = store::delivery_stats(&db.pool).await?;
        assert_eq!(
            stats.failed_24h, 1,
            "parent aggregate must not be double-counted as a provider batch failure"
        );
        assert_eq!(
            stats.needs_action, 1,
            "only the dead child counts as a provider batch needing action"
        );
        assert_eq!(
            stats.delivered_24h, 2,
            "history + add child are provider batches; parent aggregate is excluded"
        );
        assert_eq!(
            stats.queued, 0,
            "queued never-expanded snapshot parents must not count as provider batches"
        );
        let history_rows = store::list_deliveries(
            &db.pool,
            &DeliveryFilter {
                flow_id: Some(flow.flow_id),
                limit: 50,
                ..Default::default()
            },
        )
        .await?;
        let parent_rows = history_rows
            .iter()
            .filter(|d| d.kind == "audience_snapshot")
            .count();
        assert_eq!(parent_rows, 3, "snapshot parents remain visible in run history");

        // Empty ready segment: explicit cancelled terminal state, no provider call.
        let empty_seg = make_segment(&db.pool, "Seg snapshot empty").await?;
        let empty_flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = req(store::get_connection(&db.pool, flow.connection_id).await?, "conn missing")?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Empty snapshot aud",
                "audience_sync",
                Some(empty_seg),
                json!({"audience_id": "aud_empty", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };
        let before = server.requests().len();
        let empty_parent = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: empty_flow.flow_id,
                        kind: "audience_snapshot".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "snap-parent-empty".to_string(),
                        payload: json!({"trigger": "manual_sync_now"}),
                        max_attempts: None,
                        due_at: None,
                        item_count: 0,
                    },
                )
                .await?,
                "empty parent not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, empty_flow.flow_id).await?;
        let ep = req(store::get_delivery(&db.pool, empty_parent).await?, "empty parent missing")?;
        assert_eq!(ep.status, "cancelled");
        assert_eq!(ep.last_error.as_deref(), Some("snapshot_empty"));
        assert_eq!(server.requests().len(), before, "empty snapshot must not call provider");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn worker_google_ads_consent_and_remove_target_preflight() -> TestResult {
    let _test_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|_r: &RecordedRequest| (200, vec![], "{}".to_string()));
        let server = MockServer::start(handler)?;
        let prev = std::env::var("OPENENGAGE_GOOGLE_ADS_BASE_URL").ok();
        std::env::set_var("OPENENGAGE_GOOGLE_ADS_BASE_URL", &server.base_url);

        let seg = make_segment(&db.pool, "Seg google").await?;
        make_membership(&db.pool, seg, "usr_g").await?;
        make_profile(&db.pool, "usr_g", json!({"email": "google@example.com"})).await?;
        let flow = {
            let mut tx = db.pool.begin().await?;
            let conn_rec = make_connection_google(
                &mut tx,
                &cfg,
                "Google consent",
                "google_tok_abc",
                json!({"customer_id": "123"}),
            )
            .await?;
            let f = make_flow(
                &mut tx,
                conn_rec.connection_id,
                "Google aud",
                "audience_sync",
                Some(seg),
                json!({"customer_id": "123", "identifier_priority": ["email"]}),
            )
            .await?;
            let f = test_and_activate(&mut tx, &f, &conn_rec).await?;
            tx.commit().await?;
            f
        };
        let add_id = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "add".to_string(),
                        subject_id: None,
                        dedupe_key: "google-no-consent".to_string(),
                        payload: json!({"user_ids": ["usr_g"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "google add not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let add = req(
            store::get_delivery(&db.pool, add_id).await?,
            "google add missing",
        )?;
        assert_eq!(add.status, "dead");
        assert_eq!(
            add.last_error.as_deref(),
            Some("google_ads_consent_not_granted")
        );
        assert_eq!(
            server.requests().len(),
            0,
            "consent-blocked add must not call provider"
        );

        // Removal with no existing target is dead action required, never creates a list.
        let remove_id = {
            let mut tx = db.pool.begin().await?;
            let id = req(
                store::insert_delivery_and_job(
                    &mut tx,
                    &NewDelivery {
                        flow_id: flow.flow_id,
                        kind: "audience_batch".to_string(),
                        op: "remove".to_string(),
                        subject_id: None,
                        dedupe_key: "google-remove-no-target".to_string(),
                        payload: json!({"user_ids": ["usr_g"]}),
                        max_attempts: Some(1),
                        due_at: None,
                        item_count: 1,
                    },
                )
                .await?,
                "google remove not inserted",
            )?;
            tx.commit().await?;
            id
        };
        tick_until_settled(&db.pool, &cfg, flow.flow_id).await?;
        let rem = req(
            store::get_delivery(&db.pool, remove_id).await?,
            "google remove missing",
        )?;
        assert_eq!(rem.status, "dead");
        assert_eq!(rem.last_error.as_deref(), Some("target_audience_missing"));
        assert_eq!(
            server.requests().len(),
            0,
            "remove without target must not create list"
        );
        match prev {
            Some(v) => std::env::set_var("OPENENGAGE_GOOGLE_ADS_BASE_URL", v),
            None => std::env::remove_var("OPENENGAGE_GOOGLE_ADS_BASE_URL"),
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

async fn make_connection_google(
    conn: &mut sqlx::PgConnection,
    cfg: &Config,
    name: &str,
    token: &str,
    public_config: Value,
) -> BResult<ConnectionRecord> {
    let plaintext = json!({"access_token": token, "developer_token": "dev_tok"}).to_string();
    let (ct, nonce) = req(
        encrypt_secret(&cfg.master_key, &plaintext),
        "encrypt_secret failed",
    )?;
    let rec = store::insert_connection(
        conn,
        &NewConnection {
            provider: "google_ads".to_string(),
            name: name.to_string(),
            auth_type: "token".to_string(),
            credentials_ciphertext: ct,
            credentials_nonce: nonce,
            public_config,
            created_by: None,
            initial_status: None,
        },
    )
    .await?;
    Ok(rec)
}

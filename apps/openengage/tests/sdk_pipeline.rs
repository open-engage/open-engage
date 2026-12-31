//! V01 — SDK → PostgreSQL pipeline verification (baseline + opt-in live).
//!
//! Real `openengage` binary + fresh ephemeral PostgreSQL (TestDb), no
//! mocked ingestion. The baseline envelopes replicate the genuine web SDK
//! wire shape (`sdks/web-js/src/index.js`: identify/track field sets,
//! `context.library`, `anon_…` anonymous id, caller-supplied
//! messageId/timestamp); the opt-in ignored tests run the actual SDK under
//! Node (capture smoke and live HTTP against this server + DB).
//!
//! Baseline scenario (see bench/sdk-pipeline/manifest.json for the reference):
//! anonymous `checkout_started` + identify + 2 accepted `order_completed` +
//! 1 strict-schema reject, then an external-ID consent grant/revoke with a
//! fake-provider marketing send gate, then a lost-response batch of 2 orders
//! replayed with identical IDs (duplicates, no second effect), then a
//! no-header v1 batch (1 replay + 1 new order). Reconciliation keys on fixed
//! message IDs, never on server-generated ids.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "sdk_pipeline/reconcile.rs"]
mod reconcile;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use open_engage_engine::accounts;
use open_engage_engine::delivery::{
    AdapterError, ChannelAdapter, OutboundMessage, SendOutcome, tick_with_adapters,
};
use open_engage_testkit::TestDb;
use reconcile::{Expectation, ManifestEntry, Observed};
use serde_json::{Value, json};
use tokio::process::Command;
use uuid::Uuid;

type TestResult<T = ()> = anyhow::Result<T>;

// Fixed manifest identities (fresh disposable DB per run).
const ID_IDENTIFY: &str = "019b0000-0000-7000-8000-000000000001";
const ID_ORDER_1: &str = "019b0000-0000-7000-8000-000000000002";
const ID_ORDER_2: &str = "019b0000-0000-7000-8000-000000000003";
const ID_REJECT: &str = "019b0000-0000-7000-8000-000000000004";
const ID_ORDER_3: &str = "019b0000-0000-7000-8000-000000000005";
const ID_ORDER_4: &str = "019b0000-0000-7000-8000-000000000006";
const ID_ORDER_5: &str = "019b0000-0000-7000-8000-000000000007";
const ID_ANON_TRACK: &str = "019b0000-0000-7000-8000-000000000008";
const ALL_IDS: [&str; 8] = [
    ID_IDENTIFY,
    ID_ORDER_1,
    ID_ORDER_2,
    ID_REJECT,
    ID_ORDER_3,
    ID_ORDER_4,
    ID_ORDER_5,
    ID_ANON_TRACK,
];

// Fixed identities for the real-Web-SDK live HTTP scenario (fresh DB).
const LIVE_ANON_TRACK: &str = "019b0000-0000-7000-8000-000000000011";
const LIVE_IDENTIFY: &str = "019b0000-0000-7000-8000-000000000012";
const LIVE_CHECKOUT: &str = "019b0000-0000-7000-8000-000000000013";
const LIVE_ORDER: &str = "019b0000-0000-7000-8000-000000000014";
const LIVE_IDS: [&str; 4] = [LIVE_ANON_TRACK, LIVE_IDENTIFY, LIVE_CHECKOUT, LIVE_ORDER];
const EXT_USER: &str = "buyer_v01_001";
const ANON_ID: &str = "anon_0123456789abcdef0123456789abcdef";

const MAX_HTTP_MS: u128 = 10_000;
const MAX_TOTAL_MS: u128 = 120_000;

fn order_props(order_id: &str, total: i64) -> Value {
    json!({"order_id": order_id, "total": total, "currency": "USD"})
}

fn fmt_ts(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Deterministic timestamps: fixed offsets from the run base (seconds),
/// inside the server retention window and never in the future.
fn manifest(base: DateTime<Utc>) -> Vec<ManifestEntry> {
    let at = |offset_secs: i64| fmt_ts(base + chrono::Duration::seconds(offset_secs));
    vec![
        ManifestEntry {
            message_id: ID_IDENTIFY,
            expectation: Expectation::AcceptedIdentify,
            properties: None,
            occurred_at: None,
        },
        ManifestEntry {
            message_id: ID_ORDER_1,
            expectation: Expectation::AcceptedOrder,
            properties: Some(order_props("ord_v01_001", 4999)),
            occurred_at: Some(at(-45)),
        },
        ManifestEntry {
            message_id: ID_ORDER_2,
            expectation: Expectation::AcceptedOrder,
            properties: Some(order_props("ord_v01_002", 1299)),
            occurred_at: Some(at(-35)),
        },
        ManifestEntry {
            message_id: ID_REJECT,
            expectation: Expectation::Rejected,
            properties: None,
            occurred_at: None,
        },
        ManifestEntry {
            message_id: ID_ORDER_3,
            expectation: Expectation::AcceptedOrder,
            properties: Some(order_props("ord_v01_003", 2500)),
            occurred_at: Some(at(-25)),
        },
        ManifestEntry {
            message_id: ID_ORDER_4,
            expectation: Expectation::AcceptedOrder,
            properties: Some(order_props("ord_v01_004", 750)),
            occurred_at: Some(at(-15)),
        },
        ManifestEntry {
            message_id: ID_ORDER_5,
            expectation: Expectation::AcceptedOrder,
            properties: Some(order_props("ord_v01_005", 9900)),
            occurred_at: Some(at(-5)),
        },
        ManifestEntry {
            message_id: ID_ANON_TRACK,
            expectation: Expectation::AcceptedCheckout,
            properties: Some(json!({"step": "cart"})),
            occurred_at: Some(at(-55)),
        },
    ]
}

// --- web-SDK-shaped envelopes (sdks/web-js _baseEnvelope/track/identify) ---

fn web_context() -> Value {
    json!({"library": {"name": "openengage-web-js", "version": "0.1.0"}})
}

/// Web SDK track before identify: no userId, only the persisted anonymousId.
fn web_track_anon(message_id: &str, timestamp: &str, properties: Value) -> Value {
    json!({
        "type": "track",
        "messageId": message_id,
        "timestamp": timestamp,
        "context": web_context(),
        "anonymousId": ANON_ID,
        "event": "checkout_started",
        "properties": properties,
    })
}

fn web_identify(timestamp: &str) -> Value {
    json!({
        "type": "identify",
        "messageId": ID_IDENTIFY,
        "timestamp": timestamp,
        "context": web_context(),
        "userId": EXT_USER,
        "anonymousId": ANON_ID,
        "traits": {"plan": "pro"},
    })
}

fn web_track_order(message_id: &str, timestamp: &str, properties: Value) -> Value {
    json!({
        "type": "track",
        "messageId": message_id,
        "timestamp": timestamp,
        "context": web_context(),
        "userId": EXT_USER,
        "anonymousId": ANON_ID,
        "event": "order_completed",
        "properties": properties,
    })
}

fn entry<'a>(manifest: &'a [ManifestEntry], id: &str) -> &'a ManifestEntry {
    manifest
        .iter()
        .find(|e| e.message_id == id)
        .expect("manifest entry")
}

// --- real-binary harness (mirrors audience_http.rs) ---

fn command(db: &TestDb, origin: &str) -> Command {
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

async fn wait_ready(client: &reqwest::Client, origin: &str) -> TestResult {
    for _ in 0..75 {
        if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
            && r.status() == 200
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(anyhow::anyhow!("server did not become ready"))
}

struct PhaseMetric {
    name: &'static str,
    ms: u128,
    bytes: usize,
}

async fn post_batch(
    client: &reqwest::Client,
    origin: &str,
    write_key: &str,
    envelopes: &[Value],
    negotiate_v2: bool,
) -> TestResult<(reqwest::StatusCode, Value, PhaseMetric)> {
    let body = json!({"batch": envelopes});
    let bytes = serde_json::to_vec(&body)?.len();
    let mut req = client
        .post(format!("{origin}/v1/batch"))
        .bearer_auth(write_key)
        .json(&body);
    if negotiate_v2 {
        req = req.header("X-OpenEngage-Receipt-Version", "2");
    }
    let started = Instant::now();
    let resp = req.send().await.context("batch request failed")?;
    let status = resp.status();
    let value: Value = resp.json().await.context("batch response not JSON")?;
    Ok((
        status,
        value,
        PhaseMetric {
            name: if negotiate_v2 { "batch_v2" } else { "batch_v1" },
            ms: started.elapsed().as_millis(),
            bytes,
        },
    ))
}

fn assert_v1_counts(
    body: &Value,
    received: u64,
    accepted: u64,
    dup: u64,
    rejected: u64,
) -> TestResult {
    ensure!(
        body["received"] == received
            && body["accepted"] == accepted
            && body["duplicates"] == dup
            && body["rejected"] == rejected,
        "v1 counts mismatch: {body}"
    );
    Ok(())
}

fn error_at(body: &Value, index: u64) -> Option<(String, String)> {
    body["errors"]
        .as_array()?
        .iter()
        .find(|e| e["index"] == index)
        .map(|e| {
            (
                e["code"].as_str().unwrap_or_default().to_string(),
                e["messageId"].as_str().unwrap_or_default().to_string(),
            )
        })
}

/// True once the shared wire contract carries receipts_v2; negotiated
/// responses must then be v2 (a silent v1 fallback would hide a B01 break).
fn fixture_has_receipts_v2() -> bool {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/contracts/fixtures/wire.json");
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .is_some_and(|doc| doc.get("receipts_v2").is_some())
}

async fn count(pool: &sqlx::PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(pool)
        .await
        .expect("count query")
}

// --- fake provider + fixture delivery seed (delivery engine, no network) ---

const DELIVERY_EMAIL: &str = "buyer_v01_001@example.invalid";

fn delivery_config() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![8; 32],
        pii_hash_key: vec![9; 32],
        kdl_dsn: None,
        export_dir: std::env::temp_dir().to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

struct RecordingEmailAdapter {
    calls: Arc<AtomicUsize>,
    sent: Arc<std::sync::Mutex<Vec<String>>>,
}

impl RecordingEmailAdapter {
    fn new() -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            sent: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

impl ChannelAdapter for RecordingEmailAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut sent) = self.sent.lock() {
            sent.push(msg.to.clone());
        }
        Box::pin(async move {
            Ok(SendOutcome {
                provider_message_id: "pid-v01".to_string(),
                status_code: Some(200),
                headers: BTreeMap::new(),
                body: None,
                truncated: false,
            })
        })
    }
}

struct UnusedSmsAdapter;

impl ChannelAdapter for UnusedSmsAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        Box::pin(async { Err(AdapterError::Config("unused".to_string())) })
    }
}

/// Fixture-only delivery preparation: disable quiet hours and put a synthetic
/// recipient address on the profile (customer-backend data, not ingestion).
async fn prepare_marketing_delivery(pool: &sqlx::PgPool, user_id: &str) -> TestResult {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
         '{\"start\":\"00:00\",\"end\":\"00:00\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE identity.profiles \
         SET attributes = attributes || jsonb_build_object('email', $2::text) \
         WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(DELIVERY_EMAIL)
    .execute(pool)
    .await?;
    Ok(())
}

/// Seed one queued marketing email send through the customer-backend send
/// ledger (fixture only; the delivery engine then runs policy/dispatch).
async fn seed_marketing_send(pool: &sqlx::PgPool, user_id: &str) -> TestResult<(String, Uuid)> {
    let template_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, 'email', 'Hello', 'Body for {{ profile.user_id }}') RETURNING template_id",
    )
    .bind(format!("v01_tpl_{}", Uuid::now_v7()))
    .fetch_one(pool)
    .await?;
    let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
    let job_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, template_id, \
          provider, status, metadata) \
         VALUES ($1, $2, 'email', 'api', $3, $4, 'ses', 'queued', \
         '{\"purpose\":\"marketing\"}'::jsonb)",
    )
    .bind(&message_id)
    .bind(user_id)
    .bind(format!("v01-marketing-{message_id}"))
    .bind(template_id)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO delivery.jobs (job_id, kind, payload, max_attempts, due_at, status) \
         VALUES ($1, 'delivery.send', $2, 3, clock_timestamp(), 'pending')",
    )
    .bind(job_id)
    .bind(json!({"message_id": message_id}))
    .execute(pool)
    .await?;
    Ok((message_id, job_id))
}

async fn assert_send_outcome(
    pool: &sqlx::PgPool,
    message_id: &str,
    job_id: Uuid,
    expected_status: &str,
    expected_reason: Option<&str>,
) -> TestResult {
    let (status, reason): (String, Option<String>) = sqlx::query_as(
        "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
    )
    .bind(message_id)
    .fetch_one(pool)
    .await?;
    ensure!(
        status == expected_status && reason.as_deref() == expected_reason,
        "send ledger {message_id}: status={status} reason={reason:?}, expected {expected_status}/{expected_reason:?}"
    );
    let job_status: String = sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
        .bind(job_id)
        .fetch_one(pool)
        .await?;
    ensure!(
        job_status == "completed",
        "delivery job status {job_status}"
    );
    Ok(())
}

/// Trusted-backend consent bridge + real delivery policy with a fake provider:
/// wrong credentials fail closed, granted consent allows one marketing send,
/// revocation suppresses the next send with no provider call.
async fn consent_and_delivery_gate(
    client: &reqwest::Client,
    origin: &str,
    pool: &sqlx::PgPool,
    profile: &str,
    operator_key: &str,
    writer_key: &str,
    base: DateTime<Utc>,
) -> TestResult<u128> {
    let started = Instant::now();
    let consent_url = format!("{origin}/v1/profiles/by-external-id/{EXT_USER}/consents");
    let consent_body = |status: &str, offset_secs: i64| {
        json!({
            "channel": "email",
            "purpose": "marketing",
            "status": status,
            "source": "api",
            "occurred_at": fmt_ts(base + chrono::Duration::seconds(offset_secs)),
        })
    };

    // Auth boundary: no credential, a client write key (bearer or
    // X-Write-Key) fail closed before any consent write.
    let no_auth = client
        .post(&consent_url)
        .json(&consent_body("granted", -20))
        .send()
        .await?;
    ensure!(
        no_auth.status() == 401,
        "no-auth consent status {}",
        no_auth.status()
    );
    let write_key = client
        .post(&consent_url)
        .bearer_auth(writer_key)
        .json(&consent_body("granted", -20))
        .send()
        .await?;
    ensure!(
        write_key.status() == 403,
        "write key must not record consent, got {}",
        write_key.status()
    );
    let header_key = client
        .post(&consent_url)
        .header("x-write-key", writer_key)
        .json(&consent_body("granted", -20))
        .send()
        .await?;
    ensure!(
        header_key.status() == 401,
        "X-Write-Key is ingest-only, got {}",
        header_key.status()
    );

    let grant = client
        .post(&consent_url)
        .bearer_auth(operator_key)
        .json(&consent_body("granted", -20))
        .send()
        .await?;
    ensure!(
        grant.status() == 201,
        "consent grant status {}",
        grant.status()
    );
    let granted: Value = grant.json().await?;
    ensure!(
        granted["user_id"] == profile
            && granted["external_user_id"] == EXT_USER
            && granted["status"] == "granted",
        "consent grant response mismatch: {granted}"
    );

    // Marketing send gate with a fake provider: granted consent allows the
    // send; after revocation the same send is suppressed with no adapter call.
    prepare_marketing_delivery(pool, profile).await?;
    let adapter = RecordingEmailAdapter::new();
    let sms = UnusedSmsAdapter;
    let cfg = delivery_config();

    let (granted_msg, granted_job) = seed_marketing_send(pool, profile).await?;
    tick_with_adapters(pool, &cfg, &adapter, &sms).await?;
    assert_send_outcome(pool, &granted_msg, granted_job, "accepted", None).await?;
    ensure!(
        adapter.calls() == 1 && adapter.sent() == vec![DELIVERY_EMAIL.to_string()],
        "granted marketing send did not reach provider: calls={} sent={:?}",
        adapter.calls(),
        adapter.sent()
    );

    let revoke = client
        .post(&consent_url)
        .bearer_auth(operator_key)
        .json(&consent_body("revoked", -5))
        .send()
        .await?;
    ensure!(
        revoke.status() == 201,
        "consent revoke status {}",
        revoke.status()
    );
    let revoked: Value = revoke.json().await?;
    ensure!(
        revoked["status"] == "revoked" && revoked["user_id"] == profile,
        "consent revoke response mismatch: {revoked}"
    );

    let (revoked_msg, revoked_job) = seed_marketing_send(pool, profile).await?;
    tick_with_adapters(pool, &cfg, &adapter, &sms).await?;
    assert_send_outcome(
        pool,
        &revoked_msg,
        revoked_job,
        "suppressed",
        Some("consent_required"),
    )
    .await?;
    ensure!(
        adapter.calls() == 1,
        "revoked consent still called provider: calls={}",
        adapter.calls()
    );
    ensure!(
        count(pool, "SELECT count(*) FROM identity.consents").await == 2,
        "expected exactly grant + revoke consent rows"
    );
    Ok(started.elapsed().as_millis())
}

#[tokio::test]
async fn http_pipeline_reconciles_manifest_against_postgres() -> TestResult {
    let total_started = Instant::now();
    let db = TestDb::empty().await?;
    let result: anyhow::Result<()> = async {
        let base = DateTime::from_timestamp(Utc::now().timestamp(), 0)
            .context("base timestamp")?;
        let manifest = manifest(base);
        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let origin = format!("http://127.0.0.1:{port}");
        let status = command(&db, &origin)
            .args(["migrate", "--force"])
            .status()
            .await?;
        ensure!(status.success(), "migration failed");

        // Fixture seeding only (not ingestion): strict order schema + keys.
        sqlx::query(
            "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('order_completed', 1, $1, 'strict', 'active')",
        )
        .bind(json!({
            "type": "object",
            "required": ["order_id", "total", "currency"],
            "properties": {
                "order_id": {"type": "string"},
                "total": {"type": "integer"},
                "currency": {"type": "string"}
            }
        }))
        .execute(&db.pool)
        .await?;
        let owner = accounts::create_user(
            &db.pool,
            "owner@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let writer = accounts::create_api_key(
            &db.pool,
            "v01-writer",
            &["ingest:write".into()],
            owner,
            None,
        )
        .await?;
        let operator = accounts::create_api_key(
            &db.pool,
            "v01-operator",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;

        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        wait_ready(&client, &origin).await?;
        let mut metrics: Vec<PhaseMetric> = Vec::new();

        // Phase A: anonymous checkout track, then identify + 2 orders + 1
        // schema reject (negotiated v2). Timestamps match manifest offsets
        // (-55/-50/-45/-35/-40s).
        let ts_of = |offset_secs: i64| fmt_ts(base + chrono::Duration::seconds(offset_secs));
        let phase_a = vec![
            web_track_anon(
                ID_ANON_TRACK,
                entry(&manifest, ID_ANON_TRACK).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ANON_TRACK).properties.clone().unwrap(),
            ),
            web_identify(&ts_of(-50)),
            web_track_order(
                ID_ORDER_1,
                entry(&manifest, ID_ORDER_1).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ORDER_1).properties.clone().unwrap(),
            ),
            web_track_order(
                ID_ORDER_2,
                entry(&manifest, ID_ORDER_2).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ORDER_2).properties.clone().unwrap(),
            ),
            web_track_order(ID_REJECT, &ts_of(-40), json!({"order_id": 42})),
        ];
        let (status, body, metric) =
            post_batch(&client, &origin, &writer.raw_key, &phase_a, true).await?;
        metrics.push(metric);
        ensure!(status == 202, "phase A status {status}: {body}");
        assert_v1_counts(&body, 5, 4, 0, 1)?;
        ensure!(
            error_at(&body, 4) == Some(("schema_violation".into(), ID_REJECT.to_string())),
            "phase A reject error mismatch: {body}"
        );
        // v2 strictly when present; valid v1 fallback allowed pre-B01.
        let sent_a: Vec<Option<&str>> = vec![
            Some(ID_ANON_TRACK),
            Some(ID_IDENTIFY),
            Some(ID_ORDER_1),
            Some(ID_ORDER_2),
            Some(ID_REJECT),
        ];
        let negotiated_v2 = reconcile::validate_batch_receipt(&sent_a, &body, true, false)
            .map_err(|e| anyhow::anyhow!("phase A receipt invalid (rows must not be dropped): {e}"))?;
        ensure!(
            negotiated_v2 || !fixture_has_receipts_v2(),
            "negotiated phase A must return receipt v2 once the fixture contract exists: {body}"
        );

        // Canonical profile from identify; consent is recorded by the
        // trusted customer backend via the external-ID route (admin bearer),
        // never by a browser write key.
        let profile: String = sqlx::query_scalar(
            "SELECT user_id FROM identity.identifiers \
             WHERE identifier_type = 'external_id' AND value = $1",
        )
        .bind(EXT_USER)
        .fetch_one(&db.pool)
        .await
        .context("profile not created by identify")?;

        let consent_ms = consent_and_delivery_gate(
            &client,
            &origin,
            &db.pool,
            &profile,
            &operator.raw_key,
            &writer.raw_key,
            base,
        )
        .await?;
        metrics.push(PhaseMetric {
            name: "consent_delivery",
            ms: consent_ms,
            bytes: 0,
        });

        // Phase B: lost response — send 2 orders, discard the ACK body as an
        // ambiguous outcome, then replay byte-identical envelopes.
        let phase_b = vec![
            web_track_order(
                ID_ORDER_3,
                entry(&manifest, ID_ORDER_3).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ORDER_3).properties.clone().unwrap(),
            ),
            web_track_order(
                ID_ORDER_4,
                entry(&manifest, ID_ORDER_4).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ORDER_4).properties.clone().unwrap(),
            ),
        ];
        let (status, _discarded_body, metric) =
            post_batch(&client, &origin, &writer.raw_key, &phase_b, true).await?;
        metrics.push(metric);
        ensure!(status == 202, "phase B (lost response) status {status}");
        // _discarded_body intentionally unused: client saw an ambiguous outcome.

        let (status, body, metric) =
            post_batch(&client, &origin, &writer.raw_key, &phase_b, true).await?;
        metrics.push(metric);
        ensure!(status == 202, "phase B replay status {status}: {body}");
        assert_v1_counts(&body, 2, 0, 2, 0)?;
        ensure!(
            error_at(&body, 0).map(|(c, _)| c) == Some("duplicate_event".into())
                && error_at(&body, 1).map(|(c, _)| c) == Some("duplicate_event".into()),
            "replay must report both duplicates: {body}"
        );
        let negotiated_v2 = reconcile::validate_batch_receipt(
            &[Some(ID_ORDER_3), Some(ID_ORDER_4)],
            &body,
            true,
            false,
        )
        .map_err(|e| anyhow::anyhow!("replay receipt invalid: {e}"))?;
        ensure!(
            negotiated_v2 || !fixture_has_receipts_v2(),
            "negotiated replay must return receipt v2 once the fixture contract exists: {body}"
        );

        // Phase C: no negotiation header -> unchanged v1 shape only.
        let phase_c = vec![
            web_track_order(
                ID_ORDER_1,
                entry(&manifest, ID_ORDER_1).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ORDER_1).properties.clone().unwrap(),
            ),
            web_track_order(
                ID_ORDER_5,
                entry(&manifest, ID_ORDER_5).occurred_at.as_deref().unwrap(),
                entry(&manifest, ID_ORDER_5).properties.clone().unwrap(),
            ),
        ];
        let (status, body, metric) =
            post_batch(&client, &origin, &writer.raw_key, &phase_c, false).await?;
        metrics.push(metric);
        ensure!(status == 202, "phase C status {status}: {body}");
        assert_v1_counts(&body, 2, 1, 1, 0)?;
        reconcile::validate_batch_receipt(
            &[Some(ID_ORDER_1), Some(ID_ORDER_5)],
            &body,
            false,
            true,
        )
        .map_err(|e| anyhow::anyhow!("v1 fallback receipt invalid: {e}"))?;

        // ---- PostgreSQL reconciliation (bidirectional, per-ID) ----
        let mut observed: BTreeMap<String, Observed> = BTreeMap::new();
        let event_rows = sqlx::query(
            "SELECT message_id, user_id, type, properties, anonymous_id, occurred_at \
             FROM events.events WHERE message_id = ANY($1::text[])",
        )
        .bind(ALL_IDS.to_vec())
        .fetch_all(&db.pool)
        .await?;
        let mut present: BTreeMap<String, i64> = BTreeMap::new();
        for row in &event_rows {
            use sqlx::Row;
            let mid: String = row.try_get(0)?;
            *present.entry(mid.clone()).or_default() += 1;
            let obs = observed.entry(mid).or_default();
            obs.event_count += 1;
            if obs.event_count == 1 {
                obs.user_id = Some(row.try_get(1)?);
                obs.event_type = Some(row.try_get(2)?);
                obs.properties = Some(row.try_get(3)?);
                obs.anonymous_id = row.try_get(4)?;
                let occurred: DateTime<Utc> = row.try_get(5)?;
                obs.occurred_at = Some(fmt_ts(occurred));
            }
        }
        // Bidirectional: any event row outside the manifest scope fails.
        let stray: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE message_id IS NULL OR NOT (message_id = ANY($1::text[]))",
        )
        .bind(ALL_IDS.to_vec())
        .fetch_one(&db.pool)
        .await?;
        ensure!(stray == 0, "{stray} event rows outside manifest scope");

        for (sql, slot) in [
            (
                "SELECT message_id, count(*) FROM events.ingest_dedupe \
                 WHERE message_id = ANY($1::text[]) GROUP BY message_id",
                0,
            ),
            (
                "SELECT e.message_id, count(*) FROM journeys.journey_signals s \
                 JOIN events.events e ON e.event_id = s.event_id \
                 WHERE e.message_id = ANY($1::text[]) GROUP BY e.message_id",
                1,
            ),
            (
                "SELECT message_id, count(*) FROM events.event_quarantine \
                 WHERE message_id = ANY($1::text[]) GROUP BY message_id",
                2,
            ),
        ] {
            let rows = sqlx::query(sql).bind(ALL_IDS.to_vec()).fetch_all(&db.pool).await?;
            for row in &rows {
                use sqlx::Row;
                let mid: String = row.try_get(0)?;
                let n: i64 = row.try_get(1)?;
                let obs = observed.entry(mid).or_default();
                match slot {
                    0 => obs.dedupe_count = n,
                    1 => obs.signal_count = n,
                    _ => obs.quarantine_count = n,
                }
            }
        }

        let errors = reconcile::reconcile(&manifest, &observed, &present, &profile, Some(ANON_ID));
        ensure!(errors.is_empty(), "reconciliation mismatches:\n{}", errors.join("\n"));

        // Global effect bounds in this fresh DB (no duplicate effect at all).
        ensure!(count(&db.pool, "SELECT count(*) FROM events.events").await == 6);
        ensure!(count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await == 7);
        ensure!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await == 6
        );
        ensure!(count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await == 1);
        ensure!(count(&db.pool, "SELECT count(*) FROM identity.profiles").await == 1);
        // Journey dedupe keys are stable: event:<messageId-as-UUID>.
        let signal_keys: Vec<String> = sqlx::query_scalar(
            "SELECT dedupe_key FROM journeys.journey_signals ORDER BY signal_id",
        )
        .fetch_all(&db.pool)
        .await?;
        for key in &signal_keys {
            ensure!(key.starts_with("event:019b0000-"), "unstable signal key {key}");
        }
        // Profile content + consent state.
        let plan: String = sqlx::query_scalar(
            "SELECT attributes->>'plan' FROM identity.profiles WHERE user_id = $1",
        )
        .bind(&profile)
        .fetch_one(&db.pool)
        .await?;
        ensure!(plan == "pro", "identify traits not on profile: plan={plan}");
        let consent_status: String = sqlx::query_scalar(
            "SELECT status FROM identity.consents WHERE user_id = $1 \
             ORDER BY occurred_at DESC, recorded_at DESC LIMIT 1",
        )
        .bind(&profile)
        .fetch_one(&db.pool)
        .await?;
        ensure!(consent_status == "revoked", "consent not revoked: {consent_status}");

        for m in &metrics {
            ensure!(m.ms <= MAX_HTTP_MS, "phase {} took {}ms > bound", m.name, m.ms);
            eprintln!("v01 metric phase={} ms={} request_bytes={}", m.name, m.ms, m.bytes);
        }
        server.kill().await?;
        Ok(())
    }
    .await;
    db.teardown().await?;
    result?;
    let total_ms = total_started.elapsed().as_millis();
    ensure!(total_ms <= MAX_TOTAL_MS, "total {total_ms}ms > bound");
    eprintln!("v01 metric phase=total_ms={total_ms}");
    Ok(())
}

/// Opt-in live scenario: production web SDK under Node against the real app
/// binary + fresh PostgreSQL, then trusted-backend order, consent revocation
/// and fake-provider delivery block, reconciled in PostgreSQL.
#[tokio::test]
#[ignore = "opt-in live: requires Node; run with --ignored web_sdk_live"]
async fn web_sdk_live_http_pipeline_reconciles_against_postgres() -> TestResult {
    let db = TestDb::empty().await?;
    let result: anyhow::Result<()> = async {
        let base = DateTime::from_timestamp(Utc::now().timestamp(), 0)
            .context("base timestamp")?;
        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let origin = format!("http://127.0.0.1:{port}");
        let status = command(&db, &origin)
            .args(["migrate", "--force"])
            .status()
            .await?;
        ensure!(status.success(), "migration failed");

        sqlx::query(
            "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('order_completed', 1, $1, 'strict', 'active')",
        )
        .bind(json!({
            "type": "object",
            "required": ["order_id", "total", "currency"],
            "properties": {
                "order_id": {"type": "string"},
                "total": {"type": "integer"},
                "currency": {"type": "string"}
            }
        }))
        .execute(&db.pool)
        .await?;
        let owner = accounts::create_user(
            &db.pool,
            "owner-live@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let writer = accounts::create_api_key(
            &db.pool,
            "live-writer",
            &["ingest:write".into()],
            owner,
            None,
        )
        .await?;
        let backend = accounts::create_api_key(
            &db.pool,
            "live-backend",
            &["ingest:write".into()],
            owner,
            None,
        )
        .await?;
        let operator = accounts::create_api_key(
            &db.pool,
            "live-operator",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;

        // Financial allowlist: only the trusted backend key may write
        // order_completed; the browser writer key must be refused whole-batch.
        let mut server_cmd = command(&db, &origin);
        server_cmd.env(
            "OPENENGAGE_FINANCIAL_EVENT_KEY_IDS",
            backend.api_key_id.to_string(),
        );
        let mut server = server_cmd
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        wait_ready(&client, &origin).await?;

        // Real Web SDK live flow (Node). Only the disposable ingest write key
        // is handed to the browser SDK; no admin/backend credentials.
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/sdk_pipeline/web_sdk_smoke.mjs");
        let out = tokio::process::Command::new("node")
            .arg(&script)
            .env("OE_SDK_SMOKE_LIVE", "1")
            .env("OE_SMOKE_BASE_URL", &origin)
            .env("OE_SMOKE_WRITE_KEY", &writer.raw_key)
            .output()
            .await
            .context("spawn node live smoke")?;
        let node_stdout = String::from_utf8_lossy(&out.stdout);
        let node_stderr = String::from_utf8_lossy(&out.stderr);
        ensure!(
            out.status.success(),
            "live web SDK smoke failed:\nstdout: {node_stdout}\nstderr: {node_stderr}"
        );
        ensure!(
            node_stdout.contains("web_sdk_smoke: ok mode=live")
                && node_stdout.contains("anon_first=true")
                && node_stdout.contains("replayed_duplicates=1"),
            "unexpected live smoke output: {node_stdout}\n{node_stderr}"
        );

        // PostgreSQL reconciliation of the SDK-produced rows.
        let profile: String = sqlx::query_scalar(
            "SELECT user_id FROM identity.identifiers \
             WHERE identifier_type = 'external_id' AND value = $1",
        )
        .bind(EXT_USER)
        .fetch_one(&db.pool)
        .await
        .context("profile not created by live identify")?;
        let (anon_owner, anon_id): (String, Option<String>) = sqlx::query_as(
            "SELECT user_id, anonymous_id FROM events.events WHERE message_id = $1",
        )
        .bind(LIVE_ANON_TRACK)
        .fetch_one(&db.pool)
        .await
        .context("anonymous checkout track missing")?;
        ensure!(
            anon_owner == profile && anon_id.is_some(),
            "anonymous track attribution mismatch: owner={anon_owner} anon={anon_id:?}"
        );
        let (checkout_owner, checkout_anon, checkout_type, checkout_props): (
            String,
            Option<String>,
            String,
            Value,
        ) = sqlx::query_as(
            "SELECT user_id, anonymous_id, type, properties FROM events.events \
             WHERE message_id = $1",
        )
        .bind(LIVE_CHECKOUT)
        .fetch_one(&db.pool)
        .await
        .context("live checkout event missing after dropped-ACK replay")?;
        ensure!(
            checkout_owner == profile
                && checkout_anon == anon_id
                && checkout_type == "checkout_started"
                && checkout_props == json!({"step": "payment"}),
            "checkout row mismatch: owner={checkout_owner} anon={checkout_anon:?} type={checkout_type} props={checkout_props}"
        );
        ensure!(
            count(&db.pool, "SELECT count(*) FROM events.events").await == 2
                && count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await == 3
                && count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await == 2
                && count(&db.pool, "SELECT count(*) FROM events.event_quarantine").await == 0
                && count(&db.pool, "SELECT count(*) FROM identity.profiles").await == 1,
            "live SDK flow effect counts mismatch"
        );
        let identify_events = count(
            &db.pool,
            &format!(
                "SELECT count(*) FROM events.events WHERE message_id = '{LIVE_IDENTIFY}'"
            ),
        )
        .await;
        ensure!(identify_events == 0, "identify must not create an event row");
        let checkout_rows = count(
            &db.pool,
            &format!(
                "SELECT count(*) FROM events.events WHERE message_id = '{LIVE_CHECKOUT}'"
            ),
        )
        .await;
        ensure!(checkout_rows == 1, "dropped-ACK replay duplicated checkout rows");

        // Backend order: browser writer key is refused whole-batch (financial
        // allowlist), with no partial write; trusted backend key succeeds with
        // a negotiated v2 receipt.
        let order_properties = order_props("ord_v01_live", 4999);
        let order_env = web_track_order(LIVE_ORDER, &fmt_ts(base), order_properties.clone());
        let (status, body, _) = post_batch(
            &client,
            &origin,
            &writer.raw_key,
            std::slice::from_ref(&order_env),
            true,
        )
        .await?;
        ensure!(
            status == 403
                && body["status"] == 403
                && body["code"] == "financial_source_untrusted",
            "browser writer financial order must fail closed: {status} {body}"
        );
        ensure!(
            count(
                &db.pool,
                &format!(
                    "SELECT count(*) FROM events.events WHERE message_id = '{LIVE_ORDER}'"
                )
            )
            .await == 0,
            "denied financial order must not write an event"
        );

        let (status, body, _) = post_batch(
            &client,
            &origin,
            &backend.raw_key,
            std::slice::from_ref(&order_env),
            true,
        )
        .await?;
        ensure!(status == 202, "backend order status {status}: {body}");
        assert_v1_counts(&body, 1, 1, 0, 0)?;
        let order_v2 = reconcile::validate_batch_receipt(&[Some(LIVE_ORDER)], &body, true, false)
            .map_err(|e| anyhow::anyhow!("backend order receipt invalid: {e}"))?;
        ensure!(
            order_v2 || !fixture_has_receipts_v2(),
            "negotiated backend order must return receipt v2 once fixture carries receipts_v2: {body}"
        );

        let (order_owner, order_type, order_props_stored): (String, String, Value) =
            sqlx::query_as(
                "SELECT user_id, type, properties FROM events.events \
                 WHERE message_id = $1",
            )
            .bind(LIVE_ORDER)
            .fetch_one(&db.pool)
            .await
            .context("backend order event missing")?;
        ensure!(
            order_owner == profile
                && order_type == "order_completed"
                && order_props_stored == order_properties,
            "backend order row mismatch: owner={order_owner} type={order_type} props={order_props_stored}"
        );
        ensure!(
            count(&db.pool, "SELECT count(*) FROM events.events").await == 3
                && count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await == 4
                && count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await == 3
                && count(&db.pool, "SELECT count(*) FROM identity.profiles").await == 1,
            "live backend order effect counts mismatch"
        );
        let missing: Vec<&str> = {
            let mut missing = Vec::new();
            for id in LIVE_IDS {
                if count(
                    &db.pool,
                    &format!("SELECT count(*) FROM events.ingest_dedupe WHERE message_id = '{id}'"),
                )
                .await
                    != 1
                {
                    missing.push(id);
                }
            }
            missing
        };
        ensure!(missing.is_empty(), "missing dedupe rows for live IDs: {missing:?}");

        // Consent grant/revoke via trusted backend route + real delivery
        // policy with fake provider.
        consent_and_delivery_gate(
            &client,
            &origin,
            &db.pool,
            &profile,
            &operator.raw_key,
            &writer.raw_key,
            base,
        )
        .await?;
        let consent_status: String = sqlx::query_scalar(
            "SELECT status FROM identity.consents WHERE user_id = $1 \
             ORDER BY occurred_at DESC, recorded_at DESC LIMIT 1",
        )
        .bind(&profile)
        .fetch_one(&db.pool)
        .await?;
        ensure!(consent_status == "revoked", "live consent not revoked: {consent_status}");

        server.kill().await?;
        eprintln!(
            "v01 live metric events=3 dedupe=4 signals=3 profiles=1 consent=revoked delivery_blocked=true"
        );
        Ok(())
    }
    .await;
    db.teardown().await?;
    result?;
    Ok(())
}

// ---------------- pure checker / receipt / fixture tests (no DB, no Node) ----------------

fn perfect_observed(manifest: &[ManifestEntry], profile: &str) -> BTreeMap<String, Observed> {
    let mut map = BTreeMap::new();
    for e in manifest {
        let mut obs = Observed::default();
        match e.expectation {
            Expectation::AcceptedOrder | Expectation::AcceptedCheckout => {
                obs.event_count = 1;
                obs.dedupe_count = 1;
                obs.signal_count = 1;
                obs.user_id = Some(profile.to_string());
                obs.event_type = Some(match e.expectation {
                    Expectation::AcceptedOrder => "order_completed".to_string(),
                    _ => "checkout_started".to_string(),
                });
                obs.properties = e.properties.clone();
                obs.anonymous_id = Some(ANON_ID.to_string());
                obs.occurred_at = e.occurred_at.clone();
            }
            Expectation::AcceptedIdentify => obs.dedupe_count = 1,
            Expectation::Rejected => obs.quarantine_count = 1,
        }
        map.insert(e.message_id.to_string(), obs);
    }
    map
}

fn present_counts(observed: &BTreeMap<String, Observed>) -> BTreeMap<String, i64> {
    observed
        .iter()
        .filter(|(_, o)| o.event_count > 0)
        .map(|(id, o)| (id.clone(), o.event_count))
        .collect()
}

#[test]
fn checker_accepts_exact_manifest_match() {
    let base = DateTime::from_timestamp(1_767_225_600, 0).unwrap();
    let m = manifest(base);
    let observed = perfect_observed(&m, "usr_test");
    assert!(
        reconcile::reconcile(
            &m,
            &observed,
            &present_counts(&observed),
            "usr_test",
            Some(ANON_ID)
        )
        .is_empty()
    );
}

#[test]
fn checker_catches_balanced_loss_plus_duplicate() {
    // One accepted ID lost, another duplicated: row totals still balance.
    let base = DateTime::from_timestamp(1_767_225_600, 0).unwrap();
    let m = manifest(base);
    let mut observed = perfect_observed(&m, "usr_test");
    observed.get_mut(ID_ORDER_2).unwrap().event_count = 0;
    observed.get_mut(ID_ORDER_2).unwrap().signal_count = 0;
    if let Some(o) = observed.get_mut(ID_ORDER_1) {
        o.event_count = 2;
        o.signal_count = 2;
    }
    let errors = reconcile::reconcile(
        &m,
        &observed,
        &present_counts(&observed),
        "usr_test",
        Some(ANON_ID),
    );
    assert!(
        errors
            .iter()
            .any(|e| e.contains(ID_ORDER_2) && e.contains("events count 0")),
        "{errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|e| e.contains(ID_ORDER_1) && e.contains("events count 2")),
        "{errors:?}"
    );
}

#[test]
fn checker_catches_rejected_side_effects_and_wrong_profile() {
    let base = DateTime::from_timestamp(1_767_225_600, 0).unwrap();
    let m = manifest(base);
    let mut observed = perfect_observed(&m, "usr_test");
    observed.get_mut(ID_REJECT).unwrap().event_count = 1;
    observed.get_mut(ID_ORDER_1).unwrap().user_id = Some("usr_someone_else".into());
    observed.get_mut(ID_ORDER_1).unwrap().properties = Some(json!({"order_id": "ord_v01_001"}));
    let errors = reconcile::reconcile(
        &m,
        &observed,
        &present_counts(&observed),
        "usr_test",
        Some(ANON_ID),
    );
    assert!(errors.iter().any(|e| e.contains(ID_REJECT)), "{errors:?}");
    assert!(
        errors.iter().any(|e| e.contains("usr_someone_else")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("properties")),
        "{errors:?}"
    );
}

#[test]
fn receipt_validator_enforces_v2_and_rejects_malformed() {
    let sent: Vec<Option<&str>> = vec![Some("a"), Some("b")];
    let v2 = json!({
        "received": 2, "accepted": 1, "duplicates": 0, "rejected": 1,
        "errors": [{"index": 1, "messageId": "b", "code": "schema_violation", "message": "x"}],
        "receipt_version": 2,
        "results": [
            {"index": 0, "messageId": "a", "status": "accepted", "code": "identity_quarantined"},
            {"index": 1, "messageId": "b", "status": "rejected", "code": "schema_violation"}
        ]
    });
    assert_eq!(
        reconcile::validate_batch_receipt(&sent, &v2, true, false),
        Ok(true)
    );

    // Duplicate index: ambiguous ACK must never be treated as delivered.
    let mut bad = v2.clone();
    bad["results"][1]["index"] = json!(0);
    assert!(reconcile::validate_batch_receipt(&sent, &bad, true, false).is_err());

    // Wrong messageId at an index.
    let mut bad = v2.clone();
    bad["results"][0]["messageId"] = json!("zzz");
    assert!(reconcile::validate_batch_receipt(&sent, &bad, true, false).is_err());

    // Invalid totals (fixture invalid_total shape).
    let invalid_total =
        json!({"received": 2, "accepted": 1, "duplicates": 0, "rejected": 0, "errors": []});
    assert!(reconcile::validate_batch_receipt(&sent, &invalid_total, true, false).is_err());

    // Valid v1 fallback shape.
    let v1 = json!({"received": 2, "accepted": 2, "duplicates": 0, "rejected": 0, "errors": []});
    assert_eq!(
        reconcile::validate_batch_receipt(&sent, &v1, true, false),
        Ok(false)
    );
    // v1-only expectation rejects v2 fields.
    assert!(reconcile::validate_batch_receipt(&sent, &v2, false, true).is_err());
}

#[test]
fn bench_manifest_matches_rust_manifest() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../bench/sdk-pipeline/manifest.json");
    let text =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let doc: Value = serde_json::from_str(&text).expect("manifest JSON");
    let ids: Vec<&str> = doc["entries"]
        .as_array()
        .expect("entries array")
        .iter()
        .filter_map(|e| e["message_id"].as_str())
        .collect();
    assert_eq!(ids, ALL_IDS.to_vec());
    assert_eq!(doc["expected_totals"]["events"], 6);
    assert_eq!(doc["expected_totals"]["dedupe"], 7);
    assert_eq!(doc["expected_totals"]["journey_signals"], 6);
    assert_eq!(doc["expected_totals"]["quarantine"], 1);
}

#[test]
fn wire_fixture_receipts_v2_shape_when_present() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/contracts/fixtures/wire.json");
    let text = std::fs::read_to_string(&path).expect("wire fixture");
    let doc: Value = serde_json::from_str(&text).expect("wire fixture JSON");
    assert!(
        doc["receipts"]["partial"].is_object(),
        "v1 fixture must stay"
    );
    if let Some(v2) = doc.get("receipts_v2") {
        let ids = v2["message_ids"]
            .as_array()
            .expect("receipts_v2.message_ids array");
        assert!(ids.iter().all(Value::is_string));
        for key in ["partial", "invalid_index", "invalid_id"] {
            assert!(
                v2[key].is_object(),
                "receipts_v2.{key} must be a response object"
            );
        }
    }
}

#[test]
fn envelope_shape_mirrors_web_sdk() {
    let idf = web_identify("2026-01-01T00:00:00Z");
    assert_eq!(idf["type"], "identify");
    assert_eq!(idf["context"]["library"]["name"], "openengage-web-js");
    assert_eq!(idf["context"]["library"]["version"], "0.1.0");
    assert!(ANON_ID.starts_with("anon_") && ANON_ID.len() == 37);
    let trk = web_track_order(
        ID_ORDER_1,
        "2026-01-01T00:00:00Z",
        order_props("ord_v01_001", 4999),
    );
    assert_eq!(trk["event"], "order_completed");
    assert_eq!(trk["userId"], EXT_USER);
    assert_eq!(trk["anonymousId"], ANON_ID);
}

/// Opt-in genuine-SDK smoke: runs the real web SDK under Node against a fake
/// env and asserts the captured envelopes. Not part of the standard suite.
#[test]
#[ignore = "opt-in: requires Node; run with --ignored web_sdk_smoke"]
fn web_sdk_smoke_produces_genuine_envelopes() {
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/sdk_pipeline/web_sdk_smoke.mjs");
    let out = std::process::Command::new("node")
        .arg(&script)
        .output()
        .unwrap_or_else(|e| panic!("node unavailable for opt-in smoke: {e}"));
    assert!(
        out.status.success(),
        "web_sdk_smoke failed: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("web_sdk_smoke: ok"));
}

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::explicit_auto_deref
)]

//! Privacy-focused connector tests: bulk dispatch eligibility (consent,
//! suppression, erasure intent, canonical identity), real erasure saga
//! capture/cleanup/canary, and hashed-only provider removal payloads.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test privacy_connectors -- --test-threads=1

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use open_engage_contracts::Config;
use open_engage_engine::connectors::privacy::{
    evaluate_dispatch, FlowPolicy, GATED_FAILURE_REASON,
};
use open_engage_engine::connectors::removal::{
    build_erasure_removal_payload, is_erasure_removal, send_erasure_removal,
};
use open_engage_engine::delivery::encrypt_secret;
use open_engage_engine::security::{
    create_erasure, email_digest, encrypt_pii, phone_digest, tick as security_tick,
};
use open_engage_storage::delivery as dstore;
use open_engage_storage::security as secstore;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

type BoxResult<T> = Result<T, Box<dyn std::error::Error>>;
type TestResult = BoxResult<()>;

static TEST_ENV_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn test_cfg() -> Config {
    let export_dir = std::env::temp_dir().join(format!("oe-privacy-connectors-{}", Uuid::now_v7()));
    let _ = std::fs::create_dir_all(&export_dir);
    Config {
        database_url: String::new(),
        master_key: vec![7u8; 32],
        pii_hash_key: vec![9u8; 32],
        kdl_dsn: None,
        export_dir: export_dir.to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: true,
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

async fn seed_profile(
    pool: &PgPool,
    user_id: &str,
    status: &str,
    attributes: Value,
    email_hash: Option<Vec<u8>>,
    phone_hash: Option<Vec<u8>>,
) -> BoxResult<()> {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, status, attributes, email_hash, phone_hash) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (user_id) DO UPDATE SET status=EXCLUDED.status, \
           attributes=EXCLUDED.attributes, email_hash=EXCLUDED.email_hash, \
           phone_hash=EXCLUDED.phone_hash",
    )
    .bind(user_id)
    .bind(status)
    .bind(attributes)
    .bind(email_hash)
    .bind(phone_hash)
    .execute(pool)
    .await?;
    Ok(())
}

async fn record_consent(
    pool: &PgPool,
    user_id: &str,
    channel: &str,
    purpose: &str,
    status: &str,
) -> BoxResult<()> {
    sqlx::query(
        "INSERT INTO identity.consents (user_id, channel, purpose, status, source, occurred_at) \
         VALUES ($1, $2, $3, $4, 'api', clock_timestamp())",
    )
    .bind(user_id)
    .bind(channel)
    .bind(purpose)
    .bind(status)
    .execute(pool)
    .await?;
    Ok(())
}

fn reason_codes(
    decision: &open_engage_engine::connectors::privacy::DispatchDecision,
    user_id: &str,
) -> Vec<&'static str> {
    decision
        .gated
        .iter()
        .find(|u| u.user_id == user_id)
        .map(|u| u.reasons.clone())
        .unwrap_or_default()
}

#[tokio::test]
async fn dispatch_gate_enforces_ad_and_non_ad_consent_suppression_and_identity() -> TestResult {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    let result: TestResult = async {
        // Plain active profiles.
        for u in [
            "u_plain",
            "u_deny_analytics",
            "u_revoked_analytics",
            "u_ads_one",
            "u_ads_both",
            "u_mail_denied",
            "u_supp",
            "u_expired",
            "u_erase",
            "u_merged",
        ] {
            seed_profile(pool, u, "active", json!({"email": format!("{u}@example.com")}), None, None).await?;
        }
        sqlx::query("UPDATE identity.profiles SET status='merged', merged_into='u_plain' WHERE user_id='u_merged'")
            .execute(pool)
            .await?;
        // Suppression hashes.
        let supp_hash = vec![11u8; 32];
        let expired_hash = vec![12u8; 32];
        seed_profile(pool, "u_supp", "active", json!({}), Some(supp_hash.clone()), None).await?;
        seed_profile(pool, "u_expired", "active", json!({}), Some(expired_hash.clone()), None).await?;
        sqlx::query(
            "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source) \
             VALUES ('email', $1, 'complaint', 'api')",
        )
        .bind(&supp_hash)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source, expires_at) \
             VALUES ('email', $1, 'bounce', 'api', clock_timestamp() - interval '1 minute')",
        )
        .bind(&expired_hash)
        .execute(pool)
        .await?;
        // Erasure intent for an otherwise active profile.
        let _ = create_erasure(pool, "api_key:test", "u_erase", "user_request").await?;
        // Merged-away source is not an active canonical identity (set above).

        // Consent fixtures. Absence is allowed only for non-ad analytics policy.
        record_consent(pool, "u_deny_analytics", "webhook", "analytics", "denied").await?;
        record_consent(pool, "u_revoked_analytics", "webhook", "analytics", "granted").await?;
        record_consent(pool, "u_revoked_analytics", "webhook", "analytics", "revoked").await?;
        record_consent(pool, "u_ads_one", "webhook", "ads_user_data", "granted").await?;
        record_consent(pool, "u_ads_both", "webhook", "ads_user_data", "granted").await?;
        record_consent(pool, "u_ads_both", "webhook", "ads_personalization", "granted").await?;
        record_consent(pool, "u_deny_analytics", "webhook", "ads_user_data", "granted").await?;
        record_consent(pool, "u_revoked_analytics", "webhook", "ads_user_data", "granted").await?;
        record_consent(pool, "u_revoked_analytics", "webhook", "ads_user_data", "revoked").await?;
        record_consent(pool, "u_mail_denied", "email", "marketing", "denied").await?;

        let all_users: Vec<String> = [
            "u_plain",
            "u_deny_analytics",
            "u_revoked_analytics",
            "u_ads_one",
            "u_ads_both",
            "u_mail_denied",
            "u_supp",
            "u_expired",
            "u_erase",
            "u_merged",
            "u_missing",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();

        // Advertising audience: explicit grants for both purposes.
        let ads_aud = evaluate_dispatch(pool, "audience_sync", "meta", &all_users).await?;
        assert_eq!(ads_aud.allowed, vec!["u_ads_both".to_string()]);
        assert!(ads_aud.gated.iter().any(|g| g.user_id == "u_plain"
            && g.reasons.contains(&"ads_user_data_not_granted")
            && g.reasons.contains(&"ads_personalization_not_granted")));
        assert!(reason_codes(&ads_aud, "u_ads_one").contains(&"ads_personalization_not_granted"));
        assert!(!reason_codes(&ads_aud, "u_ads_one").contains(&"ads_user_data_not_granted"));
        assert!(reason_codes(&ads_aud, "u_revoked_analytics")
            .contains(&"ads_user_data_not_granted"));
        assert!(reason_codes(&ads_aud, "u_supp").contains(&"suppressed"));
        assert!(!reason_codes(&ads_aud, "u_expired").contains(&"suppressed"));
        assert!(reason_codes(&ads_aud, "u_erase").contains(&"erasure_requested"));
        assert!(reason_codes(&ads_aud, "u_merged").contains(&"identity_not_active"));
        assert!(reason_codes(&ads_aud, "u_missing").contains(&"identity_missing"));

        // Advertising event forward: ads_user_data required, analytics denial respected.
        let ads_event = evaluate_dispatch(pool, "event_forward", "meta", &all_users).await?;
        assert!(ads_event.allowed.contains(&"u_ads_one".to_string()));
        assert!(ads_event.allowed.contains(&"u_ads_both".to_string()));
        assert!(reason_codes(&ads_event, "u_deny_analytics").contains(&"analytics_consent_denied"));

        // Non-ad analytics policy: absence allowed, explicit deny/revoke blocks.
        let ga4 = evaluate_dispatch(pool, "event_forward", "google_analytics", &all_users).await?;
        assert!(ga4.allowed.contains(&"u_plain".to_string()));
        assert!(ga4.allowed.contains(&"u_ads_one".to_string()));
        assert!(reason_codes(&ga4, "u_deny_analytics").contains(&"analytics_consent_denied"));
        assert!(reason_codes(&ga4, "u_revoked_analytics").contains(&"analytics_consent_denied"));

        // Mailchimp audience: explicit email marketing denial blocks; absence stays allowed.
        let mc = evaluate_dispatch(pool, "audience_sync", "mailchimp", &all_users).await?;
        assert!(mc.allowed.contains(&"u_plain".to_string()));
        assert!(reason_codes(&mc, "u_mail_denied").contains(&"marketing_consent_denied"));

        // Record sync uses the same non-ad webhook analytics policy.
        let hub = evaluate_dispatch(pool, "record_sync", "hubspot", &all_users).await?;
        assert!(hub.allowed.contains(&"u_plain".to_string()));
        assert!(reason_codes(&hub, "u_deny_analytics").contains(&"analytics_consent_denied"));

        // Counts and preview carry no user IDs.
        assert_eq!(ads_aud.counts.get("ads_user_data_not_granted").copied(), Some(8));
        let failure = ads_aud.gated_failure_summary();
        assert_eq!(failure, json!([{"reason": GATED_FAILURE_REASON, "count": 10, "retriable": false}]));
        let preview = ads_aud.gated_preview();
        let text = serde_json::to_string(&preview)?;
        assert!(!text.contains("u_"));
        assert_eq!(preview["gated_count"], 10);
        assert!(preview["counts_by_reason"]["ads_user_data_not_granted"].as_u64().unwrap_or(0) > 0);

        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Mock HTTP (loopback only)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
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
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        429 => "Too Many Requests",
        _ => "Status",
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn try_parse(buf: &[u8]) -> Option<(usize, String)> {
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
        Some((pos, header))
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
    let Some((pos, header)) = parsed else {
        return;
    };
    let body = String::from_utf8_lossy(&buf[pos + 4..]).to_string();
    let mut lines = header.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let recorded = RecordedRequest {
        method,
        target,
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
    fn start(handler: MockHandler) -> BoxResult<MockServer> {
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
                    Err(_) => std::thread::sleep(Duration::from_millis(5)),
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

struct EnvGuard {
    key: &'static str,
    prev: Option<String>,
}

impl EnvGuard {
    fn set(key: &'static str, value: &str) -> EnvGuard {
        let prev = std::env::var(key).ok();
        std::env::set_var(key, value);
        EnvGuard { key, prev }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => std::env::set_var(self.key, v),
            None => std::env::remove_var(self.key),
        }
    }
}

// ---------------------------------------------------------------------------
// Real erasure saga + cleanup + lifecycle obligations
// ---------------------------------------------------------------------------

async fn make_connection(
    conn: &mut sqlx::PgConnection,
    cfg: &Config,
    provider: &str,
    name: &str,
    token: &str,
    public_config: Value,
) -> BoxResult<dstore::ConnectionRecord> {
    let plaintext = json!({"access_token": token}).to_string();
    let (ct, nonce) = encrypt_secret(&cfg.master_key, &plaintext).ok_or("encrypt_secret failed")?;
    let rec = dstore::insert_connection(
        conn,
        &dstore::NewConnection {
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
    status: &str,
) -> BoxResult<dstore::FlowRecord> {
    let rec = dstore::insert_flow(
        conn,
        &dstore::NewFlow {
            connection_id,
            name: name.to_string(),
            kind: kind.to_string(),
            segment_id,
            target,
        },
    )
    .await?;
    if status == "paused" {
        return Ok(rec);
    }
    let updated = dstore::update_flow(
        conn,
        rec.flow_id,
        &dstore::FlowPatch {
            status: Some(status.to_string()),
            ..Default::default()
        },
    )
    .await?;
    Ok(updated.unwrap_or(rec))
}

async fn insert_delivery(
    conn: &mut sqlx::PgConnection,
    flow_id: Uuid,
    op: &str,
    subject_id: Option<&str>,
    dedupe_key: &str,
    payload: Value,
) -> BoxResult<Uuid> {
    let id = dstore::insert_delivery_and_job(
        conn,
        &dstore::NewDelivery {
            flow_id,
            kind: "audience_batch".to_string(),
            op: op.to_string(),
            subject_id: subject_id.map(str::to_string),
            dedupe_key: dedupe_key.to_string(),
            payload,
            max_attempts: None,
            due_at: None,
            item_count: 1,
        },
    )
    .await?
    .ok_or("insert_delivery_and_job returned None")?;
    Ok(id)
}

#[tokio::test]
async fn erasure_saga_queues_hashed_removals_cleans_connector_rows_and_reports_obligations(
) -> TestResult {
    let _env_guard = TEST_ENV_MUTEX.lock().await;
    let db = TestDb::fresh().await?;
    let cfg = test_cfg();
    let pool = &db.pool;
    let result: TestResult = async {
        // Profile with raw PII in the vault (only available before destroy_dek).
        seed_profile(
            pool,
            "usr_erase",
            "active",
            json!({"email": "erase-me@example.com", "phone": "+905551234567", "external_id": "ext-47"}),
            Some(email_digest(&cfg, "erase-me@example.com")),
            Some(phone_digest(&cfg, "+905551234567")),
        )
        .await?;
        seed_profile(pool, "usr_keep", "active", json!({"email": "keep@example.com"}), None, None).await?;
        encrypt_pii(
            pool,
            pool,
            &cfg,
            "usr_erase",
            &json!({
                "email": "erase-me@example.com",
                "phone": "+905551234567",
                "external_id": "ext-47"
            }),
        )
        .await?;

        // Segment membership + flows, including a paused flow with historical remote membership.
        let segment_id: Uuid = sqlx::query_scalar(
            "INSERT INTO segments.segment_defs (name, kind, rule, mode) \
             VALUES ('privacy seg', 'dynamic', $1::jsonb, 'incremental') RETURNING segment_id",
        )
        .bind(json!({"type": "attribute", "attribute": "country", "op": "exists"}))
        .fetch_one(pool)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version) VALUES ($1, 'usr_erase', 1)",
        )
        .bind(segment_id)
        .execute(pool)
        .await?;

        let (
            active_flow,
            paused_flow,
            hubspot_flow,
            notification_flow,
            multi_delivery,
            single_delivery,
        ) = {
            let mut tx = pool.begin().await?;
            let meta_conn = make_connection(&mut tx, &cfg, "meta", "Meta erase", "tok_meta", json!({})).await?;
            let active_flow = make_flow(
                &mut tx,
                meta_conn.connection_id,
                "Active audience",
                "audience_sync",
                Some(segment_id),
                json!({"audience_id": "aud_active", "identifier_priority": ["email", "phone", "external_id"]}),
                "active",
            )
            .await?;
            let paused_flow = make_flow(
                &mut tx,
                meta_conn.connection_id,
                "Paused audience",
                "audience_sync",
                Some(segment_id),
                json!({"audience_id": "aud_paused"}),
                "paused",
            )
            .await?;
            let hs_conn = make_connection(&mut tx, &cfg, "hubspot", "HubSpot", "tok_hs", json!({})).await?;
            let hubspot_flow = make_flow(
                &mut tx,
                hs_conn.connection_id,
                "CRM contacts",
                "record_sync",
                Some(segment_id),
                json!({"id_property": "email"}),
                "active",
            )
            .await?;
            let slack_conn = make_connection(&mut tx, &cfg, "slack", "Slack", "xoxb-tok", json!({})).await?;
            let notification_flow = make_flow(
                &mut tx,
                slack_conn.connection_id,
                "Segment alert",
                "notification",
                Some(segment_id),
                json!({"channel": "C1", "text_template": "{{event_type}}"}),
                "active",
            )
            .await?;

            // Historical remote membership on the paused flow (delivered).
            let paused_hist = insert_delivery(
                &mut tx,
                paused_flow.flow_id,
                "add",
                Some("usr_erase"),
                "paused-hist",
                json!({"user_ids": ["usr_erase"], "user_id": "usr_erase"}),
            )
            .await?;
            sqlx::query(
                "UPDATE delivery.connector_deliveries SET status='delivered', delivered_at=clock_timestamp() \
                 WHERE delivery_id=$1",
            )
            .bind(paused_hist)
            .execute(&mut *tx)
            .await?;

            // Historical CRM contact + Slack notification for obligations.
            let crm_hist = insert_delivery(
                &mut tx,
                hubspot_flow.flow_id,
                "upsert",
                Some("usr_erase"),
                "hs-hist",
                json!({"user_ids": ["usr_erase"]}),
            )
            .await?;
            sqlx::query(
                "UPDATE delivery.connector_deliveries SET status='delivered', delivered_at=clock_timestamp() \
                 WHERE delivery_id=$1",
            )
            .bind(crm_hist)
            .execute(&mut *tx)
            .await?;
            let note_hist = insert_delivery(
                &mut tx,
                notification_flow.flow_id,
                "send",
                Some("usr_erase"),
                "slack-hist",
                json!({"user_id": "usr_erase"}),
            )
            .await?;
            sqlx::query(
                "UPDATE delivery.connector_deliveries SET status='delivered', delivered_at=clock_timestamp() \
                 WHERE delivery_id=$1",
            )
            .bind(note_hist)
            .execute(&mut *tx)
            .await?;

            // Pending batch with a surviving second member: preserve usr_keep.
            let multi = insert_delivery(
                &mut tx,
                active_flow.flow_id,
                "add",
                Some("usr_erase"),
                "multi-pending",
                json!({"user_ids": ["usr_erase", "usr_keep"], "user_id": "usr_erase"}),
            )
            .await?;
            sqlx::query(
                "UPDATE delivery.connector_deliveries SET request_preview=$2, response_preview=$3 \
                 WHERE delivery_id=$1",
            )
            .bind(multi)
            .bind(json!({"sample": "erase-me@example.com"}))
            .bind(json!({"body": "batch-preview"}))
            .execute(&mut *tx)
            .await?;

            // Pending single-member batch: cancel/redact and remove job.
            let single = insert_delivery(
                &mut tx,
                active_flow.flow_id,
                "add",
                Some("usr_erase"),
                "single-pending",
                json!({"user_ids": ["usr_erase"], "user_id": "usr_erase"}),
            )
            .await?;
            sqlx::query(
                "UPDATE delivery.connector_deliveries SET request_preview=$2, response_preview=$3 \
                 WHERE delivery_id=$1",
            )
            .bind(single)
            .bind(json!({"sample": "erase-me@example.com"}))
            .bind(json!({"body": "single-preview"}))
            .execute(&mut *tx)
            .await?;

            tx.commit().await?;
            (
                active_flow,
                paused_flow,
                hubspot_flow,
                notification_flow,
                multi,
                single,
            )
        };

        let (req, steps) = create_erasure(pool, "api_key:test", "usr_erase", "user_request").await?;
        assert_eq!(steps.len(), 12);
        for _ in 0..40 {
            security_tick(pool, &cfg).await?;
            if let Some((current, _)) = secstore::get_request(pool, req.request_id).await? {
                if current.status == "completed" {
                    break;
                }
                assert_ne!(current.status, "failed", "saga failed: {:?}", current.error);
            }
        }
        let (done, done_steps) = secstore::get_request(pool, req.request_id)
            .await?
            .ok_or("request vanished")?;
        assert_eq!(done.status, "completed", "saga error: {:?}", done.error);
        assert!(done_steps.iter().all(|s| s.status == "completed"));

        // Block_sends persisted outcomes and obligations (counts/capabilities only, no PII).
        let block = done_steps
            .iter()
            .find(|s| s.step_name == "block_sends")
            .ok_or("block_sends missing")?;
        let removals = block.result["connector_removals"]
            .as_array()
            .ok_or("connector_removals missing")?;
        let active_entry = removals
            .iter()
            .find(|e| e["flow_id"] == json!(active_flow.flow_id.to_string()))
            .ok_or("active flow outcome missing")?;
        assert_eq!(active_entry["outcome"], "queued");
        assert_eq!(active_entry["capability"], "audience_removal");
        let paused_entry = removals
            .iter()
            .find(|e| e["flow_id"] == json!(paused_flow.flow_id.to_string()))
            .ok_or("paused flow outcome missing")?;
        assert_eq!(paused_entry["outcome"], "queued", "paused historical flow must be attempted");
        let crm_entry = removals
            .iter()
            .find(|e| e["flow_id"] == json!(hubspot_flow.flow_id.to_string()))
            .ok_or("crm obligation missing")?;
        assert_eq!(crm_entry["outcome"], "operator_action_required");
        assert_eq!(crm_entry["capability"], "contact_delete");
        let note_entry = removals
            .iter()
            .find(|e| e["flow_id"] == json!(notification_flow.flow_id.to_string()))
            .ok_or("notification obligation missing")?;
        assert_eq!(note_entry["outcome"], "operator_action_required");
        assert_eq!(note_entry["capability"], "message_recall");
        let block_text = serde_json::to_string(&block.result)?;
        assert!(!block_text.contains("erase-me@example.com"));
        assert!(!block_text.contains("905551234567"));

        // Hashed removal deliveries for both active and paused flow; no raw identifiers/user refs.
        let expected_email_hash = {
            let mut h = Sha256::new();
            h.update(b"erase-me@example.com");
            hex::encode(h.finalize())
        };
        let expected_phone_hash = {
            let mut h = Sha256::new();
            h.update(b"905551234567");
            hex::encode(h.finalize())
        };
        for flow in [&active_flow, &paused_flow] {
            let dedupe = format!("erasure:{}:{}", req.request_id, flow.flow_id);
            let row: Option<(Uuid, Option<String>, Value, String, String, i32)> = sqlx::query_as(
                "SELECT delivery_id, subject_id, payload, status, op, item_count \
                 FROM delivery.connector_deliveries WHERE flow_id=$1 AND dedupe_key=$2",
            )
            .bind(flow.flow_id)
            .bind(&dedupe)
            .fetch_optional(pool)
            .await?;
            let (delivery_id, subject_id, payload, status, op, item_count) =
                row.ok_or("hashed removal delivery missing")?;
            assert!(subject_id.is_none(), "removal delivery must not carry subject user id");
            assert_eq!(status, "pending");
            assert_eq!(op, "remove");
            assert_eq!(item_count, 1);
            assert!(is_erasure_removal(&payload));
            let text = serde_json::to_string(&payload)?;
            assert!(text.contains(&expected_email_hash), "email sha256 missing: {text}");
            assert!(text.contains(&expected_phone_hash), "phone sha256 missing: {text}");
            assert!(!text.contains("ext-47") || text.contains(&{
                let mut h = Sha256::new();
                h.update(b"ext-47");
                hex::encode(h.finalize())
            }), "external id must only appear hashed");
            assert!(!text.contains("erase-me@example.com"));
            assert!(!text.contains("905551234567"));
            assert!(!text.contains("usr_erase"));
            let job_count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM delivery.jobs WHERE kind='connector.deliver' \
                 AND payload->>'delivery_id' = $1",
            )
            .bind(delivery_id.to_string())
            .fetch_one(pool)
            .await?;
            assert_eq!(job_count, 1, "erasure removal must have a delivery job");
        }

        // Pending multi-user batch preserved for usr_keep, with erased refs/previews removed.
        let multi_row: (String, Option<String>, Value, Value, Value) = sqlx::query_as(
            "SELECT status, subject_id, payload, request_preview, response_preview \
             FROM delivery.connector_deliveries WHERE delivery_id=$1",
        )
        .bind(multi_delivery)
        .fetch_one(pool)
        .await?;
        assert_eq!(multi_row.0, "pending");
        assert!(multi_row.1.is_none());
        assert_eq!(multi_row.2["user_ids"], json!(["usr_keep"]));
        assert!(multi_row.2.get("user_id").is_none());
        assert_eq!(multi_row.3, json!({}));
        assert_eq!(multi_row.4, json!({}));
        let multi_job_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind='connector.deliver' \
             AND payload->>'delivery_id' = $1",
        )
        .bind(multi_delivery.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(multi_job_count, 1, "surviving batch members must keep their job");

        // Single-user pending batch cancelled/redacted and job removed.
        let single_row: (String, Option<String>, Value, Value, Value) = sqlx::query_as(
            "SELECT status, subject_id, payload, request_preview, response_preview \
             FROM delivery.connector_deliveries WHERE delivery_id=$1",
        )
        .bind(single_delivery)
        .fetch_one(pool)
        .await?;
        assert_eq!(single_row.0, "cancelled");
        assert!(single_row.1.is_none());
        assert_eq!(single_row.2, json!({}));
        assert_eq!(single_row.3, json!({}));
        assert_eq!(single_row.4, json!({}));
        let single_job_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind='connector.deliver' \
             AND payload->>'delivery_id' = $1",
        )
        .bind(single_delivery.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(single_job_count, 0);

        // No local connector delivery still references the erased user in subject/payload.
        let refs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.connector_deliveries d \
             WHERE d.subject_id = ANY($1::text[]) \
                OR d.payload->>'user_id' = ANY($1::text[]) \
                OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(COALESCE(d.payload->'user_ids','[]'::jsonb)) u \
                           WHERE u = ANY($1::text[]))",
        )
        .bind(&done.related_user_ids)
        .fetch_one(pool)
        .await?;
        assert_eq!(refs, 0);
        assert_eq!(done.canary_result["connector_delivery_user_refs"], 0);

        // Dispatch the exact stored removal payload through the provider
        // adapter against a loopback mock; providers see only hashes.
        let server = MockServer::start(Arc::new(|_r: &RecordedRequest| {
            (200, vec![], "{}".to_string())
        }))?;
        let _env = EnvGuard::set("OPENENGAGE_META_BASE_URL", &server.base_url);
        let active_dedupe = format!("erasure:{}:{}", req.request_id, active_flow.flow_id);
        let (stored_payload, stored_target, conn_config): (Value, Value, Value) = sqlx::query_as(
            "SELECT d.payload, f.target, c.public_config \
             FROM delivery.connector_deliveries d \
             JOIN delivery.connector_flows f USING (flow_id) \
             JOIN delivery.connector_connections c ON c.connection_id=f.connection_id \
             WHERE d.flow_id=$1 AND d.dedupe_key=$2",
        )
        .bind(active_flow.flow_id)
        .bind(&active_dedupe)
        .fetch_one(pool)
        .await?;
        let client = reqwest::Client::builder().no_proxy().build()?;
        let outcome = send_erasure_removal(
            &client,
            "meta",
            &stored_target,
            &conn_config,
            &json!({"access_token": "tok_meta"}),
            &stored_payload,
        )
        .await?;
        assert_eq!(outcome.failed_count, 0);
        let request = server
            .requests()
            .into_iter()
            .find(|r| r.target.contains("aud_active"))
            .ok_or("erasure removal was not dispatched to the stored destination")?;
        assert_eq!(request.method, "DELETE");
        assert!(request.body.contains(&expected_email_hash));
        assert!(!request.body.contains("erase-me@example.com"));
        assert!(!request.body.contains("usr_erase"));

        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Provider payload security: hashed removal + Google consent defaults
// ---------------------------------------------------------------------------

#[tokio::test]
async fn hashed_removal_and_google_consent_payloads_never_include_raw_identifiers() -> TestResult {
    let _env_guard = TEST_ENV_MUTEX.lock().await;
    let cfg = test_cfg();
    let result: TestResult = async {
        let handler: MockHandler = Arc::new(|r: &RecordedRequest| {
            if r.target.contains("offlineUserDataJobs/job1:run") {
                return (200, vec![], "{}".to_string());
            }
            if r.target.contains("offlineUserDataJobs/job1:addOperations") {
                return (200, vec![], "{}".to_string());
            }
            if r.target.contains("offlineUserDataJobs:create") {
                return (
                    200,
                    vec![],
                    r#"{"resourceName":"customers/123/offlineUserDataJobs/job1"}"#.to_string(),
                );
            }
            if r.target.contains("/users") && r.method == "DELETE" {
                return (200, vec![], "{}".to_string());
            }
            if r.target.contains("api.mailchimp.com") || r.target.contains("/3.0/lists/") {
                return (204, vec![], String::new());
            }
            if r.target.contains("file/upload/") {
                return (
                    200,
                    vec![],
                    r#"{"code":0,"message":"OK","data":{"file_path":"fp_1"}}"#.to_string(),
                );
            }
            if r.target.contains("custom_audience/update/") {
                return (
                    200,
                    vec![],
                    r#"{"code":0,"message":"OK","data":{}}"#.to_string(),
                );
            }
            (200, vec![], "{}".to_string())
        });
        let server = MockServer::start(handler)?;

        // 1) Marker validation: normal payloads, malformed markers, and old
        // unbound markers are not erasure removals.
        assert!(!is_erasure_removal(&json!({"user_ids": ["u1"]})));
        assert!(!is_erasure_removal(
            &json!({"__oe_erasure_removal": {"request_id": "bad"}})
        ));
        assert!(!is_erasure_removal(&json!({
            "__oe_erasure_removal": {
                "request_id": Uuid::now_v7().to_string(),
                "provider": "meta",
                "hashes": [{"email_sha256": "a".repeat(64)}]
            }
        })));

        // 2) Meta hashed removal uses SHA-256 hashes and no raw identifiers.
        let email_hash = {
            let mut h = Sha256::new();
            h.update(b"alice@example.com");
            hex::encode(h.finalize())
        };
        let phone_hash = {
            let mut h = Sha256::new();
            h.update(b"15550100");
            hex::encode(h.finalize())
        };
        let payload = build_erasure_removal_payload(
            Uuid::now_v7(),
            "meta",
            vec![json!({"email_sha256": email_hash, "phone_sha256": phone_hash})],
            json!({"audience_id": "aud_rem"}),
        );
        assert!(is_erasure_removal(&payload));
        let _meta_env = EnvGuard::set("OPENENGAGE_META_BASE_URL", &server.base_url);
        let client = reqwest::Client::builder().no_proxy().build()?;
        let meta_batch = open_engage_connectors::providers::AudienceBatch {
            target: json!({"audience_id": "aud_rem"}),
            conn_config: json!({}),
            credentials: json!({"access_token": "meta_tok"}),
            op: open_engage_connectors::providers::AudienceOp::Remove,
            users: vec![],
            session_id: None,
            estimated_total: 0,
            batch_seq: 1,
            last_batch_flag: true,
            is_first_batch: true,
        };
        let _ = meta_batch; // guard against accidental direct use; dispatch goes through removal helper.
        let outcome = send_erasure_removal(
            &client,
            "meta",
            &json!({"audience_id": "aud_rem"}),
            &json!({}),
            &json!({"access_token": "meta_tok"}),
            &payload,
        )
        .await?;
        assert_eq!(
            outcome.failed_count,
            0,
            "outcome={:?} summary={} req={} resp={} base={} env={:?} recorded={:?}",
            outcome,
            outcome.failure_summary,
            outcome.request_preview,
            outcome.response_preview,
            server.base_url,
            std::env::var("OPENENGAGE_META_BASE_URL"),
            server
                .requests()
                .iter()
                .map(|r| (r.method.clone(), r.target.clone()))
                .collect::<Vec<_>>()
        );
        let meta_reqs = server
            .requests()
            .into_iter()
            .filter(|r| r.target.contains("aud_rem"))
            .collect::<Vec<_>>();
        assert!(!meta_reqs.is_empty(), "meta removal request missing");
        let mut combined_meta_body = String::new();
        for meta_req in &meta_reqs {
            assert_eq!(meta_req.method, "DELETE");
            let meta_body = serde_json::from_str::<Value>(&meta_req.body)?;
            assert!(meta_body.get("payload").is_some());
            combined_meta_body.push_str(&meta_req.body);
        }
        assert!(
            combined_meta_body.contains(&email_hash),
            "email hash missing in meta body: {combined_meta_body}"
        );
        assert!(
            combined_meta_body.contains(&phone_hash),
            "phone hash missing in meta body: {combined_meta_body}"
        );
        assert!(!combined_meta_body.contains("alice@example.com"));
        assert!(!combined_meta_body.contains("15550100"));

        // Destination binding: an edited flow target must not receive the
        // queued erasure removal; an ordinary retry of the same payload to the
        // original target still succeeds.
        let before_mismatch = server.requests().len();
        let mismatch = send_erasure_removal(
            &client,
            "meta",
            &json!({"audience_id": "aud_other"}),
            &json!({}),
            &json!({"access_token": "meta_tok"}),
            &payload,
        )
        .await;
        assert!(mismatch.is_err(), "edited destination must be refused");
        let mismatch_text = format!("{:?}", mismatch.err());
        assert!(
            mismatch_text.contains("erasure_removal_binding_mismatch"),
            "unexpected mismatch error: {mismatch_text}"
        );
        assert_eq!(
            server.requests().len(),
            before_mismatch,
            "binding mismatch must not call the provider"
        );
        let retry_outcome = send_erasure_removal(
            &client,
            "meta",
            &json!({"audience_id": "aud_rem"}),
            &json!({}),
            &json!({"access_token": "meta_tok"}),
            &payload,
        )
        .await?;
        assert_eq!(retry_outcome.failed_count, 0, "same-target retry must work");
        assert_eq!(
            server
                .requests()
                .iter()
                .filter(|r| r.target.contains("aud_other"))
                .count(),
            0
        );
        drop(client);

        // 3) Google Ads: missing target consent choices must be UNSPECIFIED, never GRANTED.
        let _google_env = EnvGuard::set("OPENENGAGE_GOOGLE_ADS_BASE_URL", &server.base_url);
        let client = reqwest::Client::builder().no_proxy().build()?;
        let google_batch = open_engage_connectors::providers::AudienceBatch {
            target: json!({
                "customer_id": "123",
                "user_list_resource_name": "customers/123/userLists/456",
                "identifier_priority": ["email", "phone"]
            }),
            conn_config: json!({"customer_id": "123"}),
            credentials: json!({"access_token": "goog_tok", "developer_token": "dev_tok"}),
            op: open_engage_connectors::providers::AudienceOp::Add,
            users: vec![open_engage_connectors::providers::UserIdentifiers {
                user_id: "u1".to_string(),
                email: Some("alice@example.com".to_string()),
                phone: None,
                external_id: None,
                attributes: json!({}),
            }],
            session_id: None,
            estimated_total: 1,
            batch_seq: 1,
            last_batch_flag: true,
            is_first_batch: true,
        };
        let before = server.requests().len();
        let google_outcome = open_engage_connectors::providers::send_audience_for(
            "google_ads",
            &client,
            &google_batch,
        )
        .await?;
        assert_eq!(google_outcome.failed_count, 0);
        let new_reqs = server
            .requests()
            .into_iter()
            .skip(before)
            .collect::<Vec<_>>();
        let create = new_reqs
            .iter()
            .find(|r| r.target.contains("offlineUserDataJobs:create"))
            .ok_or("google create request missing")?;
        let create_body: Value = serde_json::from_str(&create.body)?;
        assert_eq!(
            create_body["job"]["customerMatchUserListMetadata"]["consent"]["adUserData"],
            json!("UNSPECIFIED")
        );
        assert_eq!(
            create_body["job"]["customerMatchUserListMetadata"]["consent"]["adPersonalization"],
            json!("UNSPECIFIED")
        );
        let create_text = create.body.clone();
        assert!(!create_text.contains("alice@example.com"));
        let add_ops = new_reqs
            .iter()
            .find(|r| r.target.contains("addOperations"))
            .ok_or("google addOperations request missing")?;
        assert!(
            add_ops.body.contains(&email_hash),
            "hashed email missing: {}",
            add_ops.body
        );
        assert!(!add_ops.body.contains("alice@example.com"));

        // Explicit operator choices are preserved separately.
        let mut explicit_target = google_batch.target.clone();
        explicit_target["ad_user_data_consent"] = json!("GRANTED");
        explicit_target["ad_personalization_consent"] = json!("DENIED");
        let mut explicit_batch = google_batch.clone();
        explicit_batch.target = explicit_target;
        let before = server.requests().len();
        let _ = open_engage_connectors::providers::send_audience_for(
            "google_ads",
            &client,
            &explicit_batch,
        )
        .await?;
        let new_reqs = server
            .requests()
            .into_iter()
            .skip(before)
            .collect::<Vec<_>>();
        let create = new_reqs
            .iter()
            .find(|r| r.target.contains("offlineUserDataJobs:create"))
            .ok_or("google explicit create request missing")?;
        let create_body: Value = serde_json::from_str(&create.body)?;
        assert_eq!(
            create_body["job"]["customerMatchUserListMetadata"]["consent"]["adUserData"],
            json!("GRANTED")
        );
        assert_eq!(
            create_body["job"]["customerMatchUserListMetadata"]["consent"]["adPersonalization"],
            json!("DENIED")
        );

        // 4) Google hashed removal uses hashed identifiers and no raw identifiers.
        let google_email_hash = {
            let mut h = Sha256::new();
            h.update(b"alice@example.com");
            hex::encode(h.finalize())
        };
        let google_payload = build_erasure_removal_payload(
            Uuid::now_v7(),
            "google_ads",
            vec![json!({"google_email_sha256": google_email_hash})],
            json!({
                "customer_id": "123",
                "user_list_resource_name": "customers/123/userLists/456"
            }),
        );
        let before = server.requests().len();
        let removal_outcome = send_erasure_removal(
            &client,
            "google_ads",
            &json!({
                "customer_id": "123",
                "user_list_resource_name": "customers/123/userLists/456",
                "identifier_priority": ["email"]
            }),
            &json!({"customer_id": "123"}),
            &json!({"access_token": "goog_tok", "developer_token": "dev_tok"}),
            &google_payload,
        )
        .await?;
        assert_eq!(removal_outcome.failed_count, 0);
        let new_reqs = server
            .requests()
            .into_iter()
            .skip(before)
            .collect::<Vec<_>>();
        let add_ops = new_reqs
            .iter()
            .find(|r| r.target.contains("addOperations"))
            .ok_or("google removal addOperations missing")?;
        assert!(
            add_ops.body.contains("\"remove\""),
            "removal op missing: {}",
            add_ops.body
        );
        assert!(add_ops.body.contains(&google_email_hash));
        assert!(!add_ops.body.contains("alice@example.com"));
        let create = new_reqs
            .iter()
            .find(|r| r.target.contains("offlineUserDataJobs:create"))
            .ok_or("google removal create missing")?;
        let create_body: Value = serde_json::from_str(&create.body)?;
        assert_eq!(
            create_body["job"]["customerMatchUserListMetadata"]["consent"]["adUserData"],
            json!("UNSPECIFIED")
        );

        // 5) Mailchimp hashed removal uses the MD5 subscriber hash path and no raw email.
        let _mc_env = EnvGuard::set("OPENENGAGE_MAILCHIMP_BASE_URL", &server.base_url);
        let mc_payload = build_erasure_removal_payload(
            Uuid::now_v7(),
            "mailchimp",
            vec![json!({"mailchimp_md5": "b3f0f4d0f9a0d0e0f0a0b0c0d0e0f0a0"})],
            json!({"list_id": "abc123"}),
        );
        let mc_outcome = send_erasure_removal(
            &client,
            "mailchimp",
            &json!({"list_id": "abc123", "server_prefix": "us21"}),
            &json!({"server_prefix": "us21"}),
            &json!({"api_key": "key-us21"}),
            &mc_payload,
        )
        .await?;
        assert_eq!(mc_outcome.failed_count, 0);
        let mc_req = server
            .requests()
            .into_iter()
            .find(|r| r.target.contains("/3.0/lists/abc123/members/"))
            .ok_or("mailchimp removal request missing")?;
        assert_eq!(mc_req.method, "DELETE");
        assert!(mc_req.target.contains("b3f0f4d0f9a0d0e0f0a0b0c0d0e0f0a0"));
        assert!(!mc_req.target.contains("alice@example.com"));

        // 6) TikTok hashed removal writes only the configured hash type and REMOVE action.
        let _tiktok_env = EnvGuard::set("OPENENGAGE_TIKTOK_BASE_URL", &server.base_url);
        let tiktok_payload = build_erasure_removal_payload(
            Uuid::now_v7(),
            "tiktok",
            vec![json!({
                "email_sha256": email_hash,
                "phone_sha256": phone_hash
            })],
            json!({"audience_id": "aud_t", "advertiser_id": "adv_1"}),
        );
        let before = server.requests().len();
        let tiktok_outcome = send_erasure_removal(
            &client,
            "tiktok",
            &json!({
                "audience_id": "aud_t",
                "advertiser_id": "adv_1",
                "calculate_type": "EMAIL_SHA256"
            }),
            &json!({"advertiser_id": "adv_1"}),
            &json!({"access_token": "tt_tok"}),
            &tiktok_payload,
        )
        .await?;
        assert_eq!(tiktok_outcome.failed_count, 0);
        let new_reqs = server
            .requests()
            .into_iter()
            .skip(before)
            .collect::<Vec<_>>();
        let upload = new_reqs
            .iter()
            .find(|r| r.target.contains("file/upload/"))
            .ok_or("tiktok removal upload missing")?;
        assert!(upload.body.contains(&email_hash));
        assert!(
            !upload.body.contains(&phone_hash),
            "configured EMAIL_SHA256 must not include phone hash"
        );
        assert!(!upload.body.contains("alice@example.com"));
        let update = new_reqs
            .iter()
            .find(|r| r.target.contains("custom_audience/update/"))
            .ok_or("tiktok removal update missing")?;
        assert!(
            update.body.contains("\"action\":\"REMOVE\""),
            "update body: {}",
            update.body
        );
        assert!(!update.body.contains("alice@example.com"));

        Ok(())
    }
    .await;
    let _ = cfg;
    result
}

#[tokio::test]
async fn flow_policy_mapping_is_explicit() -> TestResult {
    assert_eq!(
        FlowPolicy::for_flow("audience_sync", "meta"),
        FlowPolicy::AdvertisingAudience
    );
    assert_eq!(
        FlowPolicy::for_flow("audience_sync", "google_ads"),
        FlowPolicy::AdvertisingAudience
    );
    assert_eq!(
        FlowPolicy::for_flow("audience_sync", "tiktok"),
        FlowPolicy::AdvertisingAudience
    );
    assert_eq!(
        FlowPolicy::for_flow("audience_sync", "mailchimp"),
        FlowPolicy::EmailMarketingAudience
    );
    assert_eq!(
        FlowPolicy::for_flow("event_forward", "meta"),
        FlowPolicy::AdvertisingEvent
    );
    assert_eq!(
        FlowPolicy::for_flow("event_forward", "google_analytics"),
        FlowPolicy::NonAdvertising
    );
    assert_eq!(
        FlowPolicy::for_flow("record_sync", "hubspot"),
        FlowPolicy::NonAdvertising
    );
    assert_eq!(
        FlowPolicy::for_flow("notification", "slack"),
        FlowPolicy::NonAdvertising
    );
    Ok(())
}

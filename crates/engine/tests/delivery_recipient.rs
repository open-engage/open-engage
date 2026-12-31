use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use open_engage_contracts::Config;
use open_engage_engine::delivery::{
    tick_with_adapters, AdapterError, ChannelAdapter, OutboundMessage, SendOutcome,
};
use open_engage_engine::security::{email_digest, phone_digest};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[derive(Clone, Copy)]
enum Behavior {
    Accept,
    OptOut,
}

struct RecordingAdapter {
    calls: Arc<AtomicUsize>,
    sent: Arc<Mutex<Vec<String>>>,
    behavior: Behavior,
}

impl RecordingAdapter {
    fn new(behavior: Behavior) -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            sent: Arc::new(Mutex::new(Vec::new())),
            behavior,
        }
    }

    fn sent(&self) -> Vec<String> {
        self.sent
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }
}

impl ChannelAdapter for RecordingAdapter {
    fn send<'a>(
        &'a self,
        msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut sent) = self.sent.lock() {
            sent.push(msg.to.clone());
        }
        let behavior = self.behavior;
        Box::pin(async move {
            match behavior {
                Behavior::Accept => Ok(SendOutcome {
                    provider_message_id: "pid-test".to_string(),
                    status_code: Some(200),
                    headers: BTreeMap::new(),
                    body: None,
                    truncated: false,
                }),
                Behavior::OptOut => Err(AdapterError::Permanent {
                    reason: "21610".to_string(),
                    opt_out: true,
                }),
            }
        })
    }
}

struct UnusedAdapter;

impl ChannelAdapter for UnusedAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        Box::pin(async { Err(AdapterError::Config("unused".to_string())) })
    }
}

fn config() -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7; 32],
        pii_hash_key: vec![9; 32],
        kdl_dsn: None,
        export_dir: std::env::temp_dir().to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

async fn seed_settings(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
         '{\"start\":\"00:00\",\"end\":\"00:00\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_send(
    pool: &sqlx::PgPool,
    user: &str,
    channel: &str,
    address: Option<&str>,
    profile_hash: Option<&[u8]>,
    ledger_hash: Option<&[u8]>,
) -> Result<(String, Uuid), Box<dyn std::error::Error>> {
    let attrs = match (channel, address) {
        ("email", Some(addr)) => json!({"email": addr}),
        ("sms", Some(addr)) => json!({"phone": addr}),
        _ => json!({}),
    };
    let (email_hash, phone_hash) = if channel == "email" {
        (profile_hash, None)
    } else {
        (None, profile_hash)
    };
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes, email_hash, phone_hash) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes, \
         email_hash = EXCLUDED.email_hash, phone_hash = EXCLUDED.phone_hash",
    )
    .bind(user)
    .bind(&attrs)
    .bind(email_hash)
    .bind(phone_hash)
    .execute(pool)
    .await?;
    let subject = (channel == "email").then_some("Hello");
    let template_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, $2, $3, 'Body for {{ profile.user_id }}') RETURNING template_id",
    )
    .bind(format!("tpl_{user}_{}", Uuid::now_v7()))
    .bind(channel)
    .bind(subject)
    .fetch_one(pool)
    .await?;
    let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
    let job_id = Uuid::now_v7();
    let provider = if channel == "email" { "ses" } else { "twilio" };
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, template_id, \
          recipient_hash, provider, status, metadata) \
         VALUES ($1, $2, $3, 'api', $4, $5, $6, $7, 'queued', \n         '{\"purpose\":\"transactional\"}'::jsonb)",
    )
    .bind(&message_id)
    .bind(user)
    .bind(channel)
    .bind(format!("idem-{message_id}"))
    .bind(template_id)
    .bind(ledger_hash)
    .bind(provider)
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

async fn suppress(
    pool: &sqlx::PgPool,
    channel: &str,
    hash: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, source) \
         VALUES ($1, $2, 'manual', 'api')",
    )
    .bind(channel)
    .bind(hash)
    .execute(pool)
    .await?;
    Ok(())
}

async fn assert_blocked(
    pool: &sqlx::PgPool,
    message_id: &str,
    job_id: Uuid,
    adapter: &RecordingAdapter,
) -> TestResult {
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 0);
    let (status, reason): (String, Option<String>) = sqlx::query_as(
        "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
    )
    .bind(message_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(status, "suppressed");
    assert_eq!(reason.as_deref(), Some("suppressed"));
    let job_status: String = sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
        .bind(job_id)
        .fetch_one(pool)
        .await?;
    assert_eq!(job_status, "completed");
    Ok(())
}

#[tokio::test]
async fn dispatch_blocks_stale_hash_suppressed_recipient_and_allows_current() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        seed_settings(&db.pool).await?;
        let sms_unused = UnusedAdapter;

        // Stale ledger/profile hashes; the currently resolved email is suppressed.
        let email_adapter = RecordingAdapter::new(Behavior::Accept);
        let old_email = email_digest(&cfg, "old@example.com");
        let new_email = email_digest(&cfg, "new@example.com");
        let (message_id, job_id) = seed_send(
            &db.pool,
            "usr_stale",
            "email",
            Some("new@example.com"),
            Some(&old_email),
            Some(&old_email),
        )
        .await?;
        suppress(&db.pool, "email", &new_email).await?;
        tick_with_adapters(&db.pool, &cfg, &email_adapter, &sms_unused).await?;
        assert_blocked(&db.pool, &message_id, job_id, &email_adapter).await?;

        // Current profile hash is suppressed even if the resolved address differs.
        let profile_adapter = RecordingAdapter::new(Behavior::Accept);
        let suppressed_profile = email_digest(&cfg, "blocked@example.com");
        let (profile_message, profile_job) = seed_send(
            &db.pool,
            "usr_profile",
            "email",
            Some("allowed@example.com"),
            Some(&suppressed_profile),
            Some(&old_email),
        )
        .await?;
        suppress(&db.pool, "email", &suppressed_profile).await?;
        tick_with_adapters(&db.pool, &cfg, &profile_adapter, &sms_unused).await?;
        assert_blocked(&db.pool, &profile_message, profile_job, &profile_adapter).await?;

        // SMS suppression is keyed by canonical normalized phone digest.
        let sms_adapter = RecordingAdapter::new(Behavior::Accept);
        let old_phone = phone_digest(&cfg, "+15550100000");
        let canonical_phone = phone_digest(&cfg, "+15550109999");
        let (sms_message, sms_job) = seed_send(
            &db.pool,
            "usr_sms_stale",
            "sms",
            Some("+1 (555) 010-9999"),
            Some(&old_phone),
            Some(&old_phone),
        )
        .await?;
        suppress(&db.pool, "sms", &canonical_phone).await?;
        tick_with_adapters(&db.pool, &cfg, &sms_unused, &sms_adapter).await?;
        assert_blocked(&db.pool, &sms_message, sms_job, &sms_adapter).await?;

        // Existing ledger-hash suppression is retained even when the profile changed.
        let ledger_adapter = RecordingAdapter::new(Behavior::Accept);
        let (ledger_message, ledger_job) = seed_send(
            &db.pool,
            "usr_ledger",
            "email",
            Some("fresh@example.com"),
            Some(&email_digest(&cfg, "fresh@example.com")),
            Some(&suppressed_profile),
        )
        .await?;
        tick_with_adapters(&db.pool, &cfg, &ledger_adapter, &sms_unused).await?;
        assert_blocked(&db.pool, &ledger_message, ledger_job, &ledger_adapter).await?;

        // Allowed address dispatches and refreshes ledger hash to canonical actual.
        let allowed_adapter = RecordingAdapter::new(Behavior::Accept);
        let allowed_hash = email_digest(&cfg, "ok@example.com");
        let (allowed_message, allowed_job) = seed_send(
            &db.pool,
            "usr_allowed",
            "email",
            Some("ok@example.com"),
            Some(&allowed_hash),
            Some(&old_email),
        )
        .await?;
        tick_with_adapters(&db.pool, &cfg, &allowed_adapter, &sms_unused).await?;
        assert_eq!(allowed_adapter.calls.load(Ordering::SeqCst), 1);
        assert_eq!(allowed_adapter.sent(), vec!["ok@example.com".to_string()]);
        let (status, stored_hash): (String, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT status, recipient_hash FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&allowed_message)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "accepted");
        assert_eq!(stored_hash, Some(allowed_hash));
        let job_status: String =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
                .bind(allowed_job)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(job_status, "completed");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn opt_out_suppresses_actual_normalized_sms_hash() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        seed_settings(&db.pool).await?;
        let sms_adapter = RecordingAdapter::new(Behavior::OptOut);
        let old_phone = phone_digest(&cfg, "+15550100000");
        let canonical_phone = phone_digest(&cfg, "+1 (555) 010-9999");
        let (message_id, job_id) = seed_send(
            &db.pool,
            "usr_optout",
            "sms",
            Some("+1 (555) 010-9999"),
            Some(&old_phone),
            Some(&old_phone),
        )
        .await?;
        tick_with_adapters(&db.pool, &cfg, &UnusedAdapter, &sms_adapter).await?;
        assert_eq!(sms_adapter.calls.load(Ordering::SeqCst), 1);
        assert_eq!(sms_adapter.sent(), vec!["+15550109999".to_string()]);
        let (status, reason, stored_hash): (String, Option<String>, Option<Vec<u8>>) =
            sqlx::query_as(
                "SELECT status, status_reason, recipient_hash \
                 FROM delivery.send_ledger WHERE message_id=$1",
            )
            .bind(&message_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(status, "failed");
        assert_eq!(reason.as_deref(), Some("21610"));
        assert_eq!(stored_hash, Some(canonical_phone.clone()));
        let (sup_hash, sup_reason, sup_source, meta): (Vec<u8>, String, String, Value) =
            sqlx::query_as(
                "SELECT recipient_hash, reason, source, metadata FROM delivery.suppressions \
                 WHERE channel='sms'",
            )
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(sup_hash, canonical_phone);
        assert_eq!(sup_reason, "twilio_opt_out");
        assert_eq!(sup_source, "provider");
        assert!(!meta.to_string().contains("555"));
        let job_status: String =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
                .bind(job_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(job_status, "completed");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

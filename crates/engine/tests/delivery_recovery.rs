#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use open_engage_contracts::Config;
use open_engage_engine::delivery::{
    tick_with_adapters, AdapterError, ChannelAdapter, OutboundMessage, SendOutcome,
};
use open_engage_storage::delivery as store;
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct AmbiguousAdapter {
    calls: Arc<AtomicUsize>,
}

impl ChannelAdapter for AmbiguousAdapter {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(AdapterError::Ambiguous("lost acknowledgement".to_string())) })
    }
}

struct UnusedSms;

impl ChannelAdapter for UnusedSms {
    fn send<'a>(
        &'a self,
        _msg: &'a OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<SendOutcome, AdapterError>> + Send + 'a>> {
        Box::pin(async { Err(AdapterError::Config("sms not used".to_string())) })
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

async fn seed_send(
    pool: &sqlx::PgPool,
    user_suffix: &str,
) -> Result<(String, Uuid), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
         '{\"start\":\"00:00\",\"end\":\"00:00\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(pool)
    .await?;
    let user = format!("usr_{user_suffix}");
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(&user)
    .bind(json!({"email": format!("{user_suffix}@example.com")}))
    .execute(pool)
    .await?;
    let template_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, 'email', 'Hello', 'Body for {{ profile.user_id }}') RETURNING template_id",
    )
    .bind(format!("tpl_{user_suffix}_{}", Uuid::now_v7()))
    .fetch_one(pool)
    .await?;
    let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
    let job_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, template_id, provider, status, metadata) \
         VALUES ($1, $2, 'email', 'api', $3, $4, 'ses', 'queued', \n         '{\"purpose\":\"transactional\"}'::jsonb)",
    )
    .bind(&message_id)
    .bind(&user)
    .bind(format!("idem-{message_id}"))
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

#[tokio::test]
async fn ambiguous_dispatch_is_never_resent_and_stale_rows_are_visible() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = AmbiguousAdapter {
            calls: calls.clone(),
        };

        // 1) Ambiguous provider outcome, then expired lease and job retry.
        let (message_id, job_id) = seed_send(&db.pool, "ambiguous").await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let (status, reason, metadata): (String, Option<String>, serde_json::Value) =
            sqlx::query_as(
                "SELECT status, status_reason, metadata FROM delivery.send_ledger WHERE message_id=$1",
            )
            .bind(&message_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(status, "sending");
        assert_eq!(reason.as_deref(), Some("provider_unavailable"));
        assert_eq!(metadata["ambiguous"], true);

        sqlx::query(
            "UPDATE delivery.send_ledger SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE message_id=$1",
        )
        .bind(&message_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE delivery.jobs SET status='pending', due_at=clock_timestamp() WHERE job_id=$1",
        )
        .bind(job_id)
        .execute(&db.pool)
        .await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "must not resend ambiguous send");
        let (status, reason): (String, Option<String>) = sqlx::query_as(
            "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "failed");
        assert_eq!(reason.as_deref(), Some("ambiguous_unresolved"));

        // 2) Crash after claim leaves `sending` without an ambiguous flag.
        let (crash_id, crash_job) = seed_send(&db.pool, "crashed").await?;
        sqlx::query(
            "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second', status_reason=NULL \
             WHERE message_id=$1",
        )
        .bind(&crash_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE delivery.jobs SET status='pending', due_at=clock_timestamp() WHERE job_id=$1",
        )
        .bind(crash_job)
        .execute(&db.pool)
        .await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "crashed send must not resend");
        let (status, reason): (String, Option<String>) = sqlx::query_as(
            "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&crash_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "failed");
        assert_eq!(reason.as_deref(), Some("ambiguous_unresolved"));

        // 3) Reconciler terminals rows without a live job retry.
        let (orphan, _) = seed_send(&db.pool, "orphan").await?;
        sqlx::query("DELETE FROM delivery.jobs WHERE payload->>'message_id'=$1")
            .bind(&orphan)
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second' WHERE message_id=$1",
        )
        .bind(&orphan)
        .execute(&db.pool)
        .await?;
        let (with_provider, _) = seed_send(&db.pool, "provider").await?;
        sqlx::query("DELETE FROM delivery.jobs WHERE payload->>'message_id'=$1")
            .bind(&with_provider)
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second', provider_message_id='pid-1' \
             WHERE message_id=$1",
        )
        .bind(&with_provider)
        .execute(&db.pool)
        .await?;
        store::reconcile_stale_sending(&db.pool).await?;
        let orphan_row: (String, Option<String>, serde_json::Value) = sqlx::query_as(
            "SELECT status, status_reason, metadata FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&orphan)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(orphan_row.0, "failed");
        assert_eq!(orphan_row.1.as_deref(), Some("ambiguous_unresolved"));
        assert_eq!(orphan_row.2["manual_review_required"], true);
        let provider_status: String = sqlx::query_scalar(
            "SELECT status FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&with_provider)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(provider_status, "reconciled");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

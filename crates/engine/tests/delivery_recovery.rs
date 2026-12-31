use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use open_engage_contracts::Config;
use open_engage_engine::delivery::{recipient_hash_for, tick_with_adapters};
use open_engage_storage::delivery as store;
use open_engage_testkit::TestDb;
use serde_json::json;
use tokio::sync::Notify;
use uuid::Uuid;

#[path = "delivery_recovery/adapters.rs"]
mod adapters;

use adapters::{
    AcceptAdapter, AmbiguousAdapter, BlockingRetryAdapter, ObserveAccept, RetryThenAccept,
    UnusedSms,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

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
    seed_send_for(pool, &format!("usr_{user_suffix}"), user_suffix).await
}

async fn seed_send_for(
    pool: &sqlx::PgPool,
    user: &str,
    label: &str,
) -> Result<(String, Uuid), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
         '{\"start\":\"00:00\",\"end\":\"00:00\"}'::jsonb) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(json!({"email": format!("{label}@example.com")}))
    .execute(pool)
    .await?;
    let template_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, 'email', 'Hello', 'Body for {{ profile.user_id }}') RETURNING template_id",
    )
    .bind(format!("tpl_{label}_{}", Uuid::now_v7()))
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
    .bind(user)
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

async fn seed_inflight(
    pool: &sqlx::PgPool,
    user_suffix: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let (message_id, job_id) = seed_send(pool, user_suffix).await?;
    sqlx::query("DELETE FROM delivery.jobs WHERE job_id=$1")
        .bind(job_id)
        .execute(pool)
        .await?;
    sqlx::query(
        "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
         lease_until=clock_timestamp()+interval '1 hour' WHERE message_id=$1",
    )
    .bind(&message_id)
    .execute(pool)
    .await?;
    Ok(message_id)
}

async fn make_retry_due(
    pool: &sqlx::PgPool,
    message_id: &str,
    job_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE delivery.send_ledger SET lease_until=clock_timestamp()-interval '1 second' \
         WHERE message_id=$1",
    )
    .bind(message_id)
    .execute(pool)
    .await?;
    sqlx::query(
        "UPDATE delivery.jobs SET status='pending', lease_id=NULL, lease_until=NULL, \
         due_at=clock_timestamp() WHERE job_id=$1",
    )
    .bind(job_id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_deferred_retry(
    pool: &sqlx::PgPool,
    user: &str,
    label: &str,
    policy_reason: &str,
) -> Result<(String, Uuid), Box<dyn std::error::Error>> {
    let (message_id, job_id) = seed_send_for(pool, user, label).await?;
    sqlx::query(
        "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
         lease_until=clock_timestamp()-interval '1 second', \
         status_reason='provider_rate_limited', provider_message_id=NULL, \
         sent_at=clock_timestamp()-interval '10 seconds', \
         metadata=metadata || jsonb_build_object('policy_reason',$2::text) \
         WHERE message_id=$1",
    )
    .bind(&message_id)
    .bind(policy_reason)
    .execute(pool)
    .await?;
    Ok((message_id, job_id))
}

async fn set_setting(
    pool: &sqlx::PgPool,
    key: &str,
    value: &serde_json::Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO app.settings (key, value) VALUES ($1, $2) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(key)
    .bind(value)
    .execute(pool)
    .await?;
    Ok(())
}

async fn counter_value(pool: &sqlx::PgPool, key: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT COALESCE(SUM(value),0)::bigint FROM app.usage_counters WHERE counter_key=$1",
    )
    .bind(key)
    .fetch_one(pool)
    .await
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_claims_respect_user_cap_and_charge_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let user = "usr_cap_race";
        set_setting(
            &db.pool,
            "delivery.caps.global",
            &json!({"max": 1, "window": "PT1H"}),
        )
        .await?;
        for i in 0..8 {
            seed_send_for(&db.pool, user, &format!("cap_race_{i}")).await?;
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = Arc::new(AcceptAdapter {
            calls: calls.clone(),
        });
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let pool = db.pool.clone();
            let cfg = cfg.clone();
            let adapter = adapter.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                tick_with_adapters(&pool, &cfg, adapter.as_ref(), &UnusedSms).await
            }));
        }
        for handle in handles {
            handle.await??;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "cap must admit one send");
        let accepted: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.send_ledger WHERE user_id=$1 AND status='accepted'",
        )
        .bind(user)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(accepted, 1);
        assert_eq!(
            counter_value(&db.pool, &format!("send.user.{user}.global.1h")).await?,
            1
        );
        assert_eq!(
            counter_value(&db.pool, &format!("send.user.{user}.email")).await?,
            1
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn channel_limit_decisions_serialize_on_limit_row() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        seed_send(&db.pool, "limit_lock").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = Arc::new(AcceptAdapter {
            calls: calls.clone(),
        });
        let mut holder = db.pool.begin().await?;
        sqlx::query("SELECT 1 FROM delivery.channel_limits WHERE channel='email' FOR UPDATE")
            .execute(&mut *holder)
            .await?;
        let pool = db.pool.clone();
        let cfg = cfg.clone();
        let adapter_for_tick = adapter.clone();
        let handle = tokio::spawn(async move {
            tick_with_adapters(&pool, &cfg, adapter_for_tick.as_ref(), &UnusedSms).await
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "gate must wait for the configured channel limit row"
        );
        holder.commit().await?;
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .map_err(|_| std::io::Error::other("tick timeout"))???;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn channel_limit_hold_has_accurate_reason_and_does_not_charge_cap() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        sqlx::query(
            "UPDATE delivery.channel_limits SET rate_per_second=1000, concurrency=1 \
             WHERE channel='email'",
        )
        .execute(&db.pool)
        .await?;
        seed_inflight(&db.pool, "limit_blocker").await?;
        let user = "usr_limit_holder";
        let (message_id, job_id) = seed_send_for(&db.pool, user, "limit_holder").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = AcceptAdapter {
            calls: calls.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let (status, reason, metadata): (String, Option<String>, serde_json::Value) =
            sqlx::query_as(
                "SELECT status, status_reason, metadata FROM delivery.send_ledger \
                 WHERE message_id=$1",
            )
            .bind(&message_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(status, "queued");
        assert_eq!(reason.as_deref(), Some("channel_limit"));
        assert_eq!(metadata["policy_reason"], "channel_limit");
        assert_eq!(
            counter_value(&db.pool, &format!("send.user.{user}.global.1h")).await?,
            0
        );
        let (job_status, due_future): (String, bool) = sqlx::query_as(
            "SELECT status, due_at > clock_timestamp() FROM delivery.jobs WHERE job_id=$1",
        )
        .bind(job_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_status, "pending");
        assert!(due_future);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn deferred_rate_limit_retries_do_not_block_each_other() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        sqlx::query(
            "UPDATE delivery.channel_limits SET rate_per_second=1000, concurrency=1 \
             WHERE channel='email'",
        )
        .execute(&db.pool)
        .await?;
        let user = "usr_deferred_pair";
        let (first, _) =
            seed_deferred_retry(&db.pool, user, "deferred_one", "channel_limit").await?;
        let (second, _) =
            seed_deferred_retry(&db.pool, user, "deferred_two", "quiet_hours").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = AcceptAdapter {
            calls: calls.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "deferred rows must not block each other"
        );
        for message_id in [&first, &second] {
            let status: String =
                sqlx::query_scalar("SELECT status FROM delivery.send_ledger WHERE message_id=$1")
                    .bind(message_id)
                    .fetch_one(&db.pool)
                    .await?;
            assert_eq!(status, "accepted");
        }
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn channel_limit_job_reason_and_fresh_admission_clear_stale_policy_state() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        sqlx::query(
            "UPDATE delivery.channel_limits SET rate_per_second=1000, concurrency=1 \
             WHERE channel='email'",
        )
        .execute(&db.pool)
        .await?;
        let blocker = seed_inflight(&db.pool, "reason_blocker").await?;
        let user = "usr_hold_reason";
        let (message_id, job_id) = seed_send_for(&db.pool, user, "hold_reason").await?;
        let held_calls = Arc::new(AtomicUsize::new(0));
        let held = AcceptAdapter {
            calls: held_calls.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &held, &UnusedSms).await?;
        assert_eq!(held_calls.load(Ordering::SeqCst), 0);
        let (status, reason, metadata, last_error): (
            String,
            Option<String>,
            serde_json::Value,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT l.status, l.status_reason, l.metadata, j.last_error \
             FROM delivery.send_ledger l JOIN delivery.jobs j \
               ON j.payload->>'message_id' = l.message_id \
             WHERE l.message_id=$1 AND j.job_id=$2",
        )
        .bind(&message_id)
        .bind(job_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "queued");
        assert_eq!(reason.as_deref(), Some("channel_limit"));
        assert_eq!(metadata["policy_reason"], "channel_limit");
        assert_eq!(last_error.as_deref(), Some("channel_limit"));

        sqlx::query(
            "UPDATE delivery.send_ledger SET status='accepted', accepted_at=clock_timestamp(), \
             lease_id=NULL, lease_until=NULL WHERE message_id=$1",
        )
        .bind(&blocker)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE delivery.send_ledger \
             SET scheduled_at=clock_timestamp()-interval '1 second' WHERE message_id=$1",
        )
        .bind(&message_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE delivery.jobs SET status='pending', lease_id=NULL, lease_until=NULL, \
             due_at=clock_timestamp() WHERE job_id=$1",
        )
        .bind(job_id)
        .execute(&db.pool)
        .await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let adapter = ObserveAccept {
            calls: calls.clone(),
            pool: db.pool.clone(),
            observed: observed.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_slice(),
            &[(None, false)]
        );
        let (status, reason, has_policy): (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status, status_reason, metadata ? 'policy_reason' \
             FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "accepted");
        assert_eq!(reason, None);
        assert!(!has_policy);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn retry_rechecks_channel_capacity_without_self_block_or_second_charge() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        sqlx::query(
            "UPDATE delivery.channel_limits SET rate_per_second=1000, concurrency=1 \
             WHERE channel='email'",
        )
        .execute(&db.pool)
        .await?;
        let user = "usr_retry_capacity";
        let (message_id, job_id) = seed_send_for(&db.pool, user, "retry_capacity").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let adapter = RetryThenAccept {
            calls: calls.clone(),
            pool: db.pool.clone(),
            observed_reason: observed.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let (status, reason, provider_id): (String, Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT status, status_reason, provider_message_id FROM delivery.send_ledger \
                 WHERE message_id=$1",
            )
            .bind(&message_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(status, "sending");
        assert_eq!(reason.as_deref(), Some("provider_rate_limited"));
        assert_eq!(provider_id, None);
        let blocker = seed_inflight(&db.pool, "retry_blocker").await?;
        make_retry_due(&db.pool, &message_id, job_id).await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "capacity must defer retry");
        let (status, reason, metadata): (String, Option<String>, serde_json::Value) =
            sqlx::query_as(
                "SELECT status, status_reason, metadata FROM delivery.send_ledger \
                 WHERE message_id=$1",
            )
            .bind(&message_id)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(status, "sending");
        assert_eq!(reason.as_deref(), Some("provider_rate_limited"));
        assert_eq!(metadata["policy_reason"], "channel_limit");
        let (job_status, job_future): (String, bool) = sqlx::query_as(
            "SELECT status, due_at > clock_timestamp() FROM delivery.jobs WHERE job_id=$1",
        )
        .bind(job_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_status, "pending");
        assert!(job_future);
        sqlx::query(
            "UPDATE delivery.send_ledger SET status='accepted', accepted_at=clock_timestamp(), \
             lease_id=NULL, lease_until=NULL WHERE message_id=$1",
        )
        .bind(&blocker)
        .execute(&db.pool)
        .await?;
        make_retry_due(&db.pool, &message_id, job_id).await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_slice(),
            &[None]
        );
        let status: String =
            sqlx::query_scalar("SELECT status FROM delivery.send_ledger WHERE message_id=$1")
                .bind(&message_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(status, "accepted");
        assert_eq!(
            counter_value(&db.pool, &format!("send.user.{user}.global.1h")).await?,
            1
        );
        assert_eq!(
            counter_value(&db.pool, &format!("send.user.{user}.email")).await?,
            1
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn retry_reevaluates_quiet_hours_and_stays_deferred_until_due() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let user = "usr_retry_quiet";
        let (message_id, job_id) = seed_send_for(&db.pool, user, "retry_quiet").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let adapter = RetryThenAccept {
            calls: calls.clone(),
            pool: db.pool.clone(),
            observed_reason: observed.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        sqlx::query(
            "INSERT INTO app.settings (key, value) VALUES ('delivery.quiet_hours', \
             jsonb_build_object( \
               'start', to_char((clock_timestamp() AT TIME ZONE 'UTC') - interval '1 hour', 'HH24:MI'), \
               'end', to_char((clock_timestamp() AT TIME ZONE 'UTC') + interval '1 hour', 'HH24:MI'), \
               'timezone', 'UTC', 'jitter_seconds', 0)) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .execute(&db.pool)
        .await?;
        make_retry_due(&db.pool, &message_id, job_id).await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "quiet hours must defer retry");
        let (status, reason, provider_id, metadata): (
            String,
            Option<String>,
            Option<String>,
            serde_json::Value,
        ) = sqlx::query_as(
            "SELECT status, status_reason, provider_message_id, metadata \
             FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "sending");
        assert_eq!(reason.as_deref(), Some("provider_rate_limited"));
        assert_eq!(provider_id, None);
        assert_eq!(metadata["policy_reason"], "quiet_hours");
        let (job_status, due_future): (String, bool) = sqlx::query_as(
            "SELECT status, due_at > clock_timestamp() FROM delivery.jobs WHERE job_id=$1",
        )
        .bind(job_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(job_status, "pending");
        assert!(due_future);
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "job must not run early");
        set_setting(
            &db.pool,
            "delivery.quiet_hours",
            &json!({"start": "00:00", "end": "00:00"}),
        )
        .await?;
        make_retry_due(&db.pool, &message_id, job_id).await?;
        tick_with_adapters(&db.pool, &cfg, &adapter, &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_slice(),
            &[None]
        );
        let status: String = sqlx::query_scalar(
            "SELECT status FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "accepted");
        assert_eq!(
            counter_value(&db.pool, &format!("send.user.{user}.global.1h")).await?,
            1
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn retry_rechecks_revocation_suppression_and_erasure() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        for (suffix, expected) in [
            ("retry_suppressed", "suppressed"),
            ("retry_consent", "consent_required"),
            ("retry_erased", "user_erased"),
        ] {
            let user = format!("usr_{suffix}");
            let (message_id, job_id) = seed_send(&db.pool, suffix).await?;
            let calls = Arc::new(AtomicUsize::new(0));
            let setup = RetryThenAccept {
                calls: calls.clone(),
                pool: db.pool.clone(),
                observed_reason: Arc::new(Mutex::new(Vec::new())),
            };
            tick_with_adapters(&db.pool, &cfg, &setup, &UnusedSms).await?;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            match suffix {
                "retry_suppressed" => {
                    let hash = recipient_hash_for(&cfg, "email", &user, None, None);
                    sqlx::query(
                        "INSERT INTO delivery.suppressions \
                         (channel, recipient_hash, reason, source) VALUES ('email',$1,'manual','api')",
                    )
                    .bind(hash)
                    .execute(&db.pool)
                    .await?;
                }
                "retry_consent" => {
                    sqlx::query(
                        "INSERT INTO identity.consents \
                         (user_id, channel, purpose, status, source, occurred_at) \
                         VALUES ($1, 'email', 'transactional', 'revoked', 'api', clock_timestamp())",
                    )
                    .bind(&user)
                    .execute(&db.pool)
                    .await?;
                }
                _ => {
                    sqlx::query(
                        "UPDATE identity.profiles SET status='erased', erased_at=clock_timestamp() \
                         WHERE user_id=$1",
                    )
                    .bind(&user)
                    .execute(&db.pool)
                    .await?;
                }
            }
            make_retry_due(&db.pool, &message_id, job_id).await?;
            let blocked_calls = Arc::new(AtomicUsize::new(0));
            let blocked = AcceptAdapter {
                calls: blocked_calls.clone(),
            };
            tick_with_adapters(&db.pool, &cfg, &blocked, &UnusedSms).await?;
            assert_eq!(
                blocked_calls.load(Ordering::SeqCst),
                0,
                "{suffix} must not call provider"
            );
            let (status, reason): (String, Option<String>) = sqlx::query_as(
                "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
            )
            .bind(&message_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(status, "suppressed");
            assert_eq!(reason.as_deref(), Some(expected));
        }
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn admitted_retry_clears_permission_atomically_and_crash_is_not_resent() -> TestResult {
    let db = TestDb::fresh().await?;
    let cfg = config();
    let result: TestResult = async {
        let (message_id, job_id) = seed_send(&db.pool, "retry_crash").await?;
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let adapter = Arc::new(BlockingRetryAdapter {
            calls: calls.clone(),
            entered: entered.clone(),
        });
        tick_with_adapters(&db.pool, &cfg, adapter.as_ref(), &UnusedSms).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        make_retry_due(&db.pool, &message_id, job_id).await?;
        let pool = db.pool.clone();
        let cfg_for_task = cfg.clone();
        let adapter_for_task = adapter.clone();
        let handle = tokio::spawn(async move {
            tick_with_adapters(&pool, &cfg_for_task, adapter_for_task.as_ref(), &UnusedSms).await
        });
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .map_err(|_| std::io::Error::other("retry did not reach provider"))?;
        handle.abort();
        let _ = handle.await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let (status, reason, provider_id, lease_future): (
            String,
            Option<String>,
            Option<String>,
            bool,
        ) = sqlx::query_as(
            "SELECT status, status_reason, provider_message_id, \
             lease_until > clock_timestamp() FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "sending");
        assert_eq!(reason, None, "retry permission must be cleared atomically");
        assert_eq!(provider_id, None);
        assert!(lease_future);
        make_retry_due(&db.pool, &message_id, job_id).await?;
        let recovery_calls = Arc::new(AtomicUsize::new(0));
        let recovery = AcceptAdapter {
            calls: recovery_calls.clone(),
        };
        tick_with_adapters(&db.pool, &cfg, &recovery, &UnusedSms).await?;
        assert_eq!(
            recovery_calls.load(Ordering::SeqCst),
            0,
            "crashed admitted retry must not blindly resend"
        );
        let (status, reason): (String, Option<String>) = sqlx::query_as(
            "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(status, "failed");
        assert_eq!(reason.as_deref(), Some("ambiguous_unresolved"));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

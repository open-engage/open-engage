#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Focused storage API tests for the CORE-004 SQL drain (helpers moved out of
//! apps/openengage and crates/engine).
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test sql_drain_storage -- --test-threads=1

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use open_engage_storage::{
    accounts, advisory, channels, delivery, idempotency, identity, imports, ingestion, journeys,
    segments, workflows, StorageError,
};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn msg_id(n: u64) -> String {
    format!("{n:064x}")
}

#[tokio::test]
async fn advisory_isolation_idempotency_and_ingestion_helpers() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        let mut lock_conn = pool.acquire().await?;
        let mut probe_conn = pool.acquire().await?;

        // Session lock blocks a concurrent exclusive lock; unlock releases it.
        advisory::session_lock(&mut lock_conn, "drain:session").await?;
        let held: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
                .bind("drain:session")
                .fetch_one(&mut *probe_conn)
                .await?;
        assert!(!held, "session_lock must hold the exclusive advisory lock");
        advisory::session_unlock(&mut lock_conn, "drain:session").await?;
        let acquired: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
                .bind("drain:session")
                .fetch_one(&mut *probe_conn)
                .await?;
        assert!(acquired, "session_unlock must release the lock");
        advisory::session_unlock(&mut probe_conn, "drain:session").await?;

        // Shared locks coexist with each other and block an exclusive lock.
        advisory::shared_session_lock(&mut lock_conn, "drain:shared").await?;
        advisory::shared_session_lock(&mut probe_conn, "drain:shared").await?;
        let mut third_conn = pool.acquire().await?;
        let blocked: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
                .bind("drain:shared")
                .fetch_one(&mut *third_conn)
                .await?;
        assert!(!blocked, "shared session locks must block exclusive locks");
        advisory::shared_session_unlock(&mut lock_conn, "drain:shared").await?;
        advisory::shared_session_unlock(&mut probe_conn, "drain:shared").await?;
        let acquired: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, 0))")
                .bind("drain:shared")
                .fetch_one(&mut *third_conn)
                .await?;
        assert!(acquired);
        advisory::session_unlock(&mut third_conn, "drain:shared").await?;

        // Transaction lock lives until commit.
        let mut tx = pool.begin().await?;
        advisory::xact_lock(&mut tx, "drain:xact").await?;
        let blocked: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))")
                .bind("drain:xact")
                .fetch_one(&mut *probe_conn)
                .await?;
        assert!(!blocked, "xact_lock must hold until transaction end");
        tx.commit().await?;
        let free: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))")
                .bind("drain:xact")
                .fetch_one(&mut *probe_conn)
                .await?;
        assert!(free);

        // Repeatable read is applied to the started transaction.
        let mut tx = pool.begin().await?;
        open_engage_storage::set_transaction_repeatable_read(&mut tx).await?;
        let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(isolation, "repeatable read");
        tx.rollback().await?;

        // Idempotency: live rows replay, expired rows are hidden and replaced.
        let hash_a = "a".repeat(64);
        let hash_b = "b".repeat(64);
        let key = "drain-idem-key";
        assert!(idempotency::get_live(pool, key).await?.is_none());
        idempotency::store(pool, key, "POST", "/v1/things", &hash_a, 201, b"first").await?;
        let live = idempotency::get_live(pool, key)
            .await?
            .ok_or("stored idempotency row must be live")?;
        assert_eq!(
            live,
            (
                "POST".to_string(),
                "/v1/things".to_string(),
                hash_a.clone(),
                201,
                Some(b"first".to_vec())
            )
        );
        // A live key is not overwritten by a conflicting store.
        idempotency::store(pool, key, "PUT", "/v1/other", &hash_b, 500, b"second").await?;
        let still_live = idempotency::get_live(pool, key)
            .await?
            .ok_or("live idempotency row must remain")?;
        assert_eq!(still_live.3, 201);
        assert_eq!(still_live.4, Some(b"first".to_vec()));
        // Expired rows are invisible and replaced on the next store.
        sqlx::query(
            "UPDATE app.idempotency_keys SET expires_at = statement_timestamp() - interval '1 minute' \
             WHERE key = $1",
        )
        .bind(key)
        .execute(pool)
        .await?;
        assert!(idempotency::get_live(pool, key).await?.is_none());
        idempotency::store(pool, key, "PUT", "/v1/other", &hash_b, 500, b"second").await?;
        let replaced = idempotency::get_live(pool, key)
            .await?
            .ok_or("expired idempotency row must be replaced")?;
        assert_eq!(replaced.0, "PUT");
        assert_eq!(replaced.3, 500);
        assert_eq!(replaced.4, Some(b"second".to_vec()));

        // Ingestion savepoints: validate identifiers, rollback, release, timeouts.
        let mut tx = pool.begin().await?;
        ingestion::set_tx_timeouts(&mut tx).await;
        let statement_timeout: String = sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(statement_timeout, "5s");
        let invalid = ingestion::savepoint(&mut tx, "bad;name").await;
        assert!(matches!(invalid, Err(StorageError::Invalid(_))));
        let invalid = ingestion::rollback_savepoint(&mut tx, "bad name").await;
        assert!(matches!(invalid, Err(StorageError::Invalid(_))));
        let invalid = ingestion::release_savepoint(&mut tx, "").await;
        assert!(matches!(invalid, Err(StorageError::Invalid(_))));
        sqlx::query("CREATE TEMP TABLE drain_sp_probe (v integer)")
            .execute(&mut *tx)
            .await?;
        ingestion::savepoint(&mut tx, "sp_rollback").await?;
        sqlx::query("INSERT INTO drain_sp_probe VALUES (1)")
            .execute(&mut *tx)
            .await?;
        ingestion::rollback_savepoint(&mut tx, "sp_rollback").await?;
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM drain_sp_probe")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(count, 0);
        ingestion::savepoint(&mut tx, "sp_release").await?;
        ingestion::release_savepoint(&mut tx, "sp_release").await?;
        tx.rollback().await?;
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn accounts_templates_outbox_imports_identity_and_workflow_helpers() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;

        // API key auth lookup and debounced last_used_at touch.
        let key_hash = "a".repeat(64);
        let api_key_id: Uuid = sqlx::query_scalar(
            "INSERT INTO app.api_keys (name, key_prefix, key_hash, scopes, status) \
             VALUES ('drain key', 'oe_drain', $1, ARRAY['read','ingest:write'], 'active') \
             RETURNING api_key_id",
        )
        .bind(&key_hash)
        .fetch_one(pool)
        .await?;
        let record = accounts::api_key_by_hash(pool, &key_hash)
            .await?
            .ok_or("api key lookup must find inserted key")?;
        assert_eq!(record.api_key_id, api_key_id);
        assert_eq!(record.key_hash, key_hash);
        assert_eq!(record.scopes, vec!["read".to_string(), "ingest:write".to_string()]);
        assert_eq!(record.status, "active");
        assert!(record.created_by.is_none());
        assert!(record.expires_at.is_none());
        assert!(accounts::api_key_by_hash(pool, &"b".repeat(64)).await?.is_none());
        accounts::touch_api_key_last_used(pool, api_key_id).await?;
        let first_used: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT last_used_at FROM app.api_keys WHERE api_key_id = $1")
                .bind(api_key_id)
                .fetch_one(pool)
                .await?;
        assert!(first_used.is_some());
        accounts::touch_api_key_last_used(pool, api_key_id).await?;
        let second_used: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT last_used_at FROM app.api_keys WHERE api_key_id = $1")
                .bind(api_key_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(first_used, second_used, "touch must debounce within 60s");

        // Channel connections + template connection helpers.
        let connection_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.channel_connections \
               (channel, provider_key, name, credential_source) \
             VALUES ('email', 'env_smtp', 'env smtp', 'environment') RETURNING connection_id",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(channels::count_channel_connections(pool, "email").await?, 1);
        assert_eq!(channels::count_channel_connections(pool, "sms").await?, 0);
        let mut conn = pool.acquire().await?;
        assert_eq!(
            channels::legacy_environment_connection_id(&mut conn, "email", "env_smtp").await?,
            Some(connection_id)
        );
        assert!(
            channels::legacy_environment_connection_id(&mut conn, "email", "other")
                .await?
                .is_none()
        );
        let template_a: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.templates (name, channel, body) \
             VALUES ('drain-a', 'email', 'hello') RETURNING template_id",
        )
        .fetch_one(pool)
        .await?;
        let template_b: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.templates (name, channel, body) \
             VALUES ('drain-b', 'email', 'hello') RETURNING template_id",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(delivery::template_connection_id(pool, template_a).await?, None);
        delivery::set_template_connection(pool, template_a, connection_id).await?;
        assert_eq!(
            delivery::template_connection_id(pool, template_a).await?,
            Some(connection_id)
        );
        assert_eq!(
            delivery::template_connection_id(pool, Uuid::now_v7()).await?,
            None
        );
        let ids = delivery::template_connection_ids(pool, &[template_a, template_b, Uuid::now_v7()]).await?;
        assert_eq!(ids.len(), 1);
        assert_eq!(ids.get(&template_a), Some(&connection_id));
        assert!(delivery::template_connection_ids(pool, &[]).await?.is_empty());

        // Outbound live-replay lookup ignores failed replays.
        let destination_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.destinations \
               (name, endpoint_url, signing_secret_ciphertext, signing_secret_nonce) \
             VALUES ('drain-dest', 'https://example.test/hook', $1, $2) RETURNING destination_id",
        )
        .bind(vec![1u8; 12])
        .bind(vec![2u8; 12])
        .fetch_one(pool)
        .await?;
        let original_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.outbound_webhook_events (destination_id, event_type, dedupe_key) \
             VALUES ($1, 'profile.deleted', 'drain-orig') RETURNING webhook_event_id",
        )
        .bind(destination_id)
        .fetch_one(pool)
        .await?;
        let mut tx = pool.begin().await?;
        assert_eq!(delivery::live_replay_for(&mut tx, original_id).await?, None);
        let replay_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.outbound_webhook_events \
               (destination_id, event_type, dedupe_key, replay_of, status) \
             VALUES ($1, 'profile.deleted', 'drain-replay-1', $2, 'pending') RETURNING webhook_event_id",
        )
        .bind(destination_id)
        .bind(original_id)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.outbound_webhook_events \
               (destination_id, event_type, dedupe_key, replay_of, status) \
             VALUES ($1, 'profile.deleted', 'drain-replay-2', $2, 'failed')",
        )
        .bind(destination_id)
        .bind(original_id)
        .execute(&mut *tx)
        .await?;
        assert_eq!(
            delivery::live_replay_for(&mut tx, original_id).await?,
            Some(replay_id)
        );
        tx.commit().await?;

        // Import idempotency lookup.
        let import_id: Uuid = sqlx::query_scalar(
            "INSERT INTO app.import_jobs \
               (idempotency_key, source_type, dsl_version, mapping, mapping_sha256, \
                input_fingerprint, file_count, total_bytes) \
             VALUES ('drain-import-key', 'csv', 1, '{}'::jsonb, 'mapping-sha', 'fingerprint-1', 1, 10) \
             RETURNING import_id",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(
            imports::find_job_by_idempotency_key(pool, "drain-import-key").await?,
            Some((import_id, "fingerprint-1".to_string()))
        );
        assert_eq!(imports::find_job_by_idempotency_key(pool, "missing").await?, None);

        // Identity profile helpers (also through a transactional executor).
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes) \
             VALUES ('usr_tz', '{\"timezone\":\"Europe/Istanbul\"}'::jsonb)",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, status, erased_at) \
             VALUES ('usr_erased', 'erased', clock_timestamp())",
        )
        .execute(pool)
        .await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            identity::profile_timezone(&mut *tx, "usr_tz").await?,
            Some("Europe/Istanbul".to_string())
        );
        tx.commit().await?;
        assert_eq!(identity::profile_timezone(pool, "usr_missing").await?, None);
        assert!(!identity::profile_is_erased(pool, "usr_tz").await?);
        assert!(!identity::profile_is_erased(pool, "usr_missing").await?);
        assert!(identity::profile_is_erased(pool, "usr_erased").await?);

        // Unsubscribe consent uses the database clock and schema defaults.
        let db_before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(pool)
            .await?;
        let mut tx = pool.begin().await?;
        identity::insert_unsubscribe_consent(&mut tx, "usr_tz").await?;
        tx.commit().await?;
        let db_after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(pool)
            .await?;
        type ConsentRow = (String, String, Option<String>, Value, DateTime<Utc>);
        let (status, source, actor, evidence, occurred_at): ConsentRow = sqlx::query_as(
            "SELECT status, source, actor, evidence, occurred_at FROM identity.consents \
             WHERE user_id = 'usr_tz' ORDER BY occurred_at DESC, consent_id DESC LIMIT 1",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(status, "denied");
        assert_eq!(source, "system");
        assert_eq!(actor, None);
        assert_eq!(evidence, json!({}));
        assert!(occurred_at >= db_before && occurred_at <= db_after);
        assert_eq!(
            delivery::latest_consent(pool, "usr_tz", "email", "marketing").await?,
            Some("denied".to_string())
        );

        // Workflow engagement timestamps are first-write-wins per event type.
        let message_id = msg_id(100);
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider) \
             VALUES ($1, 'usr_tz', 'email', 'api', 'drain-engagement-1', 'smtp')",
        )
        .bind(&message_id)
        .execute(pool)
        .await?;
        let delivered_at = DateTime::from_timestamp(1_700_000_000, 0).ok_or("timestamp")?;
        let opened_at = delivered_at + Duration::seconds(10);
        let clicked_at = delivered_at + Duration::seconds(20);
        let later_open = delivered_at + Duration::seconds(30);
        workflows::record_engagement_timestamps(pool, &message_id, "delivered", delivered_at)
            .await?;
        workflows::record_engagement_timestamps(pool, &message_id, "opened", opened_at).await?;
        workflows::record_engagement_timestamps(pool, &message_id, "clicked", clicked_at).await?;
        workflows::record_engagement_timestamps(pool, &message_id, "opened", later_open).await?;
        type EngagementRow = (Option<DateTime<Utc>>, Option<DateTime<Utc>>, Option<DateTime<Utc>>);
        let (stored_open, stored_click, stored_delivered): EngagementRow = sqlx::query_as(
            "SELECT opened_at, clicked_at, delivered_at FROM delivery.send_ledger \
             WHERE message_id = $1",
        )
        .bind(&message_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(stored_open, Some(opened_at));
        assert_eq!(stored_click, Some(clicked_at));
        assert_eq!(stored_delivered, Some(delivered_at));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn journey_and_segment_helpers() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;

        // Journey run context + timezone conversion helpers.
        let definition = json!({
            "trigger": {"type": "api"},
            "entry_node_id": "end",
            "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
            "edges": []
        });
        let journey =
            journeys::create_journey(pool, "drain-journey", "never", definition, None).await?;
        journeys::activate_journey(pool, journey.journey_id, journey.version).await?;
        let context = json!({"trigger_type": "api", "nested": {"n": 1}});
        let run = journeys::create_run(
            pool,
            journey.journey_id,
            journey.version,
            "usr_run",
            1,
            "end",
            context.clone(),
        )
        .await?;
        assert_eq!(
            journeys::run_context(pool, run.run_id).await?,
            Some(context)
        );
        assert_eq!(journeys::run_context(pool, Uuid::now_v7()).await?, None);

        let local_utc = journeys::local_now(pool, "UTC").await?;
        let now = Utc::now().naive_utc();
        assert!((now - local_utc).num_seconds().abs() < 60);
        let candidate = NaiveDate::from_ymd_opt(2026, 1, 15)
            .ok_or("date")?
            .and_hms_opt(12, 0, 0)
            .ok_or("time")?;
        let occurrence = journeys::local_to_utc(pool, candidate, "Europe/Istanbul").await?;
        let expected = Utc
            .with_ymd_and_hms(2026, 1, 15, 9, 0, 0)
            .single()
            .ok_or("expected utc")?;
        assert_eq!(occurrence, expected);

        // Segment trigger state, membership count, claimed job ownership.
        let segment =
            segments::create_segment(pool, "drain-seg", None, "static", None, None).await?;
        assert_eq!(
            segments::segment_trigger_state(pool, segment.segment_id).await?,
            Some(("static".to_string(), "ready".to_string()))
        );
        assert_eq!(segments::count_members(pool, segment.segment_id).await?, 0);
        let mut tx = pool.begin().await?;
        sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             VALUES ($1, 'usr_member', 1, 'static_import')",
        )
        .bind(segment.segment_id)
        .execute(&mut *tx)
        .await?;
        assert_eq!(
            segments::count_members(&mut *tx, segment.segment_id).await?,
            1
        );
        tx.rollback().await?;
        sqlx::query("UPDATE segments.segment_defs SET status = 'deleted' WHERE segment_id = $1")
            .bind(segment.segment_id)
            .execute(pool)
            .await?;
        assert_eq!(
            segments::segment_trigger_state(pool, segment.segment_id).await?,
            None
        );

        let mut conn = pool.acquire().await?;
        let job_id = delivery::insert_job(
            &mut conn,
            "segment.snapshot",
            &json!({"segment_id": segment.segment_id}),
            None,
            5,
            None,
        )
        .await?
        .ok_or("job insert must return id")?;
        drop(conn);
        let lease_id = Uuid::now_v7();
        let claimed = segments::claim_jobs(pool, "segment.snapshot", lease_id, 5).await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].job_id, job_id);
        let claim = segments::JobClaim { job_id, lease_id };
        let mut tx = pool.begin().await?;
        assert!(segments::lock_claimed_job(&mut tx, claim).await?);
        let foreign_claim = segments::JobClaim {
            job_id,
            lease_id: Uuid::now_v7(),
        };
        assert!(!segments::lock_claimed_job(&mut tx, foreign_claim).await?);
        let result = json!({"segment_id": segment.segment_id.to_string(), "member_count": 0});
        assert!(segments::complete_claimed_job(&mut tx, claim, &result).await?);
        assert!(!segments::complete_claimed_job(&mut tx, claim, &result).await?);
        tx.commit().await?;
        let (status, stored_result): (String, Option<Value>) =
            sqlx::query_as("SELECT status, result FROM delivery.jobs WHERE job_id = $1")
                .bind(job_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(status, "completed");
        assert_eq!(stored_result, Some(result));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn dispatch_policy_ledger_and_erasure_helpers() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;

        // Dispatch eligibility state: profiles, erasure group, suppressions, consents.
        let email_hash = vec![0x11u8; 32];
        let phone_hash = vec![0x22u8; 32];
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, status, email_hash, phone_hash) \
             VALUES ('usr_a', 'active', $1, $2)",
        )
        .bind(&email_hash)
        .bind(&phone_hash)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, status, erased_at) \
             VALUES ('usr_erased', 'erased', clock_timestamp())",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO identity.deletion_requests (user_id, related_user_ids, requested_by) \
             VALUES ('usr_del', ARRAY['usr_rel']::text[], 'tester')",
        )
        .execute(pool)
        .await?;
        let unrelated_hash = vec![0x33u8; 32];
        sqlx::query(
            "INSERT INTO delivery.suppressions (channel, recipient_hash, reason) \
             VALUES ('email', $1, 'erasure')",
        )
        .bind(&email_hash)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.suppressions (channel, recipient_hash, reason, metadata) \
             VALUES ('email', $1, 'manual', '{\"user_id\":\"usr_meta\"}'::jsonb)",
        )
        .bind(&unrelated_hash)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO identity.consents (user_id, channel, purpose, status, source, occurred_at) \
             VALUES \
               ('usr_a', 'email', 'marketing', 'granted', 'api', now() - interval '2 hours'), \
               ('usr_a', 'email', 'marketing', 'denied', 'api', now() - interval '1 hour'), \
               ('usr_a', 'webhook', 'events', 'denied', 'api', now()), \
               ('usr_a', 'sms', 'promo', 'denied', 'api', now())",
        )
        .execute(pool)
        .await?;
        let unique: Vec<String> = [
            "usr_a",
            "usr_erased",
            "usr_del",
            "usr_meta",
            "usr_hash_supp",
            "usr_missing",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let state = delivery::dispatch_eligibility(pool, &unique).await?;
        let profile = state.profiles.get("usr_a").ok_or("usr_a profile missing")?;
        assert_eq!(profile.status, "active");
        assert!(!profile.erased);
        assert_eq!(profile.hashes, vec![email_hash.clone(), phone_hash.clone()]);
        let erased = state
            .profiles
            .get("usr_erased")
            .ok_or("usr_erased profile missing")?;
        assert!(erased.erased);
        assert!(!state.profiles.contains_key("usr_missing"));
        assert!(state.erasure_users.contains("usr_del"));
        assert!(state.erasure_users.contains("usr_rel"));
        assert!(state.suppressed_hashes.contains(&email_hash));
        assert!(state.suppressed_users.contains("usr_meta"));
        assert_eq!(
            state
                .consents
                .get(&(
                    "usr_a".to_string(),
                    "email".to_string(),
                    "marketing".to_string()
                ))
                .map(String::as_str),
            Some("denied")
        );
        assert_eq!(
            state
                .consents
                .get(&(
                    "usr_a".to_string(),
                    "webhook".to_string(),
                    "events".to_string()
                ))
                .map(String::as_str),
            Some("denied")
        );
        assert!(!state.consents.contains_key(&(
            "usr_a".to_string(),
            "sms".to_string(),
            "promo".to_string()
        )));

        // Channel limit + in-flight/recent count policy helpers.
        let lease_a = Uuid::now_v7();
        let lease_b = Uuid::now_v7();
        let lease_c = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, sent_at) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-1', 'smtp', 'queued', clock_timestamp())",
        )
        .bind(msg_id(1))
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, lease_id, lease_until) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-2', 'smtp', 'sending', $2, \
                     clock_timestamp() + interval '60 seconds')",
        )
        .bind(msg_id(2))
        .bind(lease_a)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, \
                status_reason, lease_id, lease_until) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-3', 'smtp', 'sending', \
                     'provider_rate_limited', $2, clock_timestamp() + interval '60 seconds')",
        )
        .bind(msg_id(3))
        .bind(lease_b)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, \
                status_reason, provider_message_id, lease_id, lease_until) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-4', 'smtp', 'sending', \
                     'provider_rate_limited', 'provider-msg-1', $2, \
                     clock_timestamp() + interval '60 seconds')",
        )
        .bind(msg_id(4))
        .bind(lease_c)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, sent_at) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-5', 'smtp', 'queued', clock_timestamp())",
        )
        .bind(msg_id(5))
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, sent_at) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-6', 'smtp', 'queued', \
                     clock_timestamp() - interval '10 seconds')",
        )
        .bind(msg_id(6))
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, sent_at) \
             VALUES ($1, 'usr_a', 'sms', 'api', 'drain-ledger-7', 'twilio', 'queued', clock_timestamp())",
        )
        .bind(msg_id(7))
        .execute(pool)
        .await?;

        let mut tx = pool.begin().await?;
        assert_eq!(
            delivery::lock_channel_limit(&mut tx, "email").await?,
            Some((250, 50))
        );
        assert_eq!(
            delivery::lock_channel_limit(&mut tx, "missing").await?,
            None
        );
        assert_eq!(
            delivery::channel_in_flight_count(&mut tx, "email", &msg_id(1)).await?,
            2
        );
        assert_eq!(
            delivery::channel_recent_count(&mut tx, "email", &msg_id(1)).await?,
            1
        );
        tx.rollback().await?;

        // Sending ledger lease, route, and recipient hash helpers.
        let ledger_lease = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO delivery.send_ledger \
               (message_id, user_id, channel, origin, idempotency_key, provider, status, lease_id, lease_until) \
             VALUES ($1, 'usr_a', 'email', 'api', 'drain-ledger-8', 'old-provider', 'sending', $2, \
                     clock_timestamp() + interval '60 seconds')",
        )
        .bind(msg_id(8))
        .bind(ledger_lease)
        .execute(pool)
        .await?;
        let mut tx = pool.begin().await?;
        let new_until = Utc::now() + Duration::seconds(120);
        assert!(
            delivery::extend_sending_lease(
                &mut tx,
                &msg_id(8),
                ledger_lease,
                new_until,
                "extended_reason",
                &json!({"attempt": 2}),
            )
            .await?
        );
        assert!(
            !delivery::extend_sending_lease(
                &mut tx,
                &msg_id(8),
                Uuid::now_v7(),
                new_until,
                "foreign",
                &json!({}),
            )
            .await?
        );
        delivery::update_ledger_route(&mut tx, &msg_id(8), "new-provider", None).await?;
        assert_eq!(
            delivery::lock_sending_recipient_hash(&mut tx, &msg_id(8), ledger_lease).await?,
            Some(None)
        );
        let recipient_hash = vec![0x44u8; 32];
        assert!(
            delivery::set_sending_recipient_hash(
                &mut tx,
                &msg_id(8),
                ledger_lease,
                &recipient_hash,
            )
            .await?
        );
        assert!(
            !delivery::set_sending_recipient_hash(
                &mut tx,
                &msg_id(8),
                Uuid::now_v7(),
                &recipient_hash,
            )
            .await?
        );
        assert_eq!(
            delivery::lock_sending_recipient_hash(&mut tx, &msg_id(8), ledger_lease).await?,
            Some(Some(recipient_hash))
        );
        let (provider, status_reason, metadata): (String, Option<String>, Value) =
            sqlx::query_as(
                "SELECT provider, status_reason, metadata FROM delivery.send_ledger \
                 WHERE message_id = $1",
            )
            .bind(msg_id(8))
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(provider, "new-provider");
        assert_eq!(status_reason.as_deref(), Some("extended_reason"));
        assert_eq!(metadata, json!({"attempt": 2}));
        tx.commit().await?;

        // Connector erasure saga helpers.
        let connector_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.connector_connections \
               (provider, name, credentials_ciphertext, credentials_nonce) \
             VALUES ('meta', 'drain meta', $1, $2) RETURNING connection_id",
        )
        .bind(vec![1u8; 16])
        .bind(vec![2u8; 12])
        .fetch_one(pool)
        .await?;
        let flow_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.connector_flows (connection_id, name, kind, status) \
             VALUES ($1, 'drain flow', 'audience_sync', 'active') RETURNING flow_id",
        )
        .bind(connector_id)
        .fetch_one(pool)
        .await?;
        let delivery_id: Uuid = sqlx::query_scalar(
            "INSERT INTO delivery.connector_deliveries \
               (flow_id, kind, op, subject_id, dedupe_key, payload, status) \
             VALUES ($1, 'audience_batch', 'add', 'usr_erase', 'drain-dedupe', $2, 'pending') \
             RETURNING delivery_id",
        )
        .bind(flow_id)
        .bind(json!({"user_ids": ["usr_erase"]}))
        .fetch_one(pool)
        .await?;
        let mut conn = pool.acquire().await?;
        let pending_job = delivery::insert_job(
            &mut conn,
            "connector.deliver",
            &json!({"delivery_id": delivery_id.to_string()}),
            None,
            5,
            None,
        )
        .await?
        .ok_or("pending erasure job")?;
        let completed_job = delivery::insert_job(
            &mut conn,
            "connector.deliver",
            &json!({"delivery_id": delivery_id.to_string()}),
            None,
            5,
            None,
        )
        .await?
        .ok_or("completed erasure job")?;
        sqlx::query(
            "UPDATE delivery.jobs SET status = 'completed', completed_at = clock_timestamp(), \
               updated_at = clock_timestamp() WHERE job_id = $1",
        )
        .bind(completed_job)
        .execute(&mut *conn)
        .await?;
        drop(conn);

        let related = vec!["usr_erase".to_string()];
        let flows = delivery::erasure_flows(pool, &related).await?;
        assert_eq!(flows.len(), 1);
        assert_eq!(flows[0].flow_id, flow_id);
        assert_eq!(flows[0].kind, "audience_sync");
        assert_eq!(flows[0].flow_status, "active");
        assert_eq!(flows[0].provider, "meta");
        assert_eq!(flows[0].connection_status, "connected");
        assert_eq!(
            delivery::count_connector_deliveries_for_users(pool, &related).await?,
            1
        );
        let mut tx = pool.begin().await?;
        let locked = delivery::lock_erasure_deliveries(&mut tx, &related).await?;
        assert_eq!(locked.len(), 1);
        assert_eq!(locked[0].delivery_id, delivery_id);
        assert_eq!(locked[0].subject_id.as_deref(), Some("usr_erase"));
        assert_eq!(
            delivery::connector_delivery_id_for_dedupe(&mut tx, flow_id, "drain-dedupe").await?,
            Some(delivery_id)
        );
        assert_eq!(
            delivery::connector_delivery_id_for_dedupe(&mut tx, flow_id, "missing").await?,
            None
        );
        assert_eq!(
            delivery::connector_flow_status(&mut tx, flow_id).await?,
            Some("active".to_string())
        );
        assert_eq!(
            delivery::connector_flow_status(&mut tx, Uuid::now_v7()).await?,
            None
        );
        delivery::redact_connector_delivery(&mut tx, delivery_id, &json!({}), None).await?;
        let redacted_status =
            delivery::cancel_redacted_connector_delivery(&mut tx, delivery_id).await?;
        assert_eq!(redacted_status, "cancelled");
        assert_eq!(
            delivery::delete_redacted_connector_jobs(&mut tx, delivery_id).await?,
            1
        );
        let (payload, subject_id, request_preview, response_preview, status, last_error): (
            Value,
            Option<String>,
            Value,
            Value,
            String,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT payload, subject_id, request_preview, response_preview, status, last_error \
             FROM delivery.connector_deliveries WHERE delivery_id = $1",
        )
        .bind(delivery_id)
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(payload, json!({}));
        assert!(subject_id.is_none());
        assert_eq!(request_preview, json!({}));
        assert_eq!(response_preview, json!({}));
        assert_eq!(status, "cancelled");
        assert_eq!(last_error.as_deref(), Some("profile_erased"));
        let remaining_jobs: Vec<Uuid> =
            sqlx::query_scalar("SELECT job_id FROM delivery.jobs WHERE kind = 'connector.deliver'")
                .fetch_all(&mut *tx)
                .await?;
        assert_eq!(remaining_jobs, vec![completed_job]);
        assert!(remaining_jobs != vec![pending_job]);
        tx.commit().await?;
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

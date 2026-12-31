#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! ING-001: unified ingestion engine tests on disposable PostgreSQL 18
//! (`testkit`): mixed receipts with winner ids, fast/ordinary parity, outbox
//! atomicity, crash boundaries, concurrency and per-record prevalidation.

use std::sync::Arc;

use chrono::{Duration, Utc};
use open_engage_engine::identity::IdentityKeys;
use open_engage_engine::ingestion::{
    ChunkPlan, IngestBatch, IngestError, Ingestor, PgIngestor, ProtocolVersion, RecordStatus,
    RequestCtx, BATCH_MAX_EVENTS,
};
use open_engage_storage::event_log::AppendLimits;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn test_keys(pool: &PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3u8; 32],
        master_key: vec![7u8; 32],
        kdl: pool.clone(),
    }
}

async fn seed_profile(pool: &PgPool, user_id: &str, external_id: &str) -> TestResult {
    sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2)")
        .bind(user_id)
        .bind(json!({"plan": "pro"}))
        .execute(pool)
        .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         VALUES ('external_id', $1, $2)",
    )
    .bind(external_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn count(pool: &PgPool, sql: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(sql).fetch_one(pool).await
}

fn track(user: &str, event: &str, message_id: &str, properties: Value) -> Value {
    json!({
        "type": "track",
        "userId": user,
        "event": event,
        "messageId": message_id,
        "properties": properties,
    })
}

fn ctx() -> RequestCtx {
    RequestCtx {
        now: Utc::now(),
        retention_days: 30,
    }
}

async fn snapshot(pool: &PgPool) -> Result<Value, sqlx::Error> {
    let events: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'event_id', event_id, 'user_id', user_id, 'type', type, \
             'properties', properties, 'message_id', message_id, \
             'anonymous_id', anonymous_id, 'source', source, \
             'occurred_at', occurred_at) ORDER BY event_id), '[]'::jsonb) \
         FROM events.events",
    )
    .fetch_one(pool)
    .await?;
    let dedupe: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'event_id', event_id, 'message_id', message_id, \
             'content_version', content_version, \
             'content_hash', encode(content_hash, 'hex')) ORDER BY event_id), '[]'::jsonb) \
         FROM events.ingest_dedupe",
    )
    .fetch_one(pool)
    .await?;
    let signals: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'signal_type', signal_type, 'dedupe_key', dedupe_key, \
             'event_id', event_id, 'event_type', event_type, \
             'user_id', user_id, 'occurred_at', occurred_at, \
             'payload', payload) ORDER BY dedupe_key), '[]'::jsonb) \
         FROM journeys.journey_signals",
    )
    .fetch_one(pool)
    .await?;
    let dirty: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'user_id', user_id, 'segment_ids', segment_ids, 'reason', reason) \
             ORDER BY user_id), '[]'::jsonb) \
         FROM segments.segment_dirty_users",
    )
    .fetch_one(pool)
    .await?;
    let outbox: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'topic', topic, 'dedupe_key', dedupe_key, 'payload', payload) \
             ORDER BY dedupe_key), '[]'::jsonb) \
         FROM ops.outbox",
    )
    .fetch_one(pool)
    .await?;
    let profiles: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'user_id', user_id, 'attributes', attributes, 'status', status, \
             'merged_into', merged_into) ORDER BY user_id), '[]'::jsonb) \
         FROM identity.profiles",
    )
    .fetch_one(pool)
    .await?;
    let identifiers: Value = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'type', identifier_type, 'value', value, 'user_id', user_id, \
             'expires_at', expires_at) ORDER BY identifier_type, value), '[]'::jsonb) \
         FROM identity.identifiers",
    )
    .fetch_one(pool)
    .await?;
    Ok(json!({
        "events": events,
        "dedupe": dedupe,
        "signals": signals,
        "dirty": dirty,
        "outbox": outbox,
        "profiles": profiles,
        "identifiers": identifiers,
    }))
}

#[tokio::test]
async fn unified_mixed_batch_receipt_carries_winner_ids_and_commits_side_effects() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = test_keys(&db.pool);
        let ingestor = PgIngestor::new(db.pool.clone(), keys);
        let items = vec![
            json!({"type": "identify", "userId": "u_mix", "messageId": "m-acc", "traits": {"country": "TR"}}),
            track("u_mix", "cart_item_added", "dup-shared", json!({"sku": "A"})),
            track("u_mix", "cart_item_added", "dup-shared", json!({"sku": "A"})),
            track("u_mix", "cart_item_added", "dup-shared", json!({"sku": "B"})),
            json!({"type": "track", "event": "cart_item_added", "messageId": "m-no-id"}),
        ];
        let receipt = ingestor
            .ingest(
                &ctx(),
                IngestBatch::new(items.clone(), ProtocolVersion::V2),
            )
            .await?;
        assert_eq!(receipt.results.len(), 5);
        assert_eq!(receipt.committed, 2);
        assert_eq!(receipt.duplicates, 1);
        assert_eq!(receipt.rejected, 2);
        assert_eq!(receipt.results[0].status, RecordStatus::Accepted);
        assert_eq!(receipt.results[1].status, RecordStatus::Accepted);
        assert_eq!(receipt.results[2].status, RecordStatus::Duplicate);
        assert_eq!(
            receipt.results[2].code.as_deref(),
            Some("duplicate_event")
        );
        assert_eq!(receipt.results[3].status, RecordStatus::Rejected);
        assert_eq!(receipt.results[3].code.as_deref(), Some("id_conflict"));
        assert_eq!(receipt.results[4].status, RecordStatus::Rejected);
        assert_eq!(
            receipt.results[4].code.as_deref(),
            Some("missing_identity")
        );
        let accepted_event_id = receipt.results[1].event_id.expect("accepted event id");
        assert_eq!(receipt.results[2].event_id, Some(accepted_event_id));
        assert_eq!(receipt.results[3].event_id, Some(accepted_event_id));
        assert_eq!(receipt.results[4].event_id, None);
        assert_eq!(
            receipt.results[3].errors.first().map(|e| e.field.as_str()),
            Some("messageId")
        );

        assert_eq!(count(&db.pool, "SELECT count(*) FROM events.events").await?, 1);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            2
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM segments.segment_dirty_users").await?,
            1
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 1);
        let payload: Value = sqlx::query_scalar("SELECT payload FROM ops.outbox")
            .fetch_one(&db.pool)
            .await?;
        let stored_user: String = sqlx::query_scalar("SELECT user_id FROM events.events")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(payload["event_id"], json!(accepted_event_id.to_string()));
        assert_eq!(payload["user_id"], json!(stored_user));
        assert_eq!(payload["event_type"], json!("cart_item_added"));
        assert_eq!(payload["source"], json!("batch"));
        assert!(payload.get("properties").is_none());
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM ops.outbox WHERE payload::text LIKE '%sku%'",
            )
            .await?,
            0
        );

        // v1 keeps conflict-as-duplicate semantics while still naming the
        // committed winner event id.
        let v1 = ingestor
            .ingest(&ctx(), IngestBatch::new(items, ProtocolVersion::V1))
            .await?;
        assert_eq!(v1.results[0].status, RecordStatus::Duplicate);
        assert_eq!(v1.results[2].status, RecordStatus::Duplicate);
        assert_eq!(v1.results[3].status, RecordStatus::Duplicate);
        assert_eq!(
            v1.results[3].code.as_deref(),
            Some("duplicate_event")
        );
        assert_eq!(v1.results[3].event_id, Some(accepted_event_id));
        assert_eq!(v1.duplicates, 4);
        assert_eq!(v1.rejected, 1);
        assert_eq!(count(&db.pool, "SELECT count(*) FROM events.events").await?, 1);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM ops.outbox").await?,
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
async fn fast_and_ordinary_paths_produce_equivalent_rows() -> TestResult {
    let fixed_ts =
        (Utc::now() - Duration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    let message_ids = [
        "019b1000-0000-7000-8000-000000000001",
        "019b1000-0000-7000-8000-000000000002",
        "019b1000-0000-7000-8000-000000000003",
    ];
    let items: Vec<Value> = message_ids
        .iter()
        .map(|mid| {
            json!({
                "type": "track",
                "userId": "ext_diff",
                "event": "cart_item_added",
                "messageId": mid,
                "timestamp": fixed_ts,
                "properties": {"sku": "SKU-DIFF", "nested": {"a": 1}},
            })
        })
        .collect();

    let fast_db = TestDb::fresh().await?;
    let fast_result: TestResult = async {
        seed_profile(&fast_db.pool, "usr_diff", "ext_diff").await?;
        let ingestor = PgIngestor::new(fast_db.pool.clone(), test_keys(&fast_db.pool));
        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(items.clone(), ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 3);
        assert_eq!(receipt.telemetry.chunks.len(), 1);
        let chunk = &receipt.telemetry.chunks[0];
        assert!(chunk.fast_path);
        assert_eq!(chunk.fallback_reason, None);
        assert_eq!(chunk.outbox_rows, 3);
        assert!(chunk.commit_seconds >= 0.0);
        Ok(())
    }
    .await;
    let fast_snapshot = snapshot(&fast_db.pool).await;
    let fast_cleanup = fast_db.teardown().await;
    fast_result?;
    let fast_snapshot = fast_snapshot?;
    fast_cleanup?;

    let ordinary_db = TestDb::fresh().await?;
    let ordinary_result: TestResult = async {
        seed_profile(&ordinary_db.pool, "usr_diff", "ext_diff").await?;
        // A strict schema forces the whole chunk through the ordinary path.
        sqlx::query(
            "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('cart_item_added', 1, '{\"type\":\"object\"}'::jsonb, 'strict', 'active')",
        )
        .execute(&ordinary_db.pool)
        .await?;
        let ingestor = PgIngestor::new(ordinary_db.pool.clone(), test_keys(&ordinary_db.pool));
        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(items, ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 3);
        assert_eq!(receipt.telemetry.chunks.len(), 1);
        let chunk = &receipt.telemetry.chunks[0];
        assert!(!chunk.fast_path);
        assert_eq!(chunk.fallback_reason, Some("schema_or_connector"));
        assert_eq!(chunk.outbox_rows, 3);
        Ok(())
    }
    .await;
    let ordinary_snapshot = snapshot(&ordinary_db.pool).await;
    let ordinary_cleanup = ordinary_db.teardown().await;
    ordinary_result?;
    let ordinary_snapshot = ordinary_snapshot?;
    ordinary_cleanup?;

    assert_eq!(fast_snapshot, ordinary_snapshot);
    assert_eq!(
        ordinary_snapshot["events"].as_array().map(Vec::len),
        Some(3)
    );
    assert_eq!(
        ordinary_snapshot["outbox"].as_array().map(Vec::len),
        Some(3)
    );
    Ok(())
}

#[tokio::test]
async fn outbox_failure_rolls_back_chunk_and_retry_is_safe() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_profile(&db.pool, "usr_outbox", "ext_outbox").await?;
        sqlx::query(
            "CREATE FUNCTION public.oe_ing_outbox_fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected outbox failure'; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER oe_ing_outbox_fail BEFORE INSERT ON ops.outbox \
             FOR EACH ROW EXECUTE FUNCTION public.oe_ing_outbox_fail()",
        )
        .execute(&db.pool)
        .await?;

        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let fast_items = vec![
            track("ext_outbox", "cart_item_added", "ob-1", json!({"sku": "S1"})),
            track("ext_outbox", "cart_item_added", "ob-2", json!({"sku": "S2"})),
        ];
        let error = ingestor
            .ingest(
                &ctx(),
                IngestBatch::new(fast_items.clone(), ProtocolVersion::V2),
            )
            .await
            .expect_err("outbox failure must not ack");
        assert!(!error.to_string().contains("injected"));
        for table in [
            "events.events",
            "events.ingest_dedupe",
            "journeys.journey_signals",
            "segments.segment_dirty_users",
            "ops.outbox",
        ] {
            assert_eq!(
                count(&db.pool, &format!("SELECT count(*) FROM {table}")).await?,
                0,
                "fast chunk must roll back {table}"
            );
        }

        // The ordinary path uses the same transactional outbox guarantee.
        let slow_items = vec![json!({
            "type": "track",
            "userId": "usr_outbox",
            "anonymousId": "anon_outbox",
            "event": "cart_item_added",
            "messageId": "ob-slow-1",
            "properties": {"sku": "S3"},
        })];
        let slow_error = ingestor
            .ingest(&ctx(), IngestBatch::new(slow_items, ProtocolVersion::V2))
            .await
            .expect_err("ordinary outbox failure must not ack");
        assert!(!slow_error.to_string().contains("injected"));
        assert_eq!(count(&db.pool, "SELECT count(*) FROM events.events").await?, 0);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM ops.outbox").await?,
            0
        );

        sqlx::query("DROP TRIGGER oe_ing_outbox_fail ON ops.outbox")
            .execute(&db.pool)
            .await?;
        sqlx::query("DROP FUNCTION public.oe_ing_outbox_fail()")
            .execute(&db.pool)
            .await?;

        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(fast_items, ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 2);
        assert_eq!(count(&db.pool, "SELECT count(*) FROM events.events").await?, 2);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            2
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            2
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 2);
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = 'usr_outbox' AND reason = 'event'",
            )
            .await?,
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
async fn deferred_commit_failure_never_acknowledges_and_retry_succeeds() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_profile(&db.pool, "usr_defer", "ext_defer").await?;
        sqlx::query(
            "CREATE FUNCTION public.oe_ing_deferred_fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected deferred failure' USING ERRCODE = '40001'; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE CONSTRAINT TRIGGER oe_ing_deferred_fail_trg AFTER INSERT ON ops.outbox \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW \
             EXECUTE FUNCTION public.oe_ing_deferred_fail()",
        )
        .execute(&db.pool)
        .await?;

        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let items = vec![
            track("ext_defer", "cart_item_added", "df-1", json!({"sku": "S1"})),
            track("ext_defer", "cart_item_added", "df-2", json!({"sku": "S2"})),
        ];
        let error = ingestor
            .ingest(&ctx(), IngestBatch::new(items.clone(), ProtocolVersion::V2))
            .await
            .expect_err("commit failure must fail the request");
        assert!(error.is_retryable(), "serialization failure is retryable");
        assert!(!error.to_string().contains("injected"));
        for table in [
            "events.events",
            "events.ingest_dedupe",
            "journeys.journey_signals",
            "segments.segment_dirty_users",
            "ops.outbox",
        ] {
            assert_eq!(
                count(&db.pool, &format!("SELECT count(*) FROM {table}")).await?,
                0,
                "failed commit must persist nothing in {table}"
            );
        }

        sqlx::query("DROP TRIGGER oe_ing_deferred_fail_trg ON ops.outbox")
            .execute(&db.pool)
            .await?;
        sqlx::query("DROP FUNCTION public.oe_ing_deferred_fail()")
            .execute(&db.pool)
            .await?;

        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(items, ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 2);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            2
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 2);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn lost_response_replay_is_duplicate_with_winner_event_ids() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_profile(&db.pool, "usr_lost", "ext_lost").await?;
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let items = vec![
            track(
                "ext_lost",
                "cart_item_added",
                "lost-1",
                json!({"sku": "S1"}),
            ),
            track(
                "ext_lost",
                "cart_item_added",
                "lost-2",
                json!({"sku": "S2"}),
            ),
        ];
        let first = ingestor
            .ingest(&ctx(), IngestBatch::new(items.clone(), ProtocolVersion::V2))
            .await?;
        assert_eq!(first.committed, 2);
        let winner_ids: Vec<Uuid> = first
            .results
            .iter()
            .map(|r| r.event_id.expect("accepted id"))
            .collect();
        drop(first); // response lost after commit

        let replay = ingestor
            .ingest(&ctx(), IngestBatch::new(items, ProtocolVersion::V2))
            .await?;
        assert_eq!(replay.committed, 0);
        assert_eq!(replay.duplicates, 2);
        for (i, result) in replay.results.iter().enumerate() {
            assert_eq!(result.status, RecordStatus::Duplicate);
            assert_eq!(result.code.as_deref(), Some("duplicate_event"));
            assert_eq!(result.event_id, Some(winner_ids[i]));
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            2
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            2
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            2
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 2);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn concurrent_duplicate_requests_commit_once_and_return_winner_id() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_profile(&db.pool, "usr_race", "ext_race").await?;
        let item = track("ext_race", "cart_item_added", "race-1", json!({"sku": "S"}));
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let pool = db.pool.clone();
            let keys = test_keys(&pool);
            let barrier = barrier.clone();
            let item = item.clone();
            handles.push(tokio::spawn(async move {
                let ingestor = PgIngestor::new(pool, keys);
                barrier.wait().await;
                ingestor
                    .ingest(
                        &RequestCtx {
                            now: Utc::now(),
                            retention_days: 30,
                        },
                        IngestBatch::new(vec![item], ProtocolVersion::V2),
                    )
                    .await
            }));
        }
        let mut receipts = Vec::new();
        for handle in handles {
            receipts.push(handle.await??);
        }
        let mut accepted = 0;
        let mut duplicates = 0;
        let mut winner = None;
        for receipt in &receipts {
            assert_eq!(receipt.results.len(), 1);
            match receipt.results[0].status {
                RecordStatus::Accepted => {
                    accepted += 1;
                    winner = receipt.results[0].event_id;
                }
                RecordStatus::Duplicate => {
                    duplicates += 1;
                    assert_eq!(receipt.results[0].code.as_deref(), Some("duplicate_event"));
                }
                RecordStatus::Rejected => panic!("race must not reject the record"),
            }
        }
        assert_eq!((accepted, duplicates), (1, 1));
        let winner = winner.expect("winner event id");
        for receipt in &receipts {
            assert_eq!(receipt.results[0].event_id, Some(winner));
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            1
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn concurrent_overlapping_chunks_commit_each_record_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let keys = test_keys(&db.pool);
        let ingestor = Arc::new(PgIngestor::with_limits(
            db.pool.clone(),
            keys,
            AppendLimits::new(1, 512_000).expect("valid limits"),
        ));
        let item = |mid: &str| {
            json!({
                "type": "track",
                "userId": "u_overlap",
                "anonymousId": "anon_overlap",
                "event": "cart_item_added",
                "messageId": mid,
                "properties": {"sku": "S"},
            })
        };
        let batch_a = vec![item("ov-0"), item("ov-1")];
        let batch_b = vec![item("ov-1"), item("ov-2")];
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for batch in [batch_a, batch_b] {
            let ingestor = ingestor.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                ingestor
                    .ingest(
                        &RequestCtx {
                            now: Utc::now(),
                            retention_days: 30,
                        },
                        IngestBatch::new(batch, ProtocolVersion::V2),
                    )
                    .await
            }));
        }
        let mut receipts = Vec::new();
        for handle in handles {
            receipts.push(handle.await??);
        }
        let mut accepted_ids = Vec::new();
        let mut duplicate_ids = Vec::new();
        for receipt in &receipts {
            for result in &receipt.results {
                match result.status {
                    RecordStatus::Accepted => accepted_ids.push(result.event_id),
                    RecordStatus::Duplicate => duplicate_ids.push(result.event_id),
                    RecordStatus::Rejected => panic!("overlap must not reject"),
                }
            }
        }
        assert_eq!(accepted_ids.len(), 3);
        assert_eq!(duplicate_ids.len(), 1);
        assert!(accepted_ids.contains(&duplicate_ids[0]));
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            3
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            3
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            3
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 3);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn multi_chunk_failure_rolls_back_failing_chunk_and_retry_completes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let ingestor = PgIngestor::with_limits(
            db.pool.clone(),
            test_keys(&db.pool),
            AppendLimits::new(2, 512_000).expect("valid limits"),
        );
        let item = |mid: &str| {
            json!({
                "type": "track",
                "userId": "u_chunks",
                "anonymousId": "anon_chunks",
                "event": "cart_item_added",
                "messageId": mid,
                "properties": {"sku": "S"},
            })
        };
        let items: Vec<Value> = (0..5).map(|i| item(&format!("mcx-{i}"))).collect();
        sqlx::query(
            "CREATE FUNCTION public.oe_ing_chunk_fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN IF NEW.message_id = 'mcx-3' THEN \
                  RAISE EXCEPTION 'injected chunk failure'; \
                END IF; RETURN NEW; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER oe_ing_chunk_fail BEFORE INSERT ON events.events \
             FOR EACH ROW EXECUTE FUNCTION public.oe_ing_chunk_fail()",
        )
        .execute(&db.pool)
        .await?;

        let partial = ingestor
            .ingest(&ctx(), IngestBatch::new(items.clone(), ProtocolVersion::V2))
            .await?;
        // Chunk 1 (mcx-0, mcx-1) committed; chunk 2 (mcx-2, mcx-3) rolled
        // back completely, including mcx-2 whose own insert succeeded. The
        // receipt still reports the committed prefix and rejects every
        // record that was not acknowledged.
        assert_eq!(partial.results.len(), 5);
        assert_eq!(partial.committed, 2);
        assert_eq!(partial.duplicates, 0);
        assert_eq!(partial.rejected, 3);
        assert_eq!(partial.results[0].status, RecordStatus::Accepted);
        assert_eq!(partial.results[1].status, RecordStatus::Accepted);
        for result in &partial.results[2..] {
            assert_eq!(result.status, RecordStatus::Rejected);
            assert_eq!(result.code.as_deref(), Some("append_database_error"));
            assert_eq!(result.errors[0].code, "append_database_error");
            assert!(!result.errors[0].message.contains("injected"));
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            2
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            2
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            2
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 2);

        sqlx::query("DROP TRIGGER oe_ing_chunk_fail ON events.events")
            .execute(&db.pool)
            .await?;
        sqlx::query("DROP FUNCTION public.oe_ing_chunk_fail()")
            .execute(&db.pool)
            .await?;

        let retry = ingestor
            .ingest(&ctx(), IngestBatch::new(items, ProtocolVersion::V2))
            .await?;
        assert_eq!(retry.results.len(), 5);
        assert_eq!(retry.results[0].status, RecordStatus::Duplicate);
        assert_eq!(retry.results[1].status, RecordStatus::Duplicate);
        assert!(retry.results[2..]
            .iter()
            .all(|r| r.status == RecordStatus::Accepted));
        assert_eq!(retry.duplicates, 2);
        assert_eq!(retry.committed, 3);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            5
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            5
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
            5
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 5);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn per_record_prevalidation_rejects_db_constraint_violations_without_failing_batch(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let now = Utc::now();
        let payload = RequestCtx {
            now,
            retention_days: 30,
        };
        let huge_properties = json!({"a": vec![1i64; 9000]});
        assert!(serde_json::to_vec(&huge_properties).unwrap().len() < 32_768);
        let items = vec![
            json!({"type": "track", "anonymousId": "anon_ok", "event": "cart_item_added", "messageId": "pv-ok", "properties": {"sku": "S"}}),
            json!({"type": "track", "userId": "u_bad_anon", "anonymousId": "a".repeat(256), "event": "cart_item_added", "messageId": "pv-anon"}),
            json!({"type": "track", "userId": "   ", "event": "cart_item_added", "messageId": "pv-ws"}),
            json!({"type": "track", "userId": "u".repeat(256), "event": "cart_item_added", "messageId": "pv-long"}),
            json!({"type": "track", "userId": "u_props", "event": "cart_item_added", "messageId": "pv-props", "properties": huge_properties}),
            json!({"type": "track", "userId": "u_future", "event": "cart_item_added", "messageId": "pv-future", "timestamp": (now + Duration::hours(1)).to_rfc3339()}),
            json!({"type": "track", "userId": "u_old", "event": "cart_item_added", "messageId": "pv-old", "timestamp": (now - Duration::days(40)).to_rfc3339()}),
            json!({"type": "track", "userId": "u_ok", "event": "cart_item_added", "messageId": "pv-valid", "properties": {"sku": "S"}}),
        ];
        let receipt = ingestor
            .ingest(&payload, IngestBatch::new(items, ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 2);
        assert_eq!(receipt.rejected, 6);
        assert_eq!(receipt.duplicates, 0);
        let statuses: Vec<RecordStatus> = receipt.results.iter().map(|r| r.status).collect();
        assert_eq!(statuses[0], RecordStatus::Accepted);
        assert!(statuses[1..7].iter().all(|s| *s == RecordStatus::Rejected));
        assert_eq!(statuses[7], RecordStatus::Accepted);
        assert_eq!(receipt.results[1].code.as_deref(), Some("invalid_payload"));
        assert_eq!(receipt.results[1].errors[0].field, "anonymousId");
        assert_eq!(receipt.results[2].code.as_deref(), Some("invalid_payload"));
        assert_eq!(receipt.results[2].errors[0].field, "userId");
        assert_eq!(receipt.results[3].code.as_deref(), Some("invalid_payload"));
        assert_eq!(receipt.results[3].errors[0].field, "userId");
        assert_eq!(receipt.results[4].code.as_deref(), Some("payload_too_large"));
        assert_eq!(receipt.results[4].errors[0].field, "properties");
        assert_eq!(
            receipt.results[5].code.as_deref(),
            Some("invalid_timestamp")
        );
        assert_eq!(receipt.results[5].errors[0].field, "timestamp");
        assert_eq!(
            receipt.results[6].code.as_deref(),
            Some("event_out_of_retention")
        );
        assert_eq!(receipt.results[6].errors[0].field, "timestamp");
        assert_eq!(receipt.results[1].message_id.as_deref(), Some("pv-anon"));
        assert_eq!(receipt.results[7].message_id.as_deref(), Some("pv-valid"));
        assert_eq!(count(&db.pool, "SELECT count(*) FROM events.events").await?, 2);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            2
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 2);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn fast_path_falls_back_for_unsupported_chunk_items_and_preserves_semantics() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_profile(&db.pool, "usr_fb", "ext_fb").await?;
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let items = vec![
            track("ext_fb", "cart_item_added", "fb-1", json!({"sku": "S1"})),
            json!({
                "type": "track",
                "userId": "ext_fb",
                "anonymousId": "anon_fb",
                "event": "cart_item_added",
                "messageId": "fb-2",
                "properties": {"sku": "S2"},
            }),
            json!({
                "type": "track",
                "userId": "ext_fb",
                "event": "cart_item_added",
                "messageId": "fb-3",
                "properties": {"sku": "S3", "buyer": {"email": "fallback-spy@example.org"}},
            }),
        ];
        let first = ingestor
            .ingest(&ctx(), IngestBatch::new(items.clone(), ProtocolVersion::V2))
            .await?;
        assert_eq!(first.committed, 3);
        assert_eq!(first.telemetry.chunks.len(), 1);
        assert_eq!(
            first.telemetry.chunks[0].fallback_reason,
            Some("anonymous_id")
        );
        assert_eq!(first.telemetry.chunks[0].outbox_rows, 3);
        let winner_ids: Vec<Uuid> = first
            .results
            .iter()
            .map(|r| r.event_id.expect("accepted id"))
            .collect();
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            3
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 3);
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM events.events WHERE properties::text LIKE '%fallback-spy%'",
            )
            .await?,
            0
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            3
        );
        let replay = ingestor
            .ingest(&ctx(), IngestBatch::new(items.clone(), ProtocolVersion::V2))
            .await?;
        assert_eq!(replay.duplicates, 3);
        for (i, result) in replay.results.iter().enumerate() {
            assert_eq!(result.status, RecordStatus::Duplicate);
            assert_eq!(result.event_id, Some(winner_ids[i]));
        }
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            3
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 3);
        // ChunkPlan remains a bounded public helper.
        let plan = ChunkPlan::plan(&items, AppendLimits::default());
        assert_eq!(plan.chunks, vec![vec![0, 1, 2]]);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn identity_validation_failures_reject_only_their_records() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let huge_traits = json!({"blob": vec![1i64; 9000]});
        assert!(serde_json::to_vec(&huge_traits).unwrap().len() < 32_768);
        let items = vec![
            json!({
                "type": "identify",
                "userId": "u_id_ok",
                "messageId": "iv-valid",
                "traits": {"email": "Valid@Example.com", "country": "TR"},
            }),
            json!({
                "type": "identify",
                "userId": "unknown",
                "messageId": "iv-blocked",
                "traits": {"country": "TR"},
            }),
            json!({
                "type": "identify",
                "userId": "u_id_blocked_email",
                "messageId": "iv-blocked-email",
                "traits": {"email": "test@example.com"},
            }),
            json!({
                "type": "identify",
                "userId": "u_id_bad_email",
                "messageId": "iv-bad-email",
                "traits": {"email": "not-an-email"},
            }),
            json!({
                "type": "identify",
                "userId": "u_id_bad_phone",
                "messageId": "iv-bad-phone",
                "traits": {"phone": "12345"},
            }),
            json!({
                "type": "identify",
                "userId": "u_id_huge",
                "messageId": "iv-huge",
                "traits": huge_traits,
            }),
            track(
                "u_id_ok",
                "cart_item_added",
                "iv-valid-track",
                json!({"sku": "S"}),
            ),
        ];
        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(items, ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.results.len(), 7);
        assert_eq!(receipt.committed, 2);
        assert_eq!(receipt.duplicates, 0);
        assert_eq!(receipt.rejected, 5);
        assert_eq!(receipt.results[0].status, RecordStatus::Accepted);
        assert_eq!(receipt.results[6].status, RecordStatus::Accepted);
        for result in &receipt.results[1..6] {
            assert_eq!(result.status, RecordStatus::Rejected);
            assert!(!result.errors.is_empty());
            assert!(result.errors[0].message.len() < 512);
        }
        assert_eq!(
            receipt.results[1].code.as_deref(),
            Some("identifier_blocked")
        );
        assert_eq!(receipt.results[1].errors[0].code, "identifier_blocked");
        assert_eq!(
            receipt.results[2].code.as_deref(),
            Some("identifier_blocked")
        );
        assert_eq!(receipt.results[3].code.as_deref(), Some("invalid_payload"));
        assert!(receipt.results[3].errors[0].message.contains("email"));
        assert_eq!(receipt.results[4].code.as_deref(), Some("invalid_payload"));
        assert!(receipt.results[4].errors[0].message.contains("phone"));
        assert_eq!(receipt.results[5].code.as_deref(), Some("invalid_payload"));
        assert!(
            receipt.results[5].errors[0].message.contains("attributes")
                || receipt.results[5].errors[0].message.contains("32768")
        );

        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            2
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 1);
        let profiles: Vec<String> =
            sqlx::query_scalar("SELECT user_id FROM identity.profiles ORDER BY user_id")
                .fetch_all(&db.pool)
                .await?;
        assert_eq!(profiles.len(), 1);
        let attrs: Value =
            sqlx::query_scalar("SELECT attributes FROM identity.profiles WHERE user_id = $1")
                .bind(&profiles[0])
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(attrs["country"], json!("TR"));
        let identifiers: Vec<(String, String, String)> =
            sqlx::query_as("SELECT identifier_type, value, user_id FROM identity.identifiers")
                .fetch_all(&db.pool)
                .await?;
        assert_eq!(identifiers.len(), 2);
        assert!(identifiers.iter().any(|(kind, value, owner)| {
            kind == "external_id" && value == "u_id_ok" && owner == &profiles[0]
        }));
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.pii_vault").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.key_secrets").await?,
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
async fn fresh_identity_vault_secret_rolls_back_with_failed_append_and_retry() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let item = json!({
            "type": "track",
            "userId": "u_kdl_fresh",
            "event": "order_completed",
            "messageId": "kdl-1",
            "properties": {"email": "kdl@example.org", "sku": "S"},
        });
        sqlx::query(
            "CREATE FUNCTION public.oe_ing_kdl_append_fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected append failure'; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER oe_ing_kdl_append_fail BEFORE INSERT ON events.events \
             FOR EACH ROW EXECUTE FUNCTION public.oe_ing_kdl_append_fail()",
        )
        .execute(&db.pool)
        .await?;

        for _ in 0..2 {
            let error = ingestor
                .ingest(
                    &ctx(),
                    IngestBatch::new(vec![item.clone()], ProtocolVersion::V2),
                )
                .await
                .expect_err("append failure must not ack");
            assert!(!error.to_string().contains("injected"));
            assert_eq!(
                count(&db.pool, "SELECT count(*) FROM identity.key_secrets").await?,
                0,
                "rolled-back vault secret must not linger in identity.key_secrets"
            );
            assert_eq!(
                count(&db.pool, "SELECT count(*) FROM identity.pii_vault").await?,
                0
            );
            assert_eq!(
                count(&db.pool, "SELECT count(*) FROM identity.profiles").await?,
                0
            );
            assert_eq!(
                count(&db.pool, "SELECT count(*) FROM identity.identifiers").await?,
                0
            );
            assert_eq!(
                count(&db.pool, "SELECT count(*) FROM events.events").await?,
                0
            );
            assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 0);
        }

        sqlx::query("DROP TRIGGER oe_ing_kdl_append_fail ON events.events")
            .execute(&db.pool)
            .await?;
        sqlx::query("DROP FUNCTION public.oe_ing_kdl_append_fail()")
            .execute(&db.pool)
            .await?;

        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(vec![item], ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 1);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.key_secrets").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.pii_vault").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            1
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn retryable_chunk_error_retries_in_fresh_transaction_and_commits_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        sqlx::query("CREATE SEQUENCE public.oe_ing_transient_seq")
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "CREATE FUNCTION public.oe_ing_transient_once() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN IF nextval('public.oe_ing_transient_seq') = 1 THEN \
                  RAISE EXCEPTION 'injected transient failure' USING ERRCODE = '40001'; \
                END IF; RETURN NEW; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "CREATE TRIGGER oe_ing_transient_once BEFORE INSERT ON events.events \
             FOR EACH ROW EXECUTE FUNCTION public.oe_ing_transient_once()",
        )
        .execute(&db.pool)
        .await?;

        let item = json!({
            "type": "track",
            "userId": "u_retry",
            "anonymousId": "anon_retry",
            "event": "cart_item_added",
            "messageId": "retry-1",
            "properties": {"sku": "S"},
        });
        let receipt = ingestor
            .ingest(&ctx(), IngestBatch::new(vec![item], ProtocolVersion::V2))
            .await?;
        assert_eq!(receipt.committed, 1);
        assert_eq!(receipt.results[0].status, RecordStatus::Accepted);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            1
        );
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.ingest_dedupe").await?,
            1
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 1);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM journeys.journey_signals").await?,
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
async fn public_ingestor_enforces_request_caps_before_admission() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let ingestor = PgIngestor::new(db.pool.clone(), test_keys(&db.pool));
        let too_many: Vec<Value> = (0..=BATCH_MAX_EVENTS)
            .map(|i| {
                track(
                    "u_cap",
                    "cart_item_added",
                    &format!("cap-{i}"),
                    json!({"sku": "S"}),
                )
            })
            .collect();
        let error = ingestor
            .ingest(&ctx(), IngestBatch::new(too_many, ProtocolVersion::V2))
            .await
            .expect_err("event count cap must reject before admission");
        match error {
            IngestError::Validation(rec) => {
                assert_eq!(rec.status, 422);
                assert_eq!(rec.code, "invalid_payload");
                assert_eq!(rec.field, "batch");
            }
            other => panic!("unexpected error: {other}"),
        }

        let padded = json!({"sku": "S", "pad": "x".repeat(30_000)});
        let too_big: Vec<Value> = (0..20)
            .map(|i| {
                track(
                    "u_cap",
                    "cart_item_added",
                    &format!("big-{i}"),
                    padded.clone(),
                )
            })
            .collect();
        let error = ingestor
            .ingest(&ctx(), IngestBatch::new(too_big, ProtocolVersion::V2))
            .await
            .expect_err("byte cap must reject before admission");
        match error {
            IngestError::Validation(rec) => {
                assert_eq!(rec.status, 413);
                assert_eq!(rec.code, "payload_too_large");
                assert_eq!(rec.field, "batch");
            }
            other => panic!("unexpected error: {other}"),
        }

        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM events.events").await?,
            0
        );
        assert_eq!(count(&db.pool, "SELECT count(*) FROM ops.outbox").await?, 0);
        assert_eq!(
            count(&db.pool, "SELECT count(*) FROM identity.profiles").await?,
            0
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::explicit_auto_deref
)]

//! DUR-002 commit-order-safe checkpoint protocol tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test durable_checkpoints -- --test-threads=1

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use open_engage_storage::checkpoint::{
    Checkpoint, CheckpointAdvance, CheckpointConfig, CheckpointedStream, NewStreamEvent,
    VisibleBatch, DEFAULT_CHECKPOINT_BATCH, MAX_CHECKPOINT_BATCH, MAX_METADATA_BYTES,
};
use open_engage_storage::durable::{Completion, Lease, NewTask, TaskQueue};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::Barrier;

type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn finish(db: TestDb, result: TestResult) -> TestResult {
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

async fn begin_rr<'a>(pool: &'a PgPool) -> Result<Transaction<'a, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn seed_event(
    conn: &mut PgConnection,
    stream: &str,
    key: &str,
) -> Result<open_engage_storage::checkpoint::StreamEvent, Box<dyn std::error::Error>> {
    let cps = CheckpointedStream::default();
    let event = cps
        .append_event(
            &mut *conn,
            NewStreamEvent::new(stream, key, json!({ "key": key })),
        )
        .await?;
    Ok(event)
}

async fn seed_committed_event(
    pool: &PgPool,
    stream: &str,
    key: &str,
) -> Result<open_engage_storage::checkpoint::StreamEvent, Box<dyn std::error::Error>> {
    let mut tx = pool.begin().await?;
    let event = seed_event(&mut tx, stream, key).await?;
    tx.commit().await?;
    Ok(event)
}

async fn apply_effect(
    conn: &mut PgConnection,
    event: &open_engage_storage::checkpoint::StreamEvent,
) -> Result<bool, sqlx::Error> {
    let payload = json!({
        "stream": event.stream,
        "event_key": event.event_key,
        "event_seq": event.seq,
    });
    let dedupe_key = format!("{}:{}", event.stream, event.event_key);
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO ops.outbox (topic, payload, dedupe_key) \
         VALUES ('checkpoint.effect', $1, $2) \
         ON CONFLICT (topic, dedupe_key) DO NOTHING \
         RETURNING id",
    )
    .bind(payload)
    .bind(dedupe_key)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(inserted.is_some())
}

async fn effect_keys(conn: &mut PgConnection, stream: &str) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT payload->>'event_key' FROM ops.outbox \
         WHERE topic = 'checkpoint.effect' AND payload->>'stream' = $1 \
         ORDER BY id",
    )
    .bind(stream)
    .fetch_all(&mut *conn)
    .await
}

async fn effect_count(conn: &mut PgConnection, stream: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*) FROM ops.outbox \
         WHERE topic = 'checkpoint.effect' AND payload->>'stream' = $1",
    )
    .bind(stream)
    .fetch_one(&mut *conn)
    .await
}

async fn checkpoint_row(conn: &mut PgConnection, stream: &str) -> Result<Checkpoint, sqlx::Error> {
    let row: (String, i64, i64, Value, DateTime<Utc>) = sqlx::query_as(
        "SELECT stream, horizon_xmin, generation, metadata, updated_at \
         FROM ops.checkpoints WHERE stream = $1",
    )
    .bind(stream)
    .fetch_one(&mut *conn)
    .await?;
    Ok(Checkpoint {
        stream: row.0,
        horizon_xmin: row.1,
        generation: row.2,
        updated_at: row.4,
        metadata: row.3,
    })
}

struct PassResult {
    batch: VisibleBatch,
    processed: Vec<String>,
    inserted: usize,
    checkpoint: Checkpoint,
}

async fn run_pass(
    pool: &PgPool,
    stream: &str,
    limit: usize,
) -> Result<PassResult, Box<dyn std::error::Error>> {
    let cps = CheckpointedStream::default();
    let mut tx = begin_rr(pool).await?;
    let batch = cps.read_visible(&mut tx, stream, limit).await?;
    let mut processed = Vec::new();
    let mut inserted = 0;
    for event in &batch.events {
        if apply_effect(&mut tx, event).await? {
            inserted += 1;
        }
        processed.push(event.event_key.clone());
    }
    let checkpoint = cps
        .commit_checkpoint(
            &mut tx,
            CheckpointAdvance {
                stream: stream.to_string(),
                expected_generation: batch.checkpoint.generation,
                expected_horizon_xmin: batch.checkpoint.horizon_xmin,
                snapshot_horizon_xmin: batch.horizon_xmin,
                next_horizon_xmin: batch.next_horizon_xmin,
                metadata: None,
            },
        )
        .await?;
    tx.commit().await?;
    Ok(PassResult {
        batch,
        processed,
        inserted,
        checkpoint,
    })
}

async fn drain_stream(
    pool: &PgPool,
    stream: &str,
    limit: usize,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut all = Vec::new();
    for _ in 0..100 {
        let pass = run_pass(pool, stream, limit).await?;
        if pass.processed.is_empty() {
            break;
        }
        all.extend(pass.processed);
    }
    Ok(all)
}

#[tokio::test]
async fn late_lower_sequence_commit_is_never_skipped_and_bare_cursor_anomaly_is_demonstrated(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut setup = db.pool.acquire().await?;
        cps.create_checkpoint(&mut setup, "ordered", json!({}))
            .await?;
        cps.create_checkpoint(&mut setup, "naive", json!({}))
            .await?;
        drop(setup);

        // Protocol B: producer 1 has a lower sequence and lower xid but commits late.
        let mut p1 = db.pool.begin().await?;
        let e1 = seed_event(&mut p1, "ordered", "e1").await?;
        let mut p2 = db.pool.begin().await?;
        let e2 = seed_event(&mut p2, "ordered", "e2").await?;
        assert!(e2.seq > e1.seq);
        assert!(e2.producer_xid > e1.producer_xid);
        p2.commit().await?;

        let pass1 = run_pass(&db.pool, "ordered", 10).await?;
        assert!(
            pass1.processed.is_empty(),
            "an active lower-xid producer pins the horizon; committed e2 must wait"
        );
        assert_eq!(pass1.batch.horizon_xmin, pass1.checkpoint.horizon_xmin);
        assert!(pass1.batch.horizon_xmin <= e1.producer_xid);
        assert_eq!(effect_count(&mut p1, "ordered").await?, 0);

        p1.commit().await?;
        let pass2 = run_pass(&db.pool, "ordered", 10).await?;
        assert_eq!(pass2.processed, vec!["e1", "e2"]);
        assert_eq!(pass2.inserted, 2);
        let mut check = db.pool.acquire().await?;
        assert_eq!(effect_keys(&mut check, "ordered").await?, vec!["e1", "e2"]);
        assert_eq!(effect_count(&mut check, "ordered").await?, 2);

        // Negative control regression: a bare sequence cursor skips late e1.
        let mut n1 = db.pool.begin().await?;
        let ne1 = seed_event(&mut n1, "naive", "ne1").await?;
        let mut n2 = db.pool.begin().await?;
        let ne2 = seed_event(&mut n2, "naive", "ne2").await?;
        assert!(ne2.seq > ne1.seq);
        n2.commit().await?;

        let seen_before: Vec<String> = sqlx::query_scalar(
            "SELECT event_key FROM ops.stream_events \
             WHERE stream = 'naive' AND seq > 0 ORDER BY seq",
        )
        .fetch_all(&mut *db.pool.acquire().await?)
        .await?;
        assert_eq!(seen_before, vec!["ne2"]);
        let cursor = ne2.seq;
        n1.commit().await?;

        let seen_after: Vec<String> = sqlx::query_scalar(
            "SELECT event_key FROM ops.stream_events \
             WHERE stream = 'naive' AND seq > $1 ORDER BY seq",
        )
        .bind(cursor)
        .fetch_all(&mut *db.pool.acquire().await?)
        .await?;
        assert!(
            seen_after.is_empty(),
            "bare sequence cursor must demonstrate the anomaly"
        );
        let committed: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.stream_events WHERE stream = 'naive'")
                .fetch_one(&mut *db.pool.acquire().await?)
                .await?;
        assert_eq!(
            committed, 2,
            "ne1 committed late behind the sequence cursor"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn aborted_late_transaction_is_never_applied_and_horizon_advances() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut conn = db.pool.acquire().await?;
        cps.create_checkpoint(&mut conn, "abort", json!({})).await?;

        let mut p1 = db.pool.begin().await?;
        let e1 = seed_event(&mut p1, "abort", "e1").await?;
        let mut p2 = db.pool.begin().await?;
        let e2 = seed_event(&mut p2, "abort", "e2").await?;
        p2.commit().await?;

        let pass1 = run_pass(&db.pool, "abort", 10).await?;
        assert!(pass1.processed.is_empty());
        let first_horizon = pass1.checkpoint.horizon_xmin;
        assert!(first_horizon <= e1.producer_xid);

        p1.rollback().await?;
        let pass2 = run_pass(&db.pool, "abort", 10).await?;
        assert_eq!(pass2.processed, vec!["e2"]);
        assert!(pass2.checkpoint.horizon_xmin > e2.producer_xid);
        assert!(pass2.checkpoint.horizon_xmin > first_horizon);
        assert_eq!(effect_keys(&mut conn, "abort").await?, vec!["e2"]);
        assert_eq!(effect_count(&mut conn, "abort").await?, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn three_tx_late_commits_and_seeded_permutation_process_in_sequence_order() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut conn = db.pool.acquire().await?;
        cps.create_checkpoint(&mut conn, "three", json!({})).await?;

        let mut producers = Vec::new();
        for idx in 1..=3 {
            let mut tx = db.pool.begin().await?;
            seed_event(&mut tx, "three", &format!("e{idx}")).await?;
            producers.push(Some(tx));
        }
        let mut processed = Vec::new();
        // Commit order 3, 2, 1 while insert order was 1, 2, 3.
        for idx in [2usize, 1, 0] {
            producers[idx]
                .take()
                .ok_or("producer missing")?
                .commit()
                .await?;
            let pass = run_pass(&db.pool, "three", 10).await?;
            processed.extend(pass.processed);
        }
        let final_pass = run_pass(&db.pool, "three", 10).await?;
        processed.extend(final_pass.processed);
        assert_eq!(processed, vec!["e1", "e2", "e3"]);
        assert_eq!(
            effect_keys(&mut conn, "three").await?,
            vec!["e1", "e2", "e3"]
        );

        // Seeded 5-producer commit permutation must still process xid/sequence order.
        cps.create_checkpoint(&mut conn, "seeded", json!({}))
            .await?;
        let mut producers = Vec::new();
        for idx in 1..=5 {
            let mut tx = db.pool.begin().await?;
            seed_event(&mut tx, "seeded", &format!("e{idx}")).await?;
            producers.push(Some(tx));
        }
        let permutation = [2usize, 0, 4, 3, 1];
        let mut seen = HashSet::new();
        let mut processed = Vec::new();
        for idx in permutation {
            assert!(seen.insert(idx));
            producers[idx]
                .take()
                .ok_or("producer missing")?
                .commit()
                .await?;
            let pass = run_pass(&db.pool, "seeded", 10).await?;
            processed.extend(pass.processed);
        }
        let final_pass = run_pass(&db.pool, "seeded", 10).await?;
        processed.extend(final_pass.processed);
        assert_eq!(
            processed,
            vec!["e1", "e2", "e3", "e4", "e5"],
            "commit visibility order must not skip or reorder xid order"
        );
        assert_eq!(
            effect_keys(&mut conn, "seeded").await?,
            vec!["e1", "e2", "e3", "e4", "e5"]
        );
        assert_eq!(effect_count(&mut conn, "seeded").await?, 5);
        Ok(())
    }
    .await;
    finish(db, result).await
}

fn seeded_permutation(mut state: u64, count: usize) -> Vec<usize> {
    let mut order: Vec<usize> = (0..count).collect();
    for i in (1..count).rev() {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let j = (state >> 33) as usize % (i + 1);
        order.swap(i, j);
    }
    order
}

#[tokio::test]
async fn deterministic_random_interleavings_never_skip_committed_work() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut conn = db.pool.acquire().await?;
        for seed in [11u64, 23, 37, 51] {
            let stream = format!("rand-{seed}");
            cps.create_checkpoint(&mut conn, &stream, json!({ "seed": seed }))
                .await?;
            let count = 6;
            let mut producers = Vec::new();
            for idx in 1..=count {
                let mut tx = db.pool.begin().await?;
                seed_event(&mut tx, &stream, &format!("e{idx}")).await?;
                producers.push(Some(tx));
            }
            let permutation = seeded_permutation(seed, count);
            let mut processed = Vec::new();
            for (step, idx) in permutation.into_iter().enumerate() {
                producers[idx]
                    .take()
                    .ok_or("producer missing")?
                    .commit()
                    .await?;
                if (step + seed as usize).is_multiple_of(2) {
                    let pass = run_pass(&db.pool, &stream, 3).await?;
                    processed.extend(pass.processed);
                }
            }
            processed.extend(drain_stream(&db.pool, &stream, 3).await?);
            let expected: Vec<String> = (1..=count).map(|i| format!("e{i}")).collect();
            assert_eq!(
                processed, expected,
                "seed {seed} must process every event once"
            );
            assert_eq!(effect_keys(&mut conn, &stream).await?, expected);
            assert_eq!(effect_count(&mut conn, &stream).await?, count as i64);
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn checkpoint_effect_atomicity_rollback_and_crash_replay_are_idempotent() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut conn = db.pool.acquire().await?;
        cps.create_checkpoint(&mut conn, "atomic", json!({ "v": 1 }))
            .await?;
        seed_committed_event(&db.pool, "atomic", "e1").await?;
        seed_committed_event(&db.pool, "atomic", "e2").await?;

        let before = checkpoint_row(&mut conn, "atomic").await?;
        let mut tx = begin_rr(&db.pool).await?;
        let batch = cps.read_visible(&mut tx, "atomic", 10).await?;
        assert_eq!(batch.events.len(), 2);
        for event in &batch.events {
            assert!(apply_effect(&mut tx, event).await?);
        }
        let staged = cps
            .commit_checkpoint(
                &mut tx,
                CheckpointAdvance {
                    stream: "atomic".to_string(),
                    expected_generation: batch.checkpoint.generation,
                    expected_horizon_xmin: batch.checkpoint.horizon_xmin,
                    snapshot_horizon_xmin: batch.horizon_xmin,
                    next_horizon_xmin: batch.next_horizon_xmin,
                    metadata: None,
                },
            )
            .await?;
        assert!(staged.horizon_xmin >= batch.checkpoint.horizon_xmin);
        assert_eq!(staged.generation, before.generation + 1);
        tx.rollback().await?;

        let after_rollback = checkpoint_row(&mut conn, "atomic").await?;
        assert_eq!(
            after_rollback, before,
            "rollback must leave checkpoint unchanged"
        );
        assert_eq!(effect_count(&mut conn, "atomic").await?, 0);

        // Commit effects and checkpoint atomically.
        let committed = run_pass(&db.pool, "atomic", 10).await?;
        assert_eq!(committed.processed, vec!["e1", "e2"]);
        assert_eq!(committed.inserted, 2);
        let committed_cp = checkpoint_row(&mut conn, "atomic").await?;
        assert_eq!(committed_cp, committed.checkpoint);
        assert_eq!(committed_cp.generation, before.generation + 1);
        assert_eq!(effect_keys(&mut conn, "atomic").await?, vec!["e1", "e2"]);

        // Crash replay: an effect committed before the checkpoint is replayed
        // idempotently (effect insert returns false, checkpoint advances).
        cps.create_checkpoint(&mut conn, "replay", json!({}))
            .await?;
        let event = seed_committed_event(&db.pool, "replay", "r1").await?;
        let mut pre = db.pool.begin().await?;
        assert!(apply_effect(&mut pre, &event).await?);
        pre.commit().await?;
        let pre_cp = checkpoint_row(&mut conn, "replay").await?;
        assert_eq!(
            pre_cp.horizon_xmin, 0,
            "crashed effect left checkpoint unchanged"
        );
        let replay = run_pass(&db.pool, "replay", 10).await?;
        assert_eq!(replay.processed, vec!["r1"]);
        assert_eq!(replay.inserted, 0, "replay must be idempotent");
        assert_eq!(effect_count(&mut conn, "replay").await?, 1);
        assert!(replay.checkpoint.horizon_xmin > event.producer_xid);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn concurrent_workers_have_single_checkpoint_winner_and_conflict_is_retryable() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut conn = db.pool.acquire().await?;
        cps.create_checkpoint(&mut conn, "race", json!({})).await?;
        seed_committed_event(&db.pool, "race", "e1").await?;
        seed_committed_event(&db.pool, "race", "e2").await?;

        let barrier_read = Arc::new(Barrier::new(2));
        let barrier_commit = Arc::new(Barrier::new(2));

        let pool_a = db.pool.clone();
        let pool_b = db.pool.clone();
        let br_a = Arc::clone(&barrier_read);
        let bc_a = Arc::clone(&barrier_commit);
        let br_b = Arc::clone(&barrier_read);
        let bc_b = Arc::clone(&barrier_commit);
        let worker_a = tokio::spawn(async move {
            let cps = CheckpointedStream::default();
            let mut tx = begin_rr(&pool_a).await.map_err(|e| e.to_string())?;
            let batch = cps
                .read_visible(&mut tx, "race", 10)
                .await
                .map_err(|e| e.to_string())?;
            br_a.wait().await;
            for event in &batch.events {
                apply_effect(&mut tx, event)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let cp = cps
                .commit_checkpoint(
                    &mut tx,
                    CheckpointAdvance {
                        stream: "race".to_string(),
                        expected_generation: batch.checkpoint.generation,
                        expected_horizon_xmin: batch.checkpoint.horizon_xmin,
                        snapshot_horizon_xmin: batch.horizon_xmin,
                        next_horizon_xmin: batch.next_horizon_xmin,
                        metadata: None,
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
            tx.commit().await.map_err(|e| e.to_string())?;
            bc_a.wait().await;
            Ok::<Checkpoint, String>(cp)
        });
        let worker_b = tokio::spawn(async move {
            let cps = CheckpointedStream::default();
            let mut tx = begin_rr(&pool_b).await.map_err(|e| e.to_string())?;
            let batch = cps
                .read_visible(&mut tx, "race", 10)
                .await
                .map_err(|e| e.to_string())?;
            br_b.wait().await;
            bc_b.wait().await;
            let result = cps
                .commit_checkpoint(
                    &mut tx,
                    CheckpointAdvance {
                        stream: "race".to_string(),
                        expected_generation: batch.checkpoint.generation,
                        expected_horizon_xmin: batch.checkpoint.horizon_xmin,
                        snapshot_horizon_xmin: batch.horizon_xmin,
                        next_horizon_xmin: batch.next_horizon_xmin,
                        metadata: None,
                    },
                )
                .await;
            let _ = tx.rollback().await;
            Ok::<Result<Checkpoint, (&'static str, bool)>, String>(
                result.map_err(|e| (e.code(), e.retryable())),
            )
        });

        let winner = worker_a.await.map_err(|e| e.to_string())??;
        let loser = worker_b.await.map_err(|e| e.to_string())??;
        let (code, retryable) = loser.expect_err("second worker must not advance checkpoint");
        assert_eq!(code, "runtime.checkpoint_conflict");
        assert!(
            retryable,
            "checkpoint conflicts must be explicitly retryable"
        );
        assert_eq!(winner.generation, 1);
        let stored = checkpoint_row(&mut conn, "race").await?;
        assert_eq!(stored.generation, 1);
        assert_eq!(stored.horizon_xmin, winner.horizon_xmin);
        assert_eq!(effect_keys(&mut conn, "race").await?, vec!["e1", "e2"]);

        // A retrying worker can make a fresh pass and advance again.
        let retry = run_pass(&db.pool, "race", 10).await?;
        assert!(retry.processed.is_empty());
        assert_eq!(retry.checkpoint.generation, 2);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn long_running_transaction_stalls_horizon_but_never_skips_committed_work() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::default();
        let mut conn = db.pool.acquire().await?;
        cps.create_checkpoint(&mut conn, "stall", json!({})).await?;

        let mut long_tx = db.pool.begin().await?;
        let long_xid: i64 = sqlx::query_scalar("SELECT txid_current()")
            .fetch_one(&mut *long_tx)
            .await?;
        let event = seed_committed_event(&db.pool, "stall", "e1").await?;
        assert!(event.producer_xid > long_xid);

        let stalled = run_pass(&db.pool, "stall", 10).await?;
        assert!(stalled.processed.is_empty());
        assert_eq!(stalled.batch.horizon_xmin, long_xid);
        assert_eq!(stalled.checkpoint.horizon_xmin, long_xid);
        assert_eq!(effect_count(&mut conn, "stall").await?, 0);

        long_tx.rollback().await?;
        let released = run_pass(&db.pool, "stall", 10).await?;
        assert_eq!(released.processed, vec!["e1"]);
        assert!(released.checkpoint.horizon_xmin > event.producer_xid);
        assert_eq!(effect_keys(&mut conn, "stall").await?, vec!["e1"]);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn bounded_batches_advance_safely_and_same_xid_batches_page_to_completion() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::new(CheckpointConfig { max_batch: 2 })?;
        let mut conn = db.pool.acquire().await?;
        cps.create_checkpoint(&mut conn, "batch", json!({})).await?;
        let e1 = seed_committed_event(&db.pool, "batch", "e1").await?;
        let e2 = seed_committed_event(&db.pool, "batch", "e2").await?;
        let e3 = seed_committed_event(&db.pool, "batch", "e3").await?;
        assert!(e1.producer_xid < e2.producer_xid);
        assert!(e2.producer_xid < e3.producer_xid);

        let first = run_pass(&db.pool, "batch", 2).await?;
        assert_eq!(first.processed, vec!["e1", "e2"]);
        assert!(first.batch.has_more);
        assert!(first.batch.next_page.is_some());
        assert_eq!(first.batch.next_horizon_xmin, e3.producer_xid);
        assert_eq!(first.checkpoint.horizon_xmin, e3.producer_xid);
        assert!(first.checkpoint.horizon_xmin < first.batch.horizon_xmin);

        let second = run_pass(&db.pool, "batch", 2).await?;
        assert_eq!(second.processed, vec!["e3"]);
        assert!(!second.batch.has_more);
        assert!(second.batch.next_page.is_none());
        assert_eq!(second.batch.next_horizon_xmin, second.batch.horizon_xmin);
        assert_eq!(
            effect_keys(&mut conn, "batch").await?,
            vec!["e1", "e2", "e3"]
        );

        // Same producer transaction with more events than the limit: page within
        // one snapshot, then commit one atomic checkpoint.
        cps.create_checkpoint(&mut conn, "same-xid", json!({}))
            .await?;
        let mut tx = db.pool.begin().await?;
        let first_event = seed_event(&mut tx, "same-xid", "s1").await?;
        let _ = seed_event(&mut tx, "same-xid", "s2").await?;
        let _ = seed_event(&mut tx, "same-xid", "s3").await?;
        tx.commit().await?;

        let mut tx = begin_rr(&db.pool).await?;
        let batch1 = cps.read_visible(&mut tx, "same-xid", 2).await?;
        assert_eq!(
            batch1
                .events
                .iter()
                .map(|e| e.event_key.as_str())
                .collect::<Vec<_>>(),
            vec!["s1", "s2"]
        );
        assert!(batch1.has_more);
        assert_eq!(batch1.next_horizon_xmin, first_event.producer_xid);
        let page = batch1.next_page.ok_or("page position required")?;
        let batch2 = cps.read_visible_page(&mut tx, "same-xid", page, 2).await?;
        assert_eq!(
            batch2
                .events
                .iter()
                .map(|e| e.event_key.as_str())
                .collect::<Vec<_>>(),
            vec!["s3"]
        );
        assert!(!batch2.has_more);
        assert_eq!(batch2.next_horizon_xmin, batch1.horizon_xmin);
        for event in batch1.events.iter().chain(batch2.events.iter()) {
            assert!(apply_effect(&mut tx, event).await?);
        }
        let cp = cps
            .commit_checkpoint(
                &mut tx,
                CheckpointAdvance {
                    stream: "same-xid".to_string(),
                    expected_generation: batch1.checkpoint.generation,
                    expected_horizon_xmin: batch1.checkpoint.horizon_xmin,
                    snapshot_horizon_xmin: batch1.horizon_xmin,
                    next_horizon_xmin: batch2.next_horizon_xmin,
                    metadata: None,
                },
            )
            .await?;
        tx.commit().await?;
        assert_eq!(cp.horizon_xmin, batch1.horizon_xmin);
        assert_eq!(
            effect_keys(&mut conn, "same-xid").await?,
            vec!["s1", "s2", "s3"]
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn checkpoint_validation_missing_state_and_metadata_bounds_are_loud() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let cps = CheckpointedStream::new(CheckpointConfig {
            max_batch: DEFAULT_CHECKPOINT_BATCH,
        })?;
        let mut conn = db.pool.acquire().await?;
        let mut tx = begin_rr(&db.pool).await?;
        let missing = cps.read_visible(&mut tx, "absent-stream-xyz", 10).await;
        match missing {
            Err(error) => {
                assert_eq!(error.code(), "runtime.checkpoint_missing");
                assert!(!error.retryable());
                assert!(!error.to_string().contains("absent-stream-xyz"));
            }
            Ok(_) => return Err("missing checkpoint must be an explicit error".into()),
        }
        tx.rollback().await?;

        // Non-repeatable-read connections are rejected loudly.
        let mut read_committed = db.pool.begin().await?;
        let error = cps
            .read_visible(&mut read_committed, "missing", 10)
            .await
            .expect_err("read_visible requires REPEATABLE READ");
        assert_eq!(error.code(), "runtime.invalid_isolation");
        read_committed.rollback().await?;

        let cp = cps
            .create_checkpoint(&mut conn, "valid", json!({ "consumer": "test", "v": 1 }))
            .await?;
        assert_eq!(cp.horizon_xmin, 0);
        assert_eq!(cp.generation, 0);
        assert_eq!(cp.metadata, json!({ "consumer": "test", "v": 1 }));

        let duplicate = cps
            .create_checkpoint(&mut conn, "valid", json!({}))
            .await
            .expect_err("duplicate create must be explicit");
        assert_eq!(duplicate.code(), "runtime.conflict");
        assert!(!duplicate.retryable());

        for (limit, expected) in [
            (0usize, "runtime.invalid_batch_size"),
            (MAX_CHECKPOINT_BATCH + 1, "runtime.invalid_batch_size"),
        ] {
            let error = cps
                .read_visible(&mut conn, "valid", limit)
                .await
                .expect_err("invalid limit must be rejected");
            assert_eq!(error.code(), expected);
        }
        let empty_stream = cps
            .create_checkpoint(&mut conn, "", json!({}))
            .await
            .expect_err("empty stream");
        assert_eq!(empty_stream.code(), "runtime.invalid_stream");
        let long_stream = cps
            .create_checkpoint(&mut conn, &"s".repeat(256), json!({}))
            .await
            .expect_err("long stream");
        assert_eq!(long_stream.code(), "runtime.invalid_stream");
        let malformed_metadata = cps
            .create_checkpoint(&mut conn, "bad-meta", json!(["not", "an", "object"]))
            .await
            .expect_err("metadata must be an object");
        assert_eq!(malformed_metadata.code(), "runtime.invalid_metadata");
        let huge_metadata = cps
            .create_checkpoint(
                &mut conn,
                "huge-meta",
                json!({ "blob": "x".repeat(MAX_METADATA_BYTES + 1024) }),
            )
            .await
            .expect_err("metadata size is bounded");
        assert_eq!(huge_metadata.code(), "runtime.invalid_metadata");
        let huge_payload = cps
            .append_event(
                &mut conn,
                NewStreamEvent::new(
                    "valid",
                    "too-big",
                    json!({ "blob": "x".repeat(MAX_METADATA_BYTES + 1024) }),
                ),
            )
            .await
            .expect_err("event payload size is bounded");
        assert_eq!(huge_payload.code(), "runtime.invalid_payload_size");
        let bad_key = cps
            .append_event(&mut conn, NewStreamEvent::new("valid", " ", json!({})))
            .await
            .expect_err("event key must not be empty");
        assert_eq!(bad_key.code(), "runtime.invalid_event_key");

        // Duplicate producer key is idempotent and returns the existing event.
        let first = seed_event(&mut conn, "valid", "k1").await?;
        let duplicate_event = seed_event(&mut conn, "valid", "k1").await?;
        assert_eq!(first.seq, duplicate_event.seq);

        // Malformed checkpoint transitions and stale CAS are explicit.
        let backwards = cps
            .commit_checkpoint(
                &mut conn,
                CheckpointAdvance {
                    stream: "valid".to_string(),
                    expected_generation: 0,
                    expected_horizon_xmin: 0,
                    snapshot_horizon_xmin: 10,
                    next_horizon_xmin: 0,
                    metadata: None,
                },
            )
            .await;
        assert!(backwards.is_ok(), "non-decreasing horizon is allowed");
        let backwards = cps
            .commit_checkpoint(
                &mut conn,
                CheckpointAdvance {
                    stream: "valid".to_string(),
                    expected_generation: 1,
                    expected_horizon_xmin: 0,
                    snapshot_horizon_xmin: 10,
                    next_horizon_xmin: 0,
                    metadata: None,
                },
            )
            .await;
        assert!(backwards.is_ok());

        let current = cps.checkpoint(&mut conn, "valid").await?;
        assert_eq!(current.generation, 2);
        let beyond_snapshot = cps
            .commit_checkpoint(
                &mut conn,
                CheckpointAdvance {
                    stream: "valid".to_string(),
                    expected_generation: current.generation,
                    expected_horizon_xmin: current.horizon_xmin,
                    snapshot_horizon_xmin: 5,
                    next_horizon_xmin: 6,
                    metadata: None,
                },
            )
            .await
            .expect_err("cannot advance past captured snapshot horizon");
        assert_eq!(beyond_snapshot.code(), "runtime.invalid_checkpoint");

        let stale_generation = cps
            .commit_checkpoint(
                &mut conn,
                CheckpointAdvance {
                    stream: "valid".to_string(),
                    expected_generation: current.generation - 1,
                    expected_horizon_xmin: current.horizon_xmin,
                    snapshot_horizon_xmin: current.horizon_xmin + 10,
                    next_horizon_xmin: current.horizon_xmin + 1,
                    metadata: None,
                },
            )
            .await
            .expect_err("stale CAS must conflict");
        assert_eq!(stale_generation.code(), "runtime.checkpoint_conflict");
        assert!(stale_generation.retryable());

        let moved_metadata = cps
            .commit_checkpoint(
                &mut conn,
                CheckpointAdvance {
                    stream: "valid".to_string(),
                    expected_generation: current.generation,
                    expected_horizon_xmin: current.horizon_xmin,
                    snapshot_horizon_xmin: current.horizon_xmin,
                    next_horizon_xmin: current.horizon_xmin,
                    metadata: Some(json!({ "v": 2 })),
                },
            )
            .await?;
        assert_eq!(moved_metadata.generation, current.generation + 1);
        assert_eq!(moved_metadata.metadata, json!({ "v": 2 }));

        // Deleting checkpoint state must fail loudly, never silently restart at zero.
        sqlx::query("DELETE FROM ops.checkpoints WHERE stream = 'valid'")
            .execute(&mut *conn)
            .await?;
        let mut tx = begin_rr(&db.pool).await?;
        let gone = cps
            .read_visible(&mut tx, "valid", 10)
            .await
            .expect_err("deleted checkpoint must be an explicit error");
        assert_eq!(gone.code(), "runtime.checkpoint_missing");
        tx.rollback().await?;

        // Invalid config is rejected.
        let bad_config = CheckpointedStream::new(CheckpointConfig { max_batch: 0 })
            .expect_err("zero batch limit invalid");
        assert_eq!(bad_config.code(), "runtime.invalid_config");
        let bad_config = CheckpointedStream::new(CheckpointConfig {
            max_batch: MAX_CHECKPOINT_BATCH + 1,
        })
        .expect_err("oversized batch limit invalid");
        assert_eq!(bad_config.code(), "runtime.invalid_config");
        Ok(())
    }
    .await;
    finish(db, result).await
}

async fn protocol_a_effect(
    conn: &mut PgConnection,
    kind: &str,
    task_id: i64,
) -> Result<bool, sqlx::Error> {
    let dedupe_key = format!("{kind}:{task_id}");
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO ops.outbox (topic, payload, dedupe_key) \
         VALUES ('protocol.a.effect', $1, $2) \
         ON CONFLICT (topic, dedupe_key) DO NOTHING RETURNING id",
    )
    .bind(json!({ "kind": kind, "task_id": task_id }))
    .bind(dedupe_key)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(inserted.is_some())
}

async fn protocol_a_effect_count(conn: &mut PgConnection, kind: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT count(*) FROM ops.outbox \
         WHERE topic = 'protocol.a.effect' AND payload->>'kind' = $1",
    )
    .bind(kind)
    .fetch_one(&mut *conn)
    .await
}

#[tokio::test]
async fn protocol_a_late_commit_claims_effects_atomicity_and_crash_replay() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;

        // Producer 1 inserts task 1 and stays open; producer 2 inserts/commits task 2.
        let mut p1 = db.pool.begin().await?;
        let task1 = queue
            .enqueue(&mut *p1, NewTask::new("dur2.a", json!({ "n": 1 })))
            .await?;
        assert_eq!(task1.id(), 1);
        let mut p2 = db.pool.begin().await?;
        let task2 = queue
            .enqueue(&mut *p2, NewTask::new("dur2.a", json!({ "n": 2 })))
            .await?;
        p2.commit().await?;

        let first = queue
            .claim(&mut conn, "dur2.a", Duration::from_secs(30), 10)
            .await?;
        assert_eq!(
            first.len(),
            1,
            "uncommitted task 1 is invisible until commit"
        );
        assert_eq!(first[0].lease.task_id, task2.id());
        let mut tx = db.pool.begin().await?;
        assert!(protocol_a_effect(&mut tx, "dur2.a", task2.id()).await?);
        queue
            .complete(&mut *tx, &first[0].lease, Completion::done())
            .await?;
        tx.commit().await?;

        p1.commit().await?;
        let second = queue
            .claim(&mut conn, "dur2.a", Duration::from_secs(30), 10)
            .await?;
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].lease.task_id, task1.id());
        let mut tx = db.pool.begin().await?;
        assert!(protocol_a_effect(&mut tx, "dur2.a", task1.id()).await?);
        queue
            .complete(&mut *tx, &second[0].lease, Completion::done())
            .await?;
        tx.commit().await?;
        assert_eq!(protocol_a_effect_count(&mut conn, "dur2.a").await?, 2);

        // Crash before completion commit rolls back the effect and leaves the task
        // claimed; lease expiry reclaims with a new fencing token and stale replay
        // is rejected.
        let crash_task = queue
            .enqueue(
                &mut *conn,
                NewTask::new("dur2.crash", json!({})).max_attempts(3),
            )
            .await?;
        let claimed = queue
            .claim(&mut conn, "dur2.crash", Duration::from_millis(150), 1)
            .await?;
        let stale: Lease = claimed[0].lease;
        let mut crashed = db.pool.begin().await?;
        assert!(protocol_a_effect(&mut crashed, "dur2.crash", crash_task.id()).await?);
        queue
            .complete(&mut *crashed, &stale, Completion::done())
            .await?;
        crashed.rollback().await?;
        assert_eq!(protocol_a_effect_count(&mut conn, "dur2.crash").await?, 0);
        let status: String = sqlx::query_scalar("SELECT status FROM ops.tasks WHERE id = $1")
            .bind(crash_task.id())
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(status, "claimed");

        tokio::time::sleep(Duration::from_millis(220)).await;
        let reclaimed = queue.reclaim_expired(&mut conn, "dur2.crash", 10).await?;
        assert_eq!(reclaimed.requeued, 1);
        let fresh = queue
            .claim(&mut conn, "dur2.crash", Duration::from_secs(30), 1)
            .await?;
        assert_eq!(fresh.len(), 1);
        assert!(fresh[0].lease.fencing_token > stale.fencing_token);
        let stale_complete = queue.complete(&mut *conn, &stale, Completion::done()).await;
        assert_eq!(
            stale_complete.expect_err("stale lease must fail").code(),
            "runtime.stale_lease"
        );
        let mut tx = db.pool.begin().await?;
        assert!(protocol_a_effect(&mut tx, "dur2.crash", crash_task.id()).await?);
        queue
            .complete(&mut *tx, &fresh[0].lease, Completion::done())
            .await?;
        tx.commit().await?;
        assert_eq!(protocol_a_effect_count(&mut conn, "dur2.crash").await?, 1);
        let final_status: String = sqlx::query_scalar("SELECT status FROM ops.tasks WHERE id = $1")
            .bind(crash_task.id())
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(final_status, "done");

        // An unrelated long-running transaction does not block row-state claims.
        let mut long_tx = db.pool.begin().await?;
        let _: i64 = sqlx::query_scalar("SELECT txid_current()")
            .fetch_one(&mut *long_tx)
            .await?;
        let mut producer = db.pool.begin().await?;
        queue
            .enqueue(&mut *producer, NewTask::new("dur2.long", json!({})))
            .await?;
        producer.commit().await?;
        let claimed = queue
            .claim(&mut conn, "dur2.long", Duration::from_secs(30), 1)
            .await?;
        assert_eq!(claimed.len(), 1);
        queue
            .complete(&mut conn, &claimed[0].lease, Completion::done())
            .await?;
        long_tx.rollback().await?;
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn protocol_a_seeded_interleavings_and_concurrent_workers_never_skip_or_duplicate(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;
        let count = 5;
        let mut producers = Vec::new();
        for idx in 1..=count {
            let mut tx = db.pool.begin().await?;
            queue
                .enqueue(&mut *tx, NewTask::new("dur2.seed", json!({ "n": idx })))
                .await?;
            producers.push(Some(tx));
        }
        let mut processed: Vec<i64> = Vec::new();
        for idx in seeded_permutation(99, count) {
            producers[idx]
                .take()
                .ok_or("producer missing")?
                .commit()
                .await?;
            loop {
                let claimed = queue
                    .claim(&mut conn, "dur2.seed", Duration::from_secs(30), 10)
                    .await?;
                if claimed.is_empty() {
                    break;
                }
                for item in claimed {
                    let mut tx = db.pool.begin().await?;
                    protocol_a_effect(&mut tx, "dur2.seed", item.lease.task_id).await?;
                    queue
                        .complete(&mut *tx, &item.lease, Completion::done())
                        .await?;
                    tx.commit().await?;
                    processed.push(item.lease.task_id);
                }
            }
        }
        assert_eq!(processed.len(), count);
        assert_eq!(
            protocol_a_effect_count(&mut conn, "dur2.seed").await?,
            count as i64
        );
        let unprocessed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind = 'dur2.seed' AND status <> 'done'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(unprocessed, 0);

        // Concurrent workers on a committed backlog: every task completes once.
        let mut producer = db.pool.begin().await?;
        for idx in 0..12 {
            queue
                .enqueue(
                    &mut *producer,
                    NewTask::new("dur2.concurrent", json!({ "n": idx })),
                )
                .await?;
        }
        producer.commit().await?;
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let pool = db.pool.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let queue = TaskQueue::default();
                let mut conn = pool.acquire().await.map_err(|e| e.to_string())?;
                barrier.wait().await;
                loop {
                    let claimed = queue
                        .claim(&mut *conn, "dur2.concurrent", Duration::from_secs(30), 2)
                        .await
                        .map_err(|e| e.to_string())?;
                    if claimed.is_empty() {
                        break;
                    }
                    for item in claimed {
                        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
                        protocol_a_effect(&mut tx, "dur2.concurrent", item.lease.task_id)
                            .await
                            .map_err(|e| e.to_string())?;
                        queue
                            .complete(&mut *tx, &item.lease, Completion::done())
                            .await
                            .map_err(|e| e.to_string())?;
                        tx.commit().await.map_err(|e| e.to_string())?;
                    }
                }
                Ok::<(), String>(())
            }));
        }
        for handle in handles {
            handle.await.map_err(|e| e.to_string())??;
        }
        assert_eq!(
            protocol_a_effect_count(&mut conn, "dur2.concurrent").await?,
            12
        );
        let not_done: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind = 'dur2.concurrent' AND status <> 'done'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(not_done, 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

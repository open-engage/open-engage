#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::explicit_auto_deref
)]

//! DUR-001 durable runtime integration tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test durable_runtime -- --test-threads=1

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use open_engage_storage::durable::{
    backoff_delay, BackoffPolicy, Completion, EnqueueOutcome, FailOutcome, Failure, Lease,
    NewOutbox, NewTask, Outbox, RuntimeConfig, RuntimeError, TaskQueue,
};
use open_engage_testkit::TestDb;
use serde_json::json;
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn finish(db: TestDb, result: TestResult) -> TestResult {
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

fn retry_config() -> RuntimeConfig {
    RuntimeConfig {
        backoff: BackoffPolicy {
            base: Duration::from_millis(150),
            cap: Duration::from_millis(300),
        },
        ..RuntimeConfig::default()
    }
}

#[tokio::test]
async fn concurrent_claims_never_double_claim_and_complete_has_one_winner() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;

        let mut enqueued = Vec::new();
        let mut tx = db.pool.begin().await?;
        for n in 0..10_i64 {
            let outcome = queue
                .enqueue(&mut *tx, NewTask::new("job", json!({ "n": n })))
                .await?;
            enqueued.push(outcome.id());
        }
        tx.commit().await?;

        // Hold the first claim open so its rows stay locked; a concurrent
        // claimer must skip locked rows and return a disjoint batch.
        let mut first_tx = db.pool.begin().await?;
        let first = queue
            .claim(&mut *first_tx, "job", Duration::from_secs(30), 4)
            .await?;
        assert_eq!(first.len(), 4);
        let mut second_tx = db.pool.begin().await?;
        let second = queue
            .claim(&mut *second_tx, "job", Duration::from_secs(30), 4)
            .await?;
        assert_eq!(second.len(), 4);

        let first_ids: HashSet<i64> = first.iter().map(|c| c.lease.task_id).collect();
        let second_ids: HashSet<i64> = second.iter().map(|c| c.lease.task_id).collect();
        assert!(
            first_ids.is_disjoint(&second_ids),
            "SKIP LOCKED claims must never overlap"
        );
        for claimed in first.iter().chain(second.iter()) {
            assert_eq!(claimed.lease.fencing_token, 1);
            assert_eq!(claimed.attempts, 1);
            assert!(claimed.lease.lease_id != Uuid::nil());
        }
        first_tx.commit().await?;
        second_tx.commit().await?;

        let rest = queue
            .claim(&mut *conn, "job", Duration::from_secs(30), 4)
            .await?;
        assert_eq!(rest.len(), 2);
        let mut all: Vec<i64> = first_ids
            .into_iter()
            .chain(second_ids)
            .chain(rest.iter().map(|c| c.lease.task_id))
            .collect();
        all.sort_unstable();
        enqueued.sort_unstable();
        assert_eq!(all, enqueued);

        // Many workers racing on a fresh kind: every task is claimed once.
        let parallel_total = 24_i64;
        let mut tx = db.pool.begin().await?;
        for n in 0..parallel_total {
            queue
                .enqueue(&mut *tx, NewTask::new("parallel", json!({ "n": n })))
                .await?;
        }
        tx.commit().await?;

        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let pool = db.pool.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let queue = TaskQueue::default();
                let mut conn = pool.acquire().await.map_err(|e| format!("acquire: {e}"))?;
                barrier.wait().await;
                let mut ids = Vec::new();
                loop {
                    let claimed = queue
                        .claim(&mut *conn, "parallel", Duration::from_secs(30), 3)
                        .await
                        .map_err(|e| format!("claim: {e}"))?;
                    if claimed.is_empty() {
                        break;
                    }
                    ids.extend(claimed.into_iter().map(|c| c.lease.task_id));
                }
                Ok::<Vec<i64>, String>(ids)
            }));
        }
        let mut claimed_all = Vec::new();
        for handle in handles {
            let ids = handle.await.map_err(|e| format!("join: {e}"))??;
            claimed_all.extend(ids);
        }
        let unique: HashSet<i64> = claimed_all.iter().copied().collect();
        assert_eq!(
            claimed_all.len(),
            parallel_total as usize,
            "each task must be claimed exactly once"
        );
        assert_eq!(unique.len(), claimed_all.len());

        // Two completers racing with the same lease: exactly one wins.
        let mut tx = db.pool.begin().await?;
        queue
            .enqueue(&mut *tx, NewTask::new("single", json!({})))
            .await?;
        tx.commit().await?;
        let claimed = queue
            .claim(&mut *conn, "single", Duration::from_secs(30), 1)
            .await?;
        let lease = claimed
            .first()
            .ok_or("single task must be claimable")?
            .lease;
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let pool = db.pool.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let queue = TaskQueue::default();
                let mut tx = pool.begin().await.map_err(|e| format!("begin: {e}"))?;
                barrier.wait().await;
                match queue.complete(&mut *tx, &lease, Completion::done()).await {
                    Ok(()) => {
                        tx.commit().await.map_err(|e| format!("commit: {e}"))?;
                        Ok::<bool, String>(true)
                    }
                    Err(RuntimeError::StaleLease { .. }) => {
                        tx.rollback().await.map_err(|e| format!("rollback: {e}"))?;
                        Ok(false)
                    }
                    Err(other) => Err(other.to_string()),
                }
            }));
        }
        let mut winners = 0;
        for handle in handles {
            if handle.await.map_err(|e| format!("join: {e}"))?? {
                winners += 1;
            }
        }
        assert_eq!(winners, 1, "only one completer may succeed");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn lease_expiry_reclaim_invalidates_stale_worker_and_token_increments() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;
        let outbox = Outbox::default();

        let mut tx = db.pool.begin().await?;
        let task = queue
            .enqueue(
                &mut *tx,
                NewTask::new("lease.job", json!({ "n": 1 })).max_attempts(3),
            )
            .await?;
        let task_id = task.id();
        tx.commit().await?;

        let claimed = queue
            .claim(&mut *conn, "lease.job", Duration::from_millis(120), 1)
            .await?;
        let stale = claimed.first().ok_or("task must be claimed")?.lease;
        assert_eq!(stale.fencing_token, 1);
        tokio::time::sleep(Duration::from_millis(220)).await;

        let reclaimed = queue.reclaim_expired(&mut *conn, "lease.job", 10).await?;
        assert_eq!(reclaimed.requeued, 1);
        assert_eq!(reclaimed.dead, 0);

        let (status, lease_id, lease_until, token, attempts): (
            String,
            Option<Uuid>,
            Option<chrono::DateTime<Utc>>,
            i64,
            i32,
        ) = sqlx::query_as(
            "SELECT status, lease_id, lease_until, fencing_token, attempts \
             FROM ops.tasks WHERE id = $1",
        )
        .bind(task_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(status, "pending");
        assert_eq!(lease_id, None);
        assert_eq!(lease_until, None);
        assert_eq!(attempts, 1);
        assert!(
            token > stale.fencing_token,
            "lease expiry reclaim must increment fencing token: {token}"
        );

        // A stale worker cannot complete (or emit outbox), fail, or extend.
        let stale_complete = queue
            .complete(
                &mut *conn,
                &stale,
                Completion::with_outbox(vec![NewOutbox::new(
                    "lease.effect",
                    json!({ "stale": true }),
                )]),
            )
            .await;
        assert!(matches!(
            stale_complete,
            Err(RuntimeError::StaleLease { task_id: id }) if id == task_id
        ));
        let stale_fail = queue
            .fail(&mut *conn, &stale, Failure::transient("stale"))
            .await;
        assert!(matches!(stale_fail, Err(RuntimeError::StaleLease { .. })));
        let stale_extend = queue
            .extend(&mut *conn, &stale, Duration::from_secs(10))
            .await;
        assert!(matches!(stale_extend, Err(RuntimeError::StaleLease { .. })));
        let stale_effects: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'lease.effect'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(stale_effects, 0);

        // Reclaim happens again before a new claim: the old token stays invalid.
        let fresh = queue
            .claim(&mut *conn, "lease.job", Duration::from_secs(30), 1)
            .await?;
        let fresh_claimed = fresh.first().ok_or("reclaimed task must be claimable")?;
        assert!(fresh_claimed.lease.fencing_token > token);
        assert_eq!(fresh_claimed.attempts, 2);
        assert!(fresh_claimed.lease.lease_id != stale.lease_id);
        let stale_after_claim = queue.complete(&mut *conn, &stale, Completion::done()).await;
        assert!(matches!(
            stale_after_claim,
            Err(RuntimeError::StaleLease { .. })
        ));

        // Extend works for the live lease, and completing ends ownership.
        let extended = queue
            .extend(&mut *conn, &fresh_claimed.lease, Duration::from_secs(60))
            .await?;
        assert_eq!(extended, fresh_claimed.lease);
        queue
            .complete(&mut *conn, &fresh_claimed.lease, Completion::done())
            .await?;
        let after_complete = queue
            .extend(&mut *conn, &fresh_claimed.lease, Duration::from_secs(60))
            .await;
        assert!(matches!(
            after_complete,
            Err(RuntimeError::StaleLease { .. })
        ));
        let final_status: String = sqlx::query_scalar("SELECT status FROM ops.tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(final_status, "done");

        // Lease expiry at max attempts transitions to dead, not pending.
        let mut tx = db.pool.begin().await?;
        let dead_task = queue
            .enqueue(
                &mut *tx,
                NewTask::new("lease.dead", json!({})).max_attempts(1),
            )
            .await?;
        let dead_id = dead_task.id();
        tx.commit().await?;
        let claimed = queue
            .claim(&mut *conn, "lease.dead", Duration::from_millis(80), 1)
            .await?;
        let dead_lease = claimed.first().ok_or("task must be claimed")?.lease;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let reclaimed = queue.reclaim_expired(&mut *conn, "lease.dead", 10).await?;
        assert_eq!(reclaimed.requeued, 0);
        assert_eq!(reclaimed.dead, 1);
        let dead_status: (String, i64) =
            sqlx::query_as("SELECT status, fencing_token FROM ops.tasks WHERE id = $1")
                .bind(dead_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(dead_status.0, "dead");
        assert!(dead_status.1 > dead_lease.fencing_token);
        let none = queue
            .claim(&mut *conn, "lease.dead", Duration::from_secs(30), 1)
            .await?;
        assert!(none.is_empty());
        let outbox_reclaim = outbox
            .reclaim_expired(&mut *conn, "lease.effect", 10)
            .await?;
        assert_eq!(outbox_reclaim.requeued + outbox_reclaim.dead, 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn fail_backoff_reschedules_and_max_attempts_goes_dead() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let config = retry_config();
        let queue = TaskQueue::new(config)?;
        let mut conn = db.pool.acquire().await?;

        let mut tx = db.pool.begin().await?;
        let task = queue
            .enqueue(
                &mut *tx,
                NewTask::new("retry.job", json!({})).max_attempts(4),
            )
            .await?;
        let task_id = task.id();
        tx.commit().await?;

        let lease1 = queue
            .claim(&mut *conn, "retry.job", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing claim")?
            .lease;
        let before: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *conn)
            .await?;
        let outcome = queue
            .fail(&mut *conn, &lease1, Failure::transient("transient-1"))
            .await?;
        let expected1 = backoff_delay(1, config.backoff);
        let due1 = match outcome {
            FailOutcome::Retried { due_at } => due_at,
            FailOutcome::Dead => return Err("attempt 1 must retry".into()),
        };
        assert_eq!(expected1, Duration::from_millis(150));
        let delay1 = due1 - before;
        assert!(
            delay1 >= chrono::Duration::milliseconds(100)
                && delay1 <= chrono::Duration::milliseconds(1000),
            "unexpected attempt-1 backoff delay: {delay1:?}"
        );

        let (status, lease_id, last_error, attempts): (String, Option<Uuid>, Option<String>, i32) =
            sqlx::query_as(
                "SELECT status, lease_id, last_error, attempts FROM ops.tasks WHERE id = $1",
            )
            .bind(task_id)
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(status, "pending");
        assert_eq!(lease_id, None);
        assert_eq!(last_error.as_deref(), Some("transient-1"));
        assert_eq!(attempts, 1);
        let not_due = queue
            .claim(&mut *conn, "retry.job", Duration::from_secs(30), 1)
            .await?;
        assert!(not_due.is_empty(), "backoff must delay the next claim");

        tokio::time::sleep(Duration::from_millis(200)).await;
        let lease2 = queue
            .claim(&mut *conn, "retry.job", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing second claim")?
            .lease;
        assert_eq!(lease2.fencing_token, lease1.fencing_token + 1);
        let before2: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *conn)
            .await?;
        let outcome = queue
            .fail(&mut *conn, &lease2, Failure::transient("transient-2"))
            .await?;
        let expected2 = backoff_delay(2, config.backoff);
        assert_eq!(expected2, Duration::from_millis(300));
        let due2 = match outcome {
            FailOutcome::Retried { due_at } => due_at,
            FailOutcome::Dead => return Err("attempt 2 must retry".into()),
        };
        let delay2 = due2 - before2;
        assert!(
            delay2 >= chrono::Duration::milliseconds(200)
                && delay2 <= chrono::Duration::milliseconds(1500),
            "attempt-2 backoff must grow and cap: {delay2:?}"
        );

        tokio::time::sleep(Duration::from_millis(350)).await;
        let lease3 = queue
            .claim(&mut *conn, "retry.job", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing third claim")?
            .lease;
        assert_eq!(lease3.fencing_token, lease2.fencing_token + 1);
        let before3: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *conn)
            .await?;
        let outcome = queue
            .fail(&mut *conn, &lease3, Failure::transient("transient-3"))
            .await?;
        let after3: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *conn)
            .await?;
        let expected3 = backoff_delay(3, config.backoff);
        // 150ms * 2^(3-1) = 600ms is above the 300ms cap.
        assert_eq!(expected3, Duration::from_millis(300));
        let due3 = match outcome {
            FailOutcome::Retried { due_at } => due_at,
            FailOutcome::Dead => return Err("attempt 3 must retry".into()),
        };
        assert!(
            due3 > before3,
            "capped retry must be scheduled in the future"
        );
        assert!(
            due3 <= after3 + chrono::Duration::milliseconds(300),
            "attempt-3 backoff must not exceed the 300ms cap: {due3:?} vs {after3:?}"
        );
        assert!(
            due3 < before3 + chrono::Duration::milliseconds(600),
            "attempt-3 backoff must be capped below the uncapped 600ms delay"
        );

        tokio::time::sleep(Duration::from_millis(350)).await;
        let lease4 = queue
            .claim(&mut *conn, "retry.job", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing fourth claim")?
            .lease;
        assert_eq!(lease4.fencing_token, lease3.fencing_token + 1);
        let outcome = queue
            .fail(&mut *conn, &lease4, Failure::transient("transient-4"))
            .await?;
        assert!(matches!(outcome, FailOutcome::Dead));
        let (status, last_error, attempts, max_attempts): (String, Option<String>, i32, i32) =
            sqlx::query_as(
                "SELECT status, last_error, attempts, max_attempts FROM ops.tasks WHERE id = $1",
            )
            .bind(task_id)
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(status, "dead");
        assert_eq!(last_error.as_deref(), Some("transient-4"));
        assert_eq!((attempts, max_attempts), (4, 4));
        let exhausted = queue
            .claim(&mut *conn, "retry.job", Duration::from_secs(30), 1)
            .await?;
        assert!(exhausted.is_empty());

        // Permanent failure transitions to dead without retry.
        let mut tx = db.pool.begin().await?;
        let perm = queue
            .enqueue(
                &mut *tx,
                NewTask::new("retry.permanent", json!({})).max_attempts(5),
            )
            .await?;
        let perm_id = perm.id();
        tx.commit().await?;
        let perm_lease = queue
            .claim(&mut *conn, "retry.permanent", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing permanent claim")?
            .lease;
        let outcome = queue
            .fail(&mut *conn, &perm_lease, Failure::permanent("invalid-input"))
            .await?;
        assert!(matches!(outcome, FailOutcome::Dead));
        let perm_status: (String, Option<String>) =
            sqlx::query_as("SELECT status, last_error FROM ops.tasks WHERE id = $1")
                .bind(perm_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(perm_status.0, "dead");
        assert_eq!(perm_status.1.as_deref(), Some("invalid-input"));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn timers_are_tasks_ordered_by_priority_and_due_at_and_gated_by_due_at() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;
        let now = Utc::now();

        let mut tx = db.pool.begin().await?;
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("timer.workflow", json!({ "at": "third" }))
                    .due_at(now - chrono::Duration::seconds(1)),
            )
            .await?;
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("timer.workflow", json!({ "at": "first" }))
                    .due_at(now - chrono::Duration::seconds(3)),
            )
            .await?;
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("timer.workflow", json!({ "at": "second" }))
                    .due_at(now - chrono::Duration::seconds(2)),
            )
            .await?;
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("timer.workflow", json!({ "at": "future" }))
                    .due_at(now + chrono::Duration::hours(1)),
            )
            .await?;
        // Priority is applied before due_at, matching the claim index.
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("priority.job", json!({ "p": "low" }))
                    .priority(0)
                    .due_at(now - chrono::Duration::seconds(5)),
            )
            .await?;
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("priority.job", json!({ "p": "high" }))
                    .priority(10)
                    .due_at(now - chrono::Duration::seconds(1)),
            )
            .await?;
        // Soon but not yet due.
        queue
            .enqueue(
                &mut *tx,
                NewTask::new("timer.soon", json!({}))
                    .due_at(Utc::now() + chrono::Duration::milliseconds(250)),
            )
            .await?;
        tx.commit().await?;

        let due = queue
            .claim(&mut *conn, "timer.workflow", Duration::from_secs(30), 10)
            .await?;
        let labels: Vec<String> = due
            .iter()
            .map(|c| c.payload["at"].as_str().unwrap_or("").to_string())
            .collect();
        assert_eq!(labels, vec!["first", "second", "third"]);
        for claimed in &due {
            assert_eq!(claimed.attempts, 1);
            assert_eq!(claimed.lease.fencing_token, 1);
        }
        let still_future = queue
            .claim(&mut *conn, "timer.workflow", Duration::from_secs(30), 10)
            .await?;
        assert!(still_future.is_empty(), "future timer must not be claimed");

        let prioritised = queue
            .claim(&mut *conn, "priority.job", Duration::from_secs(30), 10)
            .await?;
        let priorities: Vec<String> = prioritised
            .iter()
            .map(|c| c.payload["p"].as_str().unwrap_or("").to_string())
            .collect();
        assert_eq!(priorities, vec!["high", "low"]);

        let early = queue
            .claim(&mut *conn, "timer.soon", Duration::from_secs(30), 10)
            .await?;
        assert!(early.is_empty(), "timer must not be claimed before due_at");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let due_later = queue
            .claim(&mut *conn, "timer.soon", Duration::from_secs(30), 10)
            .await?;
        assert_eq!(due_later.len(), 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn complete_writes_outbox_in_same_transaction_and_rolls_back_atomically() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;

        // Enqueue task and outbox atomically with a domain write shape.
        let mut tx = db.pool.begin().await?;
        let task = queue
            .enqueue(&mut *tx, NewTask::new("atomic.job", json!({ "n": 7 })))
            .await?;
        let task_id = task.id();
        let produced = Outbox::default()
            .enqueue(&mut *tx, NewOutbox::new("domain.event", json!({ "id": 7 })))
            .await?;
        assert!(matches!(produced, EnqueueOutcome::Enqueued(_)));
        tx.commit().await?;

        let lease = queue
            .claim(&mut *conn, "atomic.job", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing claim")?
            .lease;

        // Stale token cannot complete or emit the downstream outbox row.
        let stale = Lease {
            fencing_token: lease.fencing_token + 1,
            ..lease
        };
        let mut bad_tx = db.pool.begin().await?;
        let stale_result = queue
            .complete(
                &mut *bad_tx,
                &stale,
                Completion::with_outbox(vec![NewOutbox::new("stale.event", json!({ "n": 7 }))]),
            )
            .await;
        assert!(matches!(stale_result, Err(RuntimeError::StaleLease { .. })));
        bad_tx.rollback().await?;
        let stale_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'stale.event'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(stale_rows, 0);

        // Complete + outbox write in one transaction, then roll back: neither
        // the task completion nor the downstream outbox row survives.
        let mut rollback_tx = db.pool.begin().await?;
        queue
            .complete(
                &mut *rollback_tx,
                &lease,
                Completion::with_outbox(vec![NewOutbox::new(
                    "task.done",
                    json!({ "task_id": task_id }),
                )]),
            )
            .await?;
        rollback_tx.rollback().await?;
        let (status, lease_id): (String, Option<Uuid>) =
            sqlx::query_as("SELECT status, lease_id FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(status, "claimed");
        assert_eq!(lease_id, Some(lease.lease_id));
        let nothing: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'task.done'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(nothing, 0);

        // Commit: task state and outbox rows commit together.
        let mut commit_tx = db.pool.begin().await?;
        queue
            .complete(
                &mut *commit_tx,
                &lease,
                Completion::with_outbox(vec![
                    NewOutbox::new("task.done", json!({ "task_id": task_id })),
                    NewOutbox::new("task.audit", json!({ "task_id": task_id })),
                ]),
            )
            .await?;
        commit_tx.commit().await?;
        let (status, lease_id, lease_until, last_error): (
            String,
            Option<Uuid>,
            Option<chrono::DateTime<Utc>>,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT status, lease_id, lease_until, last_error FROM ops.tasks WHERE id = $1",
        )
        .bind(task_id)
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(status, "done");
        assert_eq!(lease_id, None);
        assert_eq!(lease_until, None);
        assert_eq!(last_error, None);
        let committed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic IN ('task.done','task.audit')",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(committed, 2);
        let done_again = queue.complete(&mut *conn, &lease, Completion::done()).await;
        assert!(matches!(done_again, Err(RuntimeError::StaleLease { .. })));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn outbox_lifecycle_dedupe_fencing_retry_and_dead() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let config = retry_config();
        let outbox = Outbox::new(config)?;
        let queue = TaskQueue::new(config)?;
        let mut conn = db.pool.acquire().await?;

        // Enqueue with a task in one transaction; rollback removes both.
        let mut tx = db.pool.begin().await?;
        queue
            .enqueue(&mut *tx, NewTask::new("outbox.domain", json!({})))
            .await?;
        outbox
            .enqueue(
                &mut *tx,
                NewOutbox::new("domain.rolled_back", json!({ "n": 1 })),
            )
            .await?;
        tx.rollback().await?;
        let (tasks, outbox_rows): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM ops.tasks WHERE kind = 'outbox.domain'), \
                    (SELECT count(*) FROM ops.outbox WHERE topic = 'domain.rolled_back')",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!((tasks, outbox_rows), (0, 0));

        // Dedupe key is unique per (topic, dedupe_key); NULL dedupe keys do
        // not collide.
        let first = outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("domain.event", json!({ "n": 1 })).dedupe_key("k1"),
            )
            .await?;
        let duplicate = outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("domain.event", json!({ "n": 1 })).dedupe_key("k1"),
            )
            .await?;
        assert!(matches!(first, EnqueueOutcome::Enqueued(_)));
        assert_eq!(duplicate, EnqueueOutcome::Deduplicated(first.id()));
        let other_topic = outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("domain.other", json!({ "n": 1 })).dedupe_key("k1"),
            )
            .await?;
        assert!(matches!(other_topic, EnqueueOutcome::Enqueued(_)));
        assert_ne!(other_topic.id(), first.id());
        let no_key_a = outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("domain.event", json!({ "n": 2 })),
            )
            .await?;
        let no_key_b = outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("domain.event", json!({ "n": 3 })),
            )
            .await?;
        assert_ne!(no_key_a.id(), no_key_b.id());
        let event_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'domain.event'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(event_count, 3);

        // Concurrent outbox claims skip locked rows and never overlap.
        let mut claim_tx1 = db.pool.begin().await?;
        let batch1 = outbox
            .claim(&mut *claim_tx1, "domain.event", Duration::from_secs(30), 2)
            .await?;
        assert_eq!(batch1.len(), 2);
        let mut claim_tx2 = db.pool.begin().await?;
        let batch2 = outbox
            .claim(&mut *claim_tx2, "domain.event", Duration::from_secs(30), 2)
            .await?;
        assert_eq!(batch2.len(), 1);
        let ids1: HashSet<i64> = batch1.iter().map(|c| c.lease.task_id).collect();
        let ids2: HashSet<i64> = batch2.iter().map(|c| c.lease.task_id).collect();
        assert!(ids1.is_disjoint(&ids2));
        claim_tx1.rollback().await?;
        claim_tx2.rollback().await?;
        // Rolled-back claims leave rows pending and untouched.
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'domain.event' AND status = 'pending'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(pending, 3);

        let claimed = outbox
            .claim(&mut *conn, "domain.event", Duration::from_secs(30), 1)
            .await?;
        let claim = claimed.first().ok_or("missing outbox claim")?;
        assert_eq!(claim.lease.fencing_token, 1);
        assert_eq!(claim.attempts, 1);
        let stale = Lease {
            fencing_token: claim.lease.fencing_token + 1,
            ..claim.lease
        };
        assert!(matches!(
            outbox.complete(&mut *conn, &stale).await,
            Err(RuntimeError::StaleLease { .. })
        ));
        assert!(matches!(
            outbox
                .fail(&mut *conn, &stale, Failure::transient("x"))
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        assert!(matches!(
            outbox
                .extend(&mut *conn, &stale, Duration::from_secs(10))
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        let extended = outbox
            .extend(&mut *conn, &claim.lease, Duration::from_secs(60))
            .await?;
        assert_eq!(extended, claim.lease);

        // Transient failure reschedules with backoff.
        let failed = outbox
            .fail(
                &mut *conn,
                &claim.lease,
                Failure::transient("provider-timeout"),
            )
            .await?;
        assert!(matches!(failed, FailOutcome::Retried { .. }));
        let early = outbox
            .claim(&mut *conn, "domain.event", Duration::from_secs(30), 10)
            .await?;
        assert!(
            !early.iter().any(|c| c.lease.task_id == claim.lease.task_id),
            "backoff must gate the retry claim"
        );
        tokio::time::sleep(Duration::from_millis(220)).await;
        let retry = outbox
            .claim(&mut *conn, "domain.event", Duration::from_secs(30), 10)
            .await?;
        assert!(retry.iter().any(|c| c.lease.task_id == claim.lease.task_id));
        let retried = retry
            .iter()
            .find(|c| c.lease.task_id == claim.lease.task_id)
            .ok_or("retried row must be claimable")?;
        assert_eq!(retried.attempts, 2);
        assert_eq!(retried.lease.fencing_token, 2);
        let dead = outbox
            .fail(
                &mut *conn,
                &retried.lease,
                Failure::permanent("bad-payload"),
            )
            .await?;
        assert!(matches!(dead, FailOutcome::Dead));
        let (status, last_error, attempts): (String, Option<String>, i32) =
            sqlx::query_as("SELECT status, last_error, attempts FROM ops.outbox WHERE id = $1")
                .bind(claim.lease.task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(status, "dead");
        assert_eq!(last_error.as_deref(), Some("bad-payload"));
        assert_eq!(attempts, 2);

        // A successful claim completes to processed with a timestamp.
        outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("domain.event", json!({ "n": 4 })),
            )
            .await?;
        let done_claim = outbox
            .claim(&mut *conn, "domain.event", Duration::from_secs(30), 10)
            .await?;
        let done = done_claim
            .first()
            .ok_or("pending outbox rows must remain claimable")?;
        outbox.complete(&mut *conn, &done.lease).await?;
        let processed: (String, Option<chrono::DateTime<Utc>>, Option<Uuid>) =
            sqlx::query_as("SELECT status, processed_at, lease_id FROM ops.outbox WHERE id = $1")
                .bind(done.lease.task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(processed.0, "processed");
        assert!(processed.1.is_some());
        assert_eq!(processed.2, None);
        assert!(matches!(
            outbox.complete(&mut *conn, &done.lease).await,
            Err(RuntimeError::StaleLease { .. })
        ));

        // Lease expiry reclaim increments the token and fences the old worker.
        let mut tx = db.pool.begin().await?;
        let expiring = outbox
            .enqueue(
                &mut *tx,
                NewOutbox::new("domain.expiring", json!({ "n": 1 })),
            )
            .await?;
        let expiring_id = expiring.id();
        tx.commit().await?;
        let stale_claim = outbox
            .claim(&mut *conn, "domain.expiring", Duration::from_millis(80), 1)
            .await?;
        let old_lease = stale_claim.first().ok_or("missing expiring claim")?.lease;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let reclaimed = outbox
            .reclaim_expired(&mut *conn, "domain.expiring", 10)
            .await?;
        assert_eq!(reclaimed.requeued, 1);
        assert_eq!(reclaimed.dead, 0);
        assert!(matches!(
            outbox.complete(&mut *conn, &old_lease).await,
            Err(RuntimeError::StaleLease { .. })
        ));
        let fresh_claim = outbox
            .claim(&mut *conn, "domain.expiring", Duration::from_secs(30), 1)
            .await?
            .into_iter()
            .find(|c| c.lease.task_id == expiring_id)
            .ok_or("reclaimed outbox row must be claimable")?;
        assert!(fresh_claim.lease.fencing_token > old_lease.fencing_token);
        assert_eq!(fresh_claim.attempts, 2);
        outbox.complete(&mut *conn, &fresh_claim.lease).await?;
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn validation_bounds_stable_codes_and_enqueue_dedupe() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let outbox = Outbox::default();
        let mut conn = db.pool.acquire().await?;

        // Enqueue dedupe for tasks.
        let first = queue
            .enqueue(
                &mut *conn,
                NewTask::new("dedupe.job", json!({ "n": 1 })).dedupe_key("key-1"),
            )
            .await?;
        let duplicate = queue
            .enqueue(
                &mut *conn,
                NewTask::new("dedupe.job", json!({ "n": 2 })).dedupe_key("key-1"),
            )
            .await?;
        assert!(matches!(first, EnqueueOutcome::Enqueued(_)));
        assert_eq!(duplicate, EnqueueOutcome::Deduplicated(first.id()));
        let other_kind = queue
            .enqueue(
                &mut *conn,
                NewTask::new("dedupe.other", json!({})).dedupe_key("key-1"),
            )
            .await?;
        assert!(matches!(other_kind, EnqueueOutcome::Enqueued(_)));
        let no_key_1 = queue
            .enqueue(&mut *conn, NewTask::new("dedupe.none", json!({})))
            .await?;
        let no_key_2 = queue
            .enqueue(&mut *conn, NewTask::new("dedupe.none", json!({})))
            .await?;
        assert_ne!(no_key_1.id(), no_key_2.id());
        let dedupe_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.tasks WHERE kind = 'dedupe.job'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(dedupe_count, 1);

        let big = json!({ "blob": "x".repeat(70_000) });
        let err = queue
            .enqueue(&mut *conn, NewTask::new("bounds", big.clone()))
            .await
            .err()
            .ok_or("oversized task payload must fail")?;
        assert!(matches!(
            err,
            RuntimeError::InvalidInput {
                code: "runtime.invalid_payload_size",
                ..
            }
        ));
        assert!(!err.retryable());
        let err = queue
            .enqueue(&mut *conn, NewTask::new("   ", json!({})))
            .await
            .err()
            .ok_or("empty kind must fail")?;
        assert_eq!(err.code(), "runtime.invalid_kind");
        let err = queue
            .enqueue(
                &mut *conn,
                NewTask::new("bounds", json!({})).max_attempts(0),
            )
            .await
            .err()
            .ok_or("zero max_attempts must fail")?;
        assert_eq!(err.code(), "runtime.invalid_max_attempts");
        let err = queue
            .enqueue(
                &mut *conn,
                NewTask::new("bounds", json!({})).max_attempts(101),
            )
            .await
            .err()
            .ok_or("too many attempts must fail")?;
        assert_eq!(err.code(), "runtime.invalid_max_attempts");
        let err = queue
            .enqueue(&mut *conn, NewTask::new("bounds", json!({})).dedupe_key(""))
            .await
            .err()
            .ok_or("empty dedupe key must fail")?;
        assert_eq!(err.code(), "runtime.invalid_dedupe_key");

        // Claim/extend/reclaim bounds and lease TTL bounds.
        for limit in [0_usize, 101] {
            let err = queue
                .claim(&mut *conn, "bounds", Duration::from_secs(5), limit)
                .await
                .err()
                .ok_or("out-of-range batch must fail")?;
            assert_eq!(err.code(), "runtime.invalid_batch_size");
        }
        for ttl in [Duration::ZERO, Duration::from_secs(24 * 60 * 60 + 1)] {
            let err = queue
                .claim(&mut *conn, "bounds", ttl, 1)
                .await
                .err()
                .ok_or("out-of-range lease ttl must fail")?;
            assert_eq!(err.code(), "runtime.invalid_lease_ttl");
        }
        let err = queue
            .claim(&mut *conn, "", Duration::from_secs(5), 1)
            .await
            .err()
            .ok_or("empty kind claim must fail")?;
        assert_eq!(err.code(), "runtime.invalid_kind");
        let err = queue
            .reclaim_expired(&mut *conn, "bounds", 0)
            .await
            .err()
            .ok_or("zero reclaim batch must fail")?;
        assert_eq!(err.code(), "runtime.invalid_batch_size");

        // Outbox validation.
        let err = outbox
            .enqueue(&mut *conn, NewOutbox::new("bounds", big.clone()))
            .await
            .err()
            .ok_or("oversized outbox payload must fail")?;
        assert_eq!(err.code(), "runtime.invalid_payload_size");
        let err = outbox
            .enqueue(&mut *conn, NewOutbox::new("", json!({})))
            .await
            .err()
            .ok_or("empty topic must fail")?;
        assert_eq!(err.code(), "runtime.invalid_topic");
        let err = outbox
            .enqueue(
                &mut *conn,
                NewOutbox::new("bounds", json!({})).dedupe_key(""),
            )
            .await
            .err()
            .ok_or("empty outbox dedupe key must fail")?;
        assert_eq!(err.code(), "runtime.invalid_dedupe_key");
        let err = outbox
            .claim(&mut *conn, "bounds", Duration::from_secs(5), 0)
            .await
            .err()
            .ok_or("zero outbox batch must fail")?;
        assert_eq!(err.code(), "runtime.invalid_batch_size");
        let err = outbox
            .claim(&mut *conn, "bounds", Duration::ZERO, 1)
            .await
            .err()
            .ok_or("zero outbox lease ttl must fail")?;
        assert_eq!(err.code(), "runtime.invalid_lease_ttl");

        // Invalid config is rejected loudly with a stable code.
        for config in [
            RuntimeConfig {
                max_batch: 0,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                max_payload_bytes: 65_537,
                ..RuntimeConfig::default()
            },
            RuntimeConfig {
                backoff: BackoffPolicy {
                    base: Duration::from_secs(2),
                    cap: Duration::from_secs(1),
                },
                ..RuntimeConfig::default()
            },
        ] {
            let err = TaskQueue::new(config)
                .err()
                .ok_or("invalid config must fail")?;
            assert_eq!(err.code(), "runtime.invalid_config");
        }

        // Schema-level checks enforce the same payload bound and status set.
        let schema_oversized = sqlx::query(
            "INSERT INTO ops.tasks (kind, payload) \
             VALUES ('schema.big', jsonb_build_object('blob', repeat('x', 70000)))",
        )
        .execute(&mut *conn)
        .await;
        assert!(schema_oversized.is_err(), "schema must bound payload size");
        let schema_status =
            sqlx::query("INSERT INTO ops.tasks (kind, status) VALUES ('schema.bad', 'bogus')")
                .execute(&mut *conn)
                .await;
        assert!(schema_status.is_err(), "schema must restrict status");
        let schema_outbox = sqlx::query(
            "INSERT INTO ops.outbox (topic, payload) \
             VALUES ('schema.big', jsonb_build_object('blob', repeat('x', 70000)))",
        )
        .execute(&mut *conn)
        .await;
        assert!(
            schema_outbox.is_err(),
            "outbox schema must bound payload size"
        );

        // Stable code and retryability helpers.
        let stale = RuntimeError::StaleLease { task_id: 1 };
        assert_eq!(stale.code(), "runtime.stale_lease");
        assert!(!stale.retryable());
        let db_error = RuntimeError::from(sqlx::Error::PoolClosed);
        assert_eq!(db_error.code(), "runtime.db_error");
        assert!(db_error.retryable());
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn near_boundary_payload_matches_schema_measure_and_complete_preflights() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let outbox = Outbox::default();
        let mut conn = db.pool.acquire().await?;

        // Compact serde_json is under the cap, but PostgreSQL jsonb::text
        // inserts spaces after separators and exceeds the 65,536 byte cap.
        let payload = json!((0..12_000_i64).collect::<Vec<_>>());
        let compact_bytes = payload.to_string().len();
        let jsonb_bytes: i64 = sqlx::query_scalar("SELECT octet_length($1::jsonb::text)::bigint")
            .bind(&payload)
            .fetch_one(&mut *conn)
            .await?;
        assert!(
            compact_bytes <= 65_536,
            "fixture must pass the old compact-length check: {compact_bytes}"
        );
        assert!(
            jsonb_bytes > 65_536,
            "fixture must exceed the schema jsonb::text cap: {jsonb_bytes}"
        );

        let err = queue
            .enqueue(&mut *conn, NewTask::new("bounds.near", payload.clone()))
            .await
            .err()
            .ok_or("near-boundary task payload must fail validation")?;
        assert!(matches!(
            err,
            RuntimeError::InvalidInput {
                code: "runtime.invalid_payload_size",
                ..
            }
        ));
        assert!(!err.retryable());
        let tasks: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.tasks WHERE kind = 'bounds.near'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(tasks, 0, "rejected task must not insert a row");

        let err = outbox
            .enqueue(&mut *conn, NewOutbox::new("bounds.near", payload.clone()))
            .await
            .err()
            .ok_or("near-boundary outbox payload must fail validation")?;
        assert!(matches!(
            err,
            RuntimeError::InvalidInput {
                code: "runtime.invalid_payload_size",
                ..
            }
        ));
        let outbox_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'bounds.near'")
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(outbox_rows, 0, "rejected outbox must not insert a row");

        // Autocommit connection: invalid outbox payloads must be rejected
        // before the task UPDATE so the task stays claimed.
        let task = queue
            .enqueue(&mut *conn, NewTask::new("bounds.complete", json!({})))
            .await?;
        let task_id = task.id();
        let lease = queue
            .claim(&mut *conn, "bounds.complete", Duration::from_secs(30), 1)
            .await?
            .first()
            .ok_or("missing claim")?
            .lease;
        let err = queue
            .complete(
                &mut *conn,
                &lease,
                Completion::with_outbox(vec![NewOutbox::new("bounds.complete.effect", payload)]),
            )
            .await
            .err()
            .ok_or("near-boundary outbox payload in complete must fail validation")?;
        assert!(matches!(
            err,
            RuntimeError::InvalidInput {
                code: "runtime.invalid_payload_size",
                ..
            }
        ));
        let (status, lease_id, fencing_token): (String, Option<Uuid>, i64) =
            sqlx::query_as("SELECT status, lease_id, fencing_token FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(
            status, "claimed",
            "preflight failure must not complete task"
        );
        assert_eq!(lease_id, Some(lease.lease_id));
        assert_eq!(fencing_token, lease.fencing_token);
        let effects: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'bounds.complete.effect'",
        )
        .fetch_one(&mut *conn)
        .await?;
        assert_eq!(effects, 0, "rejected outbox must not write a row");
        queue
            .complete(&mut *conn, &lease, Completion::done())
            .await?;
        let done: String = sqlx::query_scalar("SELECT status FROM ops.tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(done, "done");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn outbox_max_attempts_goes_dead_via_fail_and_expiry_reclaim() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let config = RuntimeConfig {
            default_max_attempts: 2,
            backoff: BackoffPolicy {
                base: Duration::from_millis(10),
                cap: Duration::from_millis(10),
            },
            ..RuntimeConfig::default()
        };
        let outbox = Outbox::new(config)?;
        let mut conn = db.pool.acquire().await?;

        // Transient failures exhaust default_max_attempts and go dead.
        let failed_row = outbox
            .enqueue(&mut *conn, NewOutbox::new("outbox.max.fail", json!({})))
            .await?;
        let first = outbox
            .claim(&mut *conn, "outbox.max.fail", Duration::from_secs(30), 1)
            .await?
            .into_iter()
            .next()
            .ok_or("first fail claim missing")?;
        assert_eq!(first.attempts, 1);
        let outcome = outbox
            .fail(&mut *conn, &first.lease, Failure::transient("one"))
            .await?;
        assert!(matches!(outcome, FailOutcome::Retried { .. }));
        tokio::time::sleep(Duration::from_millis(40)).await;
        let second = outbox
            .claim(&mut *conn, "outbox.max.fail", Duration::from_secs(30), 1)
            .await?
            .into_iter()
            .next()
            .ok_or("second fail claim missing")?;
        assert_eq!(second.attempts, 2);
        let outcome = outbox
            .fail(&mut *conn, &second.lease, Failure::transient("two"))
            .await?;
        assert!(matches!(outcome, FailOutcome::Dead));
        let (status, last_error, lease_id, attempts): (String, Option<String>, Option<Uuid>, i32) =
            sqlx::query_as(
                "SELECT status, last_error, lease_id, attempts FROM ops.outbox WHERE id = $1",
            )
            .bind(failed_row.id())
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(status, "dead");
        assert_eq!(last_error.as_deref(), Some("two"));
        assert_eq!(lease_id, None);
        assert_eq!(attempts, 2);
        assert!(outbox
            .claim(&mut *conn, "outbox.max.fail", Duration::from_secs(30), 1)
            .await?
            .is_empty());

        // Expiry reclaim also honors default_max_attempts.
        let reclaimed_row = outbox
            .enqueue(&mut *conn, NewOutbox::new("outbox.max.reclaim", json!({})))
            .await?;
        let first = outbox
            .claim(
                &mut *conn,
                "outbox.max.reclaim",
                Duration::from_millis(80),
                1,
            )
            .await?
            .into_iter()
            .next()
            .ok_or("first reclaim claim missing")?;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let reclaimed = outbox
            .reclaim_expired(&mut *conn, "outbox.max.reclaim", 10)
            .await?;
        assert_eq!((reclaimed.requeued, reclaimed.dead), (1, 0));
        let second = outbox
            .claim(
                &mut *conn,
                "outbox.max.reclaim",
                Duration::from_millis(80),
                1,
            )
            .await?
            .into_iter()
            .next()
            .ok_or("second reclaim claim missing")?;
        assert_eq!(second.attempts, 2);
        assert!(second.lease.fencing_token > first.lease.fencing_token);
        tokio::time::sleep(Duration::from_millis(160)).await;
        let reclaimed = outbox
            .reclaim_expired(&mut *conn, "outbox.max.reclaim", 10)
            .await?;
        assert_eq!((reclaimed.requeued, reclaimed.dead), (0, 1));
        let (status, last_error, attempts): (String, Option<String>, i32) =
            sqlx::query_as("SELECT status, last_error, attempts FROM ops.outbox WHERE id = $1")
                .bind(reclaimed_row.id())
                .fetch_one(&mut *conn)
                .await?;
        let (lease_id, lease_until, token): (Option<Uuid>, Option<chrono::DateTime<Utc>>, i64) =
            sqlx::query_as(
                "SELECT lease_id, lease_until, fencing_token FROM ops.outbox WHERE id = $1",
            )
            .bind(reclaimed_row.id())
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(status, "dead");
        assert_eq!(last_error.as_deref(), Some("lease_expired"));
        assert_eq!(lease_id, None);
        assert_eq!(lease_until, None);
        assert_eq!(attempts, 2);
        assert!(token > second.lease.fencing_token);
        assert!(outbox
            .claim(&mut *conn, "outbox.max.reclaim", Duration::from_secs(30), 1)
            .await?
            .is_empty());
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn concurrent_reclaim_fences_racing_complete_and_extend() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let queue = TaskQueue::default();
        let mut conn = db.pool.acquire().await?;

        // Reclaimer holds the row lock; a racing stale complete blocks until
        // commit and then observes the incremented fencing token.
        let task = queue
            .enqueue(
                &mut *conn,
                NewTask::new("race.complete", json!({})).max_attempts(3),
            )
            .await?;
        let task_id = task.id();
        let stale = queue
            .claim(&mut *conn, "race.complete", Duration::from_millis(80), 1)
            .await?
            .first()
            .ok_or("missing race claim")?
            .lease;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let mut reclaim_tx = db.pool.begin().await?;
        let reclaimed = queue
            .reclaim_expired(&mut *reclaim_tx, "race.complete", 10)
            .await?;
        assert_eq!((reclaimed.requeued, reclaimed.dead), (1, 0));

        let pool = db.pool.clone();
        let complete_handle = tokio::spawn(async move {
            let queue = TaskQueue::default();
            let mut conn = pool.acquire().await.map_err(|e| format!("acquire: {e}"))?;
            match queue.complete(&mut *conn, &stale, Completion::done()).await {
                Err(RuntimeError::StaleLease { .. }) => Ok::<bool, String>(true),
                Ok(()) => Ok(false),
                Err(other) => Err(other.to_string()),
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        reclaim_tx.commit().await?;
        assert!(
            complete_handle.await.map_err(|e| format!("join: {e}"))??,
            "racing complete must be fenced after reclaim commits"
        );
        let (status, token): (String, i64) =
            sqlx::query_as("SELECT status, fencing_token FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(status, "pending");
        assert!(token > stale.fencing_token);

        // A racing stale extend is likewise fenced once reclaim commits.
        let live = queue
            .claim(&mut *conn, "race.complete", Duration::from_millis(80), 1)
            .await?
            .into_iter()
            .next()
            .ok_or("missing fresh race claim")?
            .lease;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let mut reclaim_tx = db.pool.begin().await?;
        let reclaimed = queue
            .reclaim_expired(&mut *reclaim_tx, "race.complete", 10)
            .await?;
        assert_eq!((reclaimed.requeued, reclaimed.dead), (1, 0));
        let pool = db.pool.clone();
        let extend_handle = tokio::spawn(async move {
            let queue = TaskQueue::default();
            let mut conn = pool.acquire().await.map_err(|e| format!("acquire: {e}"))?;
            match queue
                .extend(&mut *conn, &live, Duration::from_secs(30))
                .await
            {
                Err(RuntimeError::StaleLease { .. }) => Ok::<bool, String>(true),
                Ok(_) => Ok(false),
                Err(other) => Err(other.to_string()),
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        reclaim_tx.commit().await?;
        assert!(
            extend_handle.await.map_err(|e| format!("join: {e}"))??,
            "racing extend must be fenced after reclaim commits"
        );
        let (status, token): (String, i64) =
            sqlx::query_as("SELECT status, fencing_token FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&mut *conn)
                .await?;
        assert_eq!(status, "pending");
        assert!(token > live.fencing_token);
        Ok(())
    }
    .await;
    finish(db, result).await
}

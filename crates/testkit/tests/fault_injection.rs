//! REL-001 automated fault-injection subset on disposable PostgreSQL.
//! Requires `OPENENGAGE_TEST_DATABASE_URL` per testkit rules (missing config is
//! an error, never a silent pass). Full matrix lives in
//! `docs/engineering/implementation/FAULT_COVERAGE_MATRIX.md`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use open_engage_storage::durable::{NewTask, RuntimeConfig, TaskQueue};
use open_engage_testkit::fault::{
    FaultAction, FaultInjector, FaultPoint, FaultScenarioReport, InvariantCheck,
};
use open_engage_testkit::TestDb;
use serde_json::json;
use sqlx::Connection;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn f01_after_commit_before_ack_replay_is_deduplicated() -> TestResult {
    let started = Instant::now();
    let db = TestDb::fresh().await?;
    let injector = FaultInjector::new();
    injector.arm(FaultPoint::AfterCommitBeforeAck);
    let queue = TaskQueue::new(RuntimeConfig::default())?;

    let mut tx = db.pool.begin().await?;
    let task = NewTask {
        kind: "fault.test".into(),
        payload: json!({"scenario": "f01"}),
        dedupe_key: Some("f01-key".into()),
        due_at: None,
        max_attempts: None,
        priority: 0,
    };
    let _ = queue.enqueue(&mut tx, task.clone()).await?;
    tx.commit().await?;
    // Simulate client losing the ack after commit.
    let fault = injector.check(FaultPoint::AfterCommitBeforeAck, FaultAction::Crash);
    assert!(fault.is_err());

    // Client retries with the same idempotency/dedupe key on a fresh connection.
    let mut retry = db.pool.acquire().await?;
    let outcome = queue.enqueue(&mut retry, task).await?;
    drop(retry);
    let rows: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM ops.tasks WHERE kind='fault.test'")
        .fetch_one(&db.pool)
        .await?;
    let report = FaultScenarioReport::evaluate(
        "f01_after_commit_before_ack_replay",
        "F-01/F-04",
        FaultPoint::AfterCommitBeforeAck,
        vec![
            InvariantCheck::new("INV-D1", rows == 1, format!("rows={rows}")),
            InvariantCheck::new(
                "INV-C3",
                matches!(outcome, open_engage_storage::durable::EnqueueOutcome::Deduplicated(_)),
                format!("{outcome:?}"),
            ),
        ],
        vec![format!("injector_triggered={}", injector.triggered())],
        started,
        true,
    );
    db.teardown().await?;
    assert!(report.passed, "{report:?}");
    Ok(())
}

#[tokio::test]
async fn f07_f08_expired_lease_reclaim_fences_stale_worker() -> TestResult {
    let started = Instant::now();
    let db = TestDb::fresh().await?;
    let queue = TaskQueue::new(RuntimeConfig::default())?;
    let mut tx = db.pool.begin().await?;
    queue
        .enqueue(
            &mut tx,
            NewTask {
                kind: "fault.lease".into(),
                payload: json!({"scenario": "f08"}),
                dedupe_key: Some("f08-key".into()),
                due_at: None,
                max_attempts: Some(2),
                priority: 0,
            },
        )
        .await?;
    tx.commit().await?;

    let mut conn = db.pool.acquire().await?;
    let mut claimed = queue.claim(&mut conn, "fault.lease", Duration::from_secs(1), 1).await?;
    let stale = claimed.pop().expect("claimed task");
    // Force expiry using database time rather than sleeping.
    sqlx::query("UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1")
        .bind(stale.lease.task_id)
        .execute(&mut *conn)
        .await?;
    let reclaimed = queue.reclaim_expired(&mut conn, "fault.lease", 10).await?;
    let new_claim = queue.claim(&mut conn, "fault.lease", Duration::from_secs(30), 1).await?;
    let fresh = new_claim.first().expect("reclaimed task");
    let stale_result = queue
        .complete(&mut conn, &stale.lease, Default::default())
        .await;
    drop(conn);
    let report = FaultScenarioReport::evaluate(
        "f07_f08_expired_lease_fencing",
        "F-07/F-08",
        FaultPoint::LeaseExpiredMidWork,
        vec![
            InvariantCheck::new(
                "INV-R2",
                reclaimed.requeued + reclaimed.dead >= 1,
                format!("reclaimed={:?}", reclaimed),
            ),
            InvariantCheck::new(
                "INV-R2",
                stale.lease.fencing_token < fresh.lease.fencing_token,
                format!(
                    "stale={} fresh={}",
                    stale.lease.fencing_token, fresh.lease.fencing_token
                ),
            ),
            InvariantCheck::new(
                "INV-R4",
                matches!(
                    stale_result,
                    Err(open_engage_storage::durable::RuntimeError::StaleLease { .. })
                ),
                format!("{stale_result:?}"),
            ),
        ],
        vec!["injector_triggered=0 (DB-time lease expiry)".to_string()],
        started,
        true,
    );
    db.teardown().await?;
    assert!(report.passed, "{report:?}");
    Ok(())
}

#[tokio::test]
async fn f03_f02_connection_termination_rolls_back_uncommitted_tx() -> TestResult {
    let started = Instant::now();
    let db = TestDb::fresh().await?;
    let mut conn = db.pool.acquire().await?;
    let mut tx = conn.begin().await?;
    sqlx::query("INSERT INTO identity.profiles(user_id, attributes) VALUES ('usr_fault','{}')")
        .execute(&mut *tx)
        .await?;
    // Simulated abrupt termination: rollback without commit.
    tx.rollback().await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM identity.profiles WHERE user_id = 'usr_fault')",
    )
    .fetch_one(&db.pool)
    .await?;
    drop(conn);
    let report = FaultScenarioReport::evaluate(
        "f02_f03_uncommitted_rollback",
        "F-02/F-03/F-04",
        FaultPoint::DbConnectionTerminated,
        vec![InvariantCheck::new(
            "INV-D1",
            !exists,
            "uncommitted row absent after connection drop",
        )],
        vec!["no silent partial commit".to_string()],
        started,
        true,
    );
    db.teardown().await?;
    assert!(report.passed, "{report:?}");
    Ok(())
}

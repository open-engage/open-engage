#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! WF-001 durable workflow runtime integration/fault tests on disposable
//! PostgreSQL 18.
//!
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test workflow_runtime -- --test-threads=1

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use open_engage_engine::workflow_runtime::{
    activity_idempotency_key, command_id, definition_checksum, fn_activity, run_started_payload,
    ActivityFailure, HistoryEvent, HistoryKind, RunStatus, StepSpec, WorkflowError,
    WorkflowRuntime, WorkflowRuntimeConfig,
};
use open_engage_storage::durable::{RuntimeConfig, TaskQueue};
use open_engage_storage::workflow as store;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn finish(db: TestDb, result: TestResult) -> TestResult {
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

fn runtime_with(config: WorkflowRuntimeConfig) -> WorkflowRuntime {
    WorkflowRuntime::new(config).expect("runtime config")
}

fn runtime() -> WorkflowRuntime {
    runtime_with(WorkflowRuntimeConfig::default())
}

fn complete_spec(reason: &str) -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "done",
        "steps": [{"type": "complete", "id": "done", "reason": reason}]
    })
}

fn timer_spec(delay_secs: u64) -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "wait",
        "steps": [
            {"type": "timer", "id": "wait", "delay_secs": delay_secs, "next": "done"},
            {"type": "complete", "id": "done", "reason": "timed"}
        ]
    })
}

fn signal_spec(signal_name: &str) -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "wait",
        "steps": [
            {"type": "signal", "id": "wait", "signal_name": signal_name, "next": "done"},
            {"type": "complete", "id": "done", "reason": "signaled"}
        ]
    })
}

fn activity_spec(activity_kind: &str, max_attempts: i32, base_ms: u64, cap_ms: u64) -> Value {
    json!({
        "schema_version": 1,
        "kind": "generic",
        "start": "work",
        "steps": [
            {
                "type": "activity",
                "id": "work",
                "activity_kind": activity_kind,
                "input": {"order": 42},
                "next": "done"
            },
            {"type": "complete", "id": "done", "reason": "worked"}
        ],
        "retry": {"max_attempts": max_attempts, "base_ms": base_ms, "cap_ms": cap_ms}
    })
}

async fn history(
    rt: &WorkflowRuntime,
    pool: &PgPool,
    run_id: Uuid,
) -> Result<Vec<HistoryEvent>, WorkflowError> {
    rt.history(pool, run_id, 0, 1000).await
}

async fn kinds(
    rt: &WorkflowRuntime,
    pool: &PgPool,
    run_id: Uuid,
) -> Result<Vec<HistoryKind>, WorkflowError> {
    Ok(history(rt, pool, run_id)
        .await?
        .into_iter()
        .map(|event| event.kind)
        .collect())
}

#[tokio::test]
async fn definitions_are_immutable_validated_and_runs_pin_revision() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;

        // Validation is fail-closed and does not persist invalid definitions.
        let oversized = {
            let mut spec = complete_spec("too-big");
            spec["pad"] = json!("x".repeat(262_200));
            spec
        };
        let error = rt
            .create_definition(pool, "generic", "oversized", &oversized)
            .await
            .expect_err("oversized definition must fail");
        assert_eq!(error.code(), "workflow.definition_too_large");
        let cyclic = json!({
            "schema_version": 1,
            "kind": "generic",
            "start": "a",
            "steps": [
                {"type": "timer", "id": "a", "delay_secs": 1, "next": "b"},
                {"type": "timer", "id": "b", "delay_secs": 1, "next": "a"}
            ]
        });
        let error = rt
            .create_definition(pool, "generic", "cycle", &cyclic)
            .await
            .expect_err("cycle must fail");
        assert_eq!(error.code(), "workflow.invalid_step_graph");
        let duplicate = json!({
            "schema_version": 1,
            "kind": "generic",
            "start": "a",
            "steps": [
                {"type": "complete", "id": "a", "reason": "one"},
                {"type": "complete", "id": "a", "reason": "two"}
            ]
        });
        assert_eq!(
            rt.create_definition(pool, "generic", "dup", &duplicate)
                .await
                .expect_err("duplicate must fail")
                .code(),
            "workflow.duplicate_step_id"
        );
        let unknown = json!({
            "schema_version": 1,
            "kind": "generic",
            "start": "a",
            "steps": [{"type": "timer", "id": "a", "delay_secs": 1, "next": "missing"}]
        });
        assert_eq!(
            rt.create_definition(pool, "generic", "unknown", &unknown)
                .await
                .expect_err("unknown step must fail")
                .code(),
            "workflow.unknown_step"
        );
        let mut kind_mismatch = complete_spec("x");
        kind_mismatch["kind"] = json!("other");
        assert_eq!(
            rt.create_definition(pool, "generic", "kind", &kind_mismatch)
                .await
                .expect_err("kind mismatch must fail")
                .code(),
            "workflow.kind_mismatch"
        );
        let mut bad_schema = complete_spec("x");
        bad_schema["schema_version"] = json!(2);
        assert_eq!(
            rt.create_definition(pool, "generic", "schema", &bad_schema)
                .await
                .expect_err("schema must fail")
                .code(),
            "workflow.unsupported_schema_version"
        );
        let mut bad_retry = complete_spec("x");
        bad_retry["retry"] = json!({"max_attempts": 3, "base_ms": 100, "cap_ms": 10});
        assert_eq!(
            rt.create_definition(pool, "generic", "retry", &bad_retry)
                .await
                .expect_err("retry must fail")
                .code(),
            "workflow.invalid_retry_policy"
        );
        let (definitions,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM workflow.definitions")
                .fetch_one(pool)
                .await?;
        assert_eq!(definitions, 0, "failed validation must not persist rows");

        // Create revision 1, start a run pinned to it, publish revision 2 and
        // switch the active pointer; in-flight run stays pinned to revision 1.
        let spec_v1 = complete_spec("v1");
        let definition = rt
            .create_definition(pool, "generic", "versioned", &spec_v1)
            .await?;
        assert_eq!(definition.active_revision, Some(1));
        let rev1 = rt.get_revision(pool, definition.definition_id, 1).await?;
        assert_eq!(rev1.revision, 1);
        assert_eq!(definition_checksum(&spec_v1)?, rev1.checksum);

        let run_v1 = Uuid::now_v7();
        let run1 = rt
            .start(pool, run_v1, definition.definition_id, json!({"k": 1}))
            .await?;
        assert_eq!(run1.revision, 1);
        assert_eq!(run1.status, "running");
        assert_eq!(
            kinds(&rt, pool, run_v1).await?,
            vec![HistoryKind::RunStarted]
        );

        let spec_v2 = complete_spec("v2");
        let rev2 = rt
            .publish_revision(pool, definition.definition_id, &spec_v2)
            .await?;
        assert_eq!(rev2.revision, 2);
        assert_ne!(rev1.checksum, rev2.checksum);
        assert_eq!(
            rt.get_definition(pool, definition.definition_id)
                .await?
                .active_revision,
            Some(1),
            "publishing does not implicitly activate"
        );
        rt.set_active_revision(pool, definition.definition_id, 2)
            .await?;

        let run_v2 = Uuid::now_v7();
        let run2 = rt
            .start(pool, run_v2, definition.definition_id, json!({}))
            .await?;
        assert_eq!(run2.revision, 2);

        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_advanced, 2);
        let done1 = rt.get_run(pool, run_v1).await?;
        let done2 = rt.get_run(pool, run_v2).await?;
        assert_eq!(done1.status, "completed");
        assert_eq!(done1.end_reason.as_deref(), Some("v1"));
        assert_eq!(done2.status, "completed");
        assert_eq!(done2.end_reason.as_deref(), Some("v2"));

        // Revision compatibility and immutability.
        let mismatched_kind = json!({
            "schema_version": 1,
            "kind": "other",
            "start": "done",
            "steps": [{"type": "complete", "id": "done", "reason": "x"}]
        });
        assert_eq!(
            rt.publish_revision(pool, definition.definition_id, &mismatched_kind)
                .await
                .expect_err("incompatible kind must fail")
                .code(),
            "workflow.kind_mismatch"
        );
        assert_eq!(
            rt.get_revision(pool, definition.definition_id, 2)
                .await?
                .revision,
            2
        );
        let update = sqlx::query(
            "UPDATE workflow.definition_revisions SET spec = '{}'::jsonb \
             WHERE definition_id = $1 AND revision = 1",
        )
        .bind(definition.definition_id)
        .execute(pool)
        .await;
        assert!(update.is_err(), "revision rows must be immutable");
        let delete = sqlx::query(
            "DELETE FROM workflow.definition_revisions WHERE definition_id = $1 AND revision = 1",
        )
        .bind(definition.definition_id)
        .execute(pool)
        .await;
        assert!(delete.is_err(), "revision rows must not be deleted");
        let terminal_update =
            sqlx::query("UPDATE workflow.runs SET status = 'running' WHERE run_id = $1")
                .bind(run_v1)
                .execute(pool)
                .await;
        assert!(terminal_update.is_err(), "terminal runs must be immutable");
        assert!(rt.metrics().runs_completed >= 2);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn signals_are_deduped_delivered_and_ignored_after_terminal() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "signals", &signal_spec("go"))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_advanced, 1);
        assert_eq!(rt.get_run(pool, run_id).await?.status, "waiting");
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::WaitScheduled
            ]
        );

        let first = rt
            .signal(
                pool,
                run_id,
                "go",
                "api:signal-1",
                json!({"payload": "ignored-by-history"}),
            )
            .await?;
        assert!(!first.deduplicated);
        let second = rt
            .signal(pool, run_id, "go", "api:signal-1", json!({"other": true}))
            .await?;
        assert!(second.deduplicated);
        assert_eq!(first.signal_id, second.signal_id);
        let (count,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM workflow.signals WHERE run_id = $1")
                .bind(run_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(count, 1, "dedupe key must no-op without duplicate rows");

        let report = rt.tick(pool).await?;
        assert_eq!(report.signals_processed, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(run.end_reason.as_deref(), Some("signaled"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::WaitScheduled,
                HistoryKind::SignalReceived,
                HistoryKind::NodeEntered,
                HistoryKind::RunCompleted
            ]
        );
        let received = &events[3];
        assert_eq!(received.payload["node_id"], json!("wait"));
        assert_eq!(received.payload["signal_name"], json!("go"));
        let (status,): (String,) =
            sqlx::query_as("SELECT status FROM workflow.signals WHERE signal_id = $1")
                .bind(first.signal_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(status, "processed");

        // Signal racing with terminal state is durably recorded and ignored.
        let late = rt.signal(pool, run_id, "go", "api:late", json!({})).await?;
        assert!(!late.deduplicated);
        let before = history(&rt, pool, run_id).await?;
        let report = rt.tick(pool).await?;
        assert_eq!(report.signals_ignored, 1);
        let after = history(&rt, pool, run_id).await?;
        assert_eq!(before, after, "ignored late signal must not mutate history");
        let (status, error): (String, Option<String>) =
            sqlx::query_as("SELECT status, error FROM workflow.signals WHERE signal_id = $1")
                .bind(late.signal_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(status, "ignored");
        assert_eq!(error.as_deref(), Some("run_terminal"));
        assert!(rt.metrics().signals_processed >= 1);
        assert!(rt.metrics().signals_ignored >= 1);
        assert_eq!(rt.metrics().signals_deduplicated, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn durable_timer_waits_for_due_at_then_fires_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "timers", &timer_spec(3600))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_advanced, 1);
        assert_eq!(report.timers_fired, 0);
        assert_eq!(rt.get_run(pool, run_id).await?.status, "waiting");
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::TimerScheduled
            ]
        );
        let (task_status, due_future): (String, bool) = sqlx::query_as(
            "SELECT status, due_at > now() FROM ops.tasks \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "pending");
        assert!(due_future, "timer must be scheduled in the future");

        // Another tick before due must not fire it.
        let report = rt.tick(pool).await?;
        assert_eq!(report.timers_fired, 0);
        assert_eq!(
            rt.get_run(pool, run_id).await?.status,
            "waiting",
            "future timer must keep run waiting"
        );

        // Simulate passage of time by making the durable task due now.
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(run_id.to_string())
        .execute(pool)
        .await?;
        let report = rt.tick(pool).await?;
        assert_eq!(report.timers_fired, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(run.end_reason.as_deref(), Some("timed"));
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::TimerScheduled,
                HistoryKind::TimerFired,
                HistoryKind::NodeEntered,
                HistoryKind::RunCompleted
            ]
        );
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "done");
        // Second tick must be a no-op and must not duplicate history.
        let report = rt.tick(pool).await?;
        assert_eq!(report.timers_fired, 0);
        assert_eq!(history(&rt, pool, run_id).await?.len(), 6);
        assert!(rt.metrics().timers_fired >= 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn activity_success_uses_deterministic_idempotency_key() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let seen: Arc<Mutex<Vec<open_engage_engine::workflow_runtime::ActivityInput>>> =
            Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let rt = runtime().with_activity(
            "deliver",
            fn_activity(move |input| {
                let recorded = Arc::clone(&recorded);
                async move {
                    recorded.lock().expect("lock").push(input);
                    Ok(json!({"delivered": true}))
                }
            }),
        );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "activity-ok",
                &activity_spec("deliver", 3, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        let report = rt.tick(pool).await?;
        assert_eq!(report.activities_completed, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(run.end_reason.as_deref(), Some("worked"));
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityCompleted,
                HistoryKind::NodeEntered,
                HistoryKind::RunCompleted
            ]
        );
        let calls = seen.lock().expect("lock").clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].run_id, run_id);
        assert_eq!(calls[0].node_id, "work");
        assert_eq!(calls[0].activity_kind, "deliver");
        assert_eq!(
            calls[0].idempotency_key,
            activity_idempotency_key(run_id, "work", 1, "deliver")
        );
        assert_eq!(calls[0].input, json!({"order": 42}));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events[2].payload["idempotency_key"],
            json!(calls[0].idempotency_key)
        );
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "done");
        assert!(rt.metrics().activities_completed >= 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn activity_retries_follow_definition_backoff_then_terminal_failure_fails_run() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let calls = Arc::new(AtomicUsize::new(0));
        let keys = Arc::new(Mutex::new(Vec::new()));
        let call_counter = Arc::clone(&calls);
        let key_log = Arc::clone(&keys);
        let permanent_calls = Arc::new(AtomicUsize::new(0));
        let permanent_counter = Arc::clone(&permanent_calls);
        let rt = runtime()
            .with_activity(
                "work",
                fn_activity(move |input| {
                    let call_counter = Arc::clone(&call_counter);
                    let key_log = Arc::clone(&key_log);
                    async move {
                        call_counter.fetch_add(1, Ordering::SeqCst);
                        key_log.lock().expect("lock").push(input.idempotency_key);
                        Err(ActivityFailure::transient("transient_boom"))
                    }
                }),
            )
            .with_activity(
                "perm",
                fn_activity(move |_input| {
                    let permanent_counter = Arc::clone(&permanent_counter);
                    async move {
                        permanent_counter.fetch_add(1, Ordering::SeqCst);
                        Err(ActivityFailure::permanent("denied"))
                    }
                }),
            );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "activity-retry",
                &activity_spec("work", 3, 100, 200),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        let first = rt.tick(pool).await?;
        assert_eq!(first.activities_failed, 1);
        assert_eq!(rt.get_run(pool, run_id).await?.status, "waiting");
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityFailed
            ]
        );
        let (status, attempts, due_future): (String, i32, bool) = sqlx::query_as(
            "SELECT status, attempts, due_at > now() FROM ops.tasks \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(status, "pending");
        assert_eq!(attempts, 1);
        assert!(due_future, "retry backoff must delay next attempt");

        tokio::time::sleep(Duration::from_millis(150)).await;
        let second = rt.tick(pool).await?;
        assert_eq!(second.activities_failed, 1);
        let (attempts,): (i32,) = sqlx::query_as(
            "SELECT attempts FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(attempts, 2);

        tokio::time::sleep(Duration::from_millis(250)).await;
        let third = rt.tick(pool).await?;
        assert_eq!(third.activities_failed, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("activity_failed:work"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityFailed,
                HistoryKind::ActivityFailed,
                HistoryKind::ActivityFailed,
                HistoryKind::RunFailed
            ]
        );
        assert_eq!(events[3].payload["terminal"], json!(false));
        assert_eq!(events[4].payload["terminal"], json!(false));
        assert_eq!(events[5].payload["terminal"], json!(true));
        assert_eq!(events[5].payload["error"], json!("transient_boom"));
        assert_eq!(events[6].payload["reason"], json!("activity_failed:work"));
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "dead");
        let recorded_keys = keys.lock().expect("lock").clone();
        assert_eq!(recorded_keys.len(), 3);
        let expected_key = activity_idempotency_key(run_id, "work", 1, "work");
        assert!(recorded_keys.iter().all(|key| *key == expected_key));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(rt.metrics().activity_retries >= 2);
        assert!(rt.metrics().runs_failed >= 1);

        // Permanent failure fails immediately without retry.
        let permanent_def = rt
            .create_definition(
                pool,
                "generic",
                "activity-perm",
                &activity_spec("perm", 5, 5, 10),
            )
            .await?;
        let permanent_run = Uuid::now_v7();
        rt.start(pool, permanent_run, permanent_def.definition_id, json!({}))
            .await?;
        rt.tick(pool).await?;
        assert_eq!(permanent_calls.load(Ordering::SeqCst), 1);
        assert_eq!(rt.get_run(pool, permanent_run).await?.status, "failed");
        assert_eq!(
            kinds(&rt, pool, permanent_run).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityFailed,
                HistoryKind::RunFailed
            ]
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn cancel_cancels_pending_work_and_rejects_terminal_cancel() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let timer_def = rt
            .create_definition(pool, "generic", "cancel-timer", &timer_spec(3600))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, timer_def.definition_id, json!({}))
            .await?;
        rt.tick(pool).await?;
        rt.cancel(pool, run_id, "operator cancelled").await?;
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "cancelled");
        assert_eq!(run.end_reason.as_deref(), Some("operator cancelled"));
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::TimerScheduled,
                HistoryKind::RunCancelled
            ]
        );
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "cancelled");
        let error = rt
            .cancel(pool, run_id, "again")
            .await
            .expect_err("terminal cancel must conflict");
        assert_eq!(error.code(), "workflow.run_terminal");
        assert!(rt.metrics().runs_cancelled >= 1);

        // Pending signal is ignored on cancel and stays recorded.
        let signal_def = rt
            .create_definition(pool, "generic", "cancel-signal", &signal_spec("go"))
            .await?;
        let signal_run = Uuid::now_v7();
        rt.start(pool, signal_run, signal_def.definition_id, json!({}))
            .await?;
        rt.tick(pool).await?;
        let signal = rt
            .signal(pool, signal_run, "go", "api:cancel-signal", json!({}))
            .await?;
        rt.cancel(pool, signal_run, "cancelled with pending signal")
            .await?;
        let (status, error): (String, Option<String>) =
            sqlx::query_as("SELECT status, error FROM workflow.signals WHERE signal_id = $1")
                .bind(signal.signal_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(status, "ignored");
        assert_eq!(error.as_deref(), Some("run_cancelled"));
        let before = history(&rt, pool, signal_run).await?;
        rt.tick(pool).await?;
        assert_eq!(before, history(&rt, pool, signal_run).await?);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn concurrent_ticks_claim_each_run_once_and_skipped_locked_claims_are_disjoint() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = Arc::new(runtime());
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "concurrent", &complete_spec("ok"))
            .await?;
        let total = 24_usize;
        let mut run_ids = Vec::new();
        for _ in 0..total {
            let run_id = Uuid::now_v7();
            rt.start(pool, run_id, definition.definition_id, json!({}))
                .await?;
            run_ids.push(run_id);
        }

        // Direct storage claim batches held open are disjoint via SKIP LOCKED.
        let mut tx1 = pool.begin().await?;
        let first = store::claim_runs(
            &mut tx1,
            Uuid::now_v7(),
            Duration::from_secs(30),
            4,
        )
        .await?;
        assert_eq!(first.len(), 4);
        let mut tx2 = pool.begin().await?;
        let second = store::claim_runs(
            &mut tx2,
            Uuid::now_v7(),
            Duration::from_secs(30),
            4,
        )
        .await?;
        assert_eq!(second.len(), 4);
        let first_ids: HashSet<Uuid> = first.iter().map(|c| c.run.run_id).collect();
        let second_ids: HashSet<Uuid> = second.iter().map(|c| c.run.run_id).collect();
        assert!(first_ids.is_disjoint(&second_ids));
        tx1.rollback().await?;
        tx2.rollback().await?;

        // Concurrent workers with budget=1 race to advance every run once.
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let rt = Arc::clone(&rt);
            let pool = pool.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                for _ in 0..40 {
                    rt.tick_with_budget(&pool, 1)
                        .await
                        .map_err(|error| error.to_string())?;
                }
                Ok::<(), String>(())
            }));
        }
        for handle in handles {
            handle.await.map_err(|error| format!("join: {error}"))??;
        }
        for run_id in &run_ids {
            let run = rt.get_run(pool, *run_id).await?;
            assert_eq!(run.status, "completed", "run {run_id} must complete");
            let events = history(&rt, pool, *run_id).await?;
            assert_eq!(events.len(), 3, "each step recorded exactly once");
            assert_eq!(
                events.iter().map(|e| e.kind).collect::<Vec<_>>(),
                vec![
                    HistoryKind::RunStarted,
                    HistoryKind::NodeEntered,
                    HistoryKind::RunCompleted
                ]
            );
        }
        let (completed_runs, completed_events): (i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE status = 'completed')::bigint, \
                    (SELECT count(*)::bigint FROM workflow.history_events WHERE kind = 'run_completed') \
               FROM workflow.runs",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(completed_runs, total as i64);
        assert_eq!(completed_events, total as i64);
        assert_eq!(rt.metrics().runs_completed, total as u64);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn expired_lease_is_reclaimed_and_stale_worker_cannot_append_history() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "stale", &complete_spec("recovered"))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        let mut tx = pool.begin().await?;
        let claimed =
            store::claim_runs(&mut tx, Uuid::now_v7(), Duration::from_millis(60), 1).await?;
        tx.commit().await?;
        assert_eq!(claimed.len(), 1);
        let stale_lease = claimed[0].lease.clone();
        assert_eq!(stale_lease.run_id, run_id);
        assert_eq!(stale_lease.fencing_token, 1);

        tokio::time::sleep(Duration::from_millis(120)).await;
        // Expired lease rejects even before reclaim.
        let error = rt
            .advance_claimed_run(pool, &stale_lease)
            .await
            .expect_err("expired lease must be rejected");
        assert!(matches!(error, WorkflowError::StaleLease { .. }));
        assert_eq!(error.code(), "workflow.stale_lease");
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![HistoryKind::RunStarted],
            "stale worker must not leave partial history"
        );
        assert_eq!(rt.get_run(pool, run_id).await?.status, "running");

        let mut conn = pool.acquire().await?;
        let reclaimed = store::reclaim_expired_runs(&mut conn, 10).await?;
        assert_eq!(reclaimed, 1);
        drop(conn);
        let worker_report = rt.tick(pool).await?;
        assert_eq!(worker_report.runs_advanced, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(run.fencing_token, 3);
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::RunCompleted
            ]
        );
        let error = rt
            .advance_claimed_run(pool, &stale_lease)
            .await
            .expect_err("stale lease stays rejected");
        assert!(matches!(error, WorkflowError::StaleLease { .. }));
        assert_eq!(history(&rt, pool, run_id).await?.len(), 3);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn crash_after_history_append_rolls_back_and_recovery_starts_from_committed_history(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "crash", &timer_spec(0))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        // Simulate a worker that holds a run lease, appends history, then
        // crashes before committing the state transition/effect.
        let mut claim_tx = pool.begin().await?;
        let claimed =
            store::claim_runs(&mut claim_tx, Uuid::now_v7(), Duration::from_millis(80), 1).await?;
        claim_tx.commit().await?;
        let lease = claimed[0].lease.clone();
        let mut crash_tx = pool.begin().await?;
        store::append_history_fenced(
            &mut crash_tx,
            &lease,
            2,
            "node_entered",
            &json!({"node_id": "wait"}),
            Some(command_id(run_id, "wait", "node_entered", 1)),
        )
        .await?;
        let (inside_tx,): (i64,) = sqlx::query_as(
            "SELECT count(*)::bigint FROM workflow.history_events WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&mut *crash_tx)
        .await?;
        assert_eq!(inside_tx, 2);
        crash_tx.rollback().await?;

        assert_eq!(history(&rt, pool, run_id).await?.len(), 1);
        let (tasks,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM ops.tasks WHERE payload->>'run_id' = $1")
                .bind(run_id.to_string())
                .fetch_one(pool)
                .await?;
        assert_eq!(tasks, 0, "uncommitted effect must roll back");
        assert_eq!(rt.get_run(pool, run_id).await?.status, "running");

        // Expire the crashed claim, then recover purely from committed history.
        tokio::time::sleep(Duration::from_millis(120)).await;
        let mut conn = pool.acquire().await?;
        store::reclaim_expired_runs(&mut conn, 10).await?;
        drop(conn);
        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_advanced, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::TimerScheduled,
                HistoryKind::TimerFired,
                HistoryKind::NodeEntered,
                HistoryKind::RunCompleted
            ]
        );
        let (tasks,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM ops.tasks WHERE payload->>'run_id' = $1")
                .bind(run_id.to_string())
                .fetch_one(pool)
                .await?;
        assert_eq!(
            tasks, 1,
            "recovery schedules exactly one durable timer task"
        );
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn crashed_activity_worker_is_reclaimed_and_reuses_idempotency_key() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let handler_calls = Arc::new(AtomicUsize::new(0));
        let seen_keys = Arc::new(Mutex::new(HashSet::new()));
        let side_effect_keys = Arc::new(Mutex::new(HashSet::new()));
        let call_counter = Arc::clone(&handler_calls);
        let key_log = Arc::clone(&seen_keys);
        let effects = Arc::clone(&side_effect_keys);
        let rt = runtime().with_activity(
            "work",
            fn_activity(move |input| {
                let call_counter = Arc::clone(&call_counter);
                let key_log = Arc::clone(&key_log);
                let effects = Arc::clone(&effects);
                async move {
                    call_counter.fetch_add(1, Ordering::SeqCst);
                    key_log
                        .lock()
                        .expect("lock")
                        .insert(input.idempotency_key.clone());
                    effects
                        .lock()
                        .expect("lock")
                        .insert(input.idempotency_key.clone());
                    Ok(json!({"ok": true}))
                }
            }),
        );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "activity-crash",
                &activity_spec("work", 3, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        // Advance only the run to schedule the activity task (no tick activity phase).
        let mut claim_tx = pool.begin().await?;
        let claimed =
            store::claim_runs(&mut claim_tx, Uuid::now_v7(), Duration::from_secs(30), 1).await?;
        claim_tx.commit().await?;
        rt.advance_claimed_run(pool, &claimed[0].lease).await?;
        assert_eq!(rt.get_run(pool, run_id).await?.status, "waiting");

        // Simulate a worker claiming the task, performing the idempotent side
        // effect, and crashing before committing completion/result history.
        let queue = TaskQueue::new(RuntimeConfig::default()).expect("queue");
        let mut task_claim_tx = pool.begin().await?;
        let tasks = queue
            .claim(
                &mut task_claim_tx,
                store::WORKFLOW_ACTIVITY_TASK,
                Duration::from_millis(60),
                1,
            )
            .await?;
        task_claim_tx.commit().await?;
        assert_eq!(tasks.len(), 1);
        let first_key = tasks[0].payload["idempotency_key"]
            .as_str()
            .expect("key")
            .to_string();
        side_effect_keys
            .lock()
            .expect("lock")
            .insert(first_key.clone());

        tokio::time::sleep(Duration::from_millis(120)).await;
        let report = rt.tick(pool).await?;
        assert_eq!(report.activities_completed, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(handler_calls.load(Ordering::SeqCst), 1);
        let keys = seen_keys.lock().expect("lock").clone();
        assert_eq!(keys.len(), 1);
        assert!(keys.contains(&first_key));
        assert_eq!(
            first_key,
            activity_idempotency_key(run_id, "work", 1, "work")
        );
        assert_eq!(
            side_effect_keys.lock().expect("lock").len(),
            1,
            "idempotency key ensures a single logical effect"
        );
        assert_eq!(
            kinds(&rt, pool, run_id).await?,
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityCompleted,
                HistoryKind::NodeEntered,
                HistoryKind::RunCompleted
            ]
        );
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "done");
        assert!(rt.metrics().lease_reclaims >= 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn replay_mismatch_fails_run_loudly_with_diagnostics_and_metric() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "mismatch", &complete_spec("ok"))
            .await?;
        let revision = rt.get_revision(pool, definition.definition_id, 1).await?;
        let run_id = Uuid::now_v7();

        // Seed a run whose committed RunStarted history has a corrupted checksum.
        let input = json!({});
        sqlx::query(
            "INSERT INTO workflow.runs (run_id, definition_id, revision, input, status) \
             VALUES ($1, $2, 1, $3, 'running')",
        )
        .bind(run_id)
        .bind(definition.definition_id)
        .bind(&input)
        .execute(pool)
        .await?;
        let mut bad_payload =
            run_started_payload(definition.definition_id, 1, &revision.checksum, &input);
        bad_payload["checksum"] =
            json!("0000000000000000000000000000000000000000000000000000000000000000");
        sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload, command_id) \
             VALUES ($1, 1, 'run_started', $2, $3)",
        )
        .bind(run_id)
        .bind(&bad_payload)
        .bind(command_id(run_id, "start", "run_started", 1))
        .execute(pool)
        .await?;

        let error = rt.tick(pool).await.expect_err("mismatch must be loud");
        match &error {
            WorkflowError::ReplayMismatch {
                run_id: mismatched,
                seq,
                expected,
                actual,
            } => {
                assert_eq!(*mismatched, run_id);
                assert_eq!(*seq, 1);
                assert_eq!(expected, "run_started.checksum");
                assert_eq!(actual, "definition_checksum_mismatch");
            }
            other => panic!("expected replay mismatch, got {other:?}"),
        }
        assert_eq!(error.code(), "workflow.replay_mismatch");
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("replay_mismatch"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![
                HistoryKind::RunStarted,
                HistoryKind::ReplayMismatch,
                HistoryKind::RunFailed
            ]
        );
        assert_eq!(events[1].payload["expected"], json!("run_started.checksum"));
        assert_eq!(
            events[1].payload["actual"],
            json!("definition_checksum_mismatch")
        );
        assert_eq!(events[2].payload["reason"], json!("replay_mismatch"));
        assert_eq!(rt.metrics().replay_mismatches, 1);
        assert_eq!(rt.metrics().runs_failed, 1);

        // Failed run is terminal and cannot be replayed/duplicated.
        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_claimed, 0);
        assert_eq!(history(&rt, pool, run_id).await?.len(), 3);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn history_reads_are_paginated_and_bounded_by_config_limit() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime_with(WorkflowRuntimeConfig {
            max_history_events: 2,
            history_page_size: 2,
            ..WorkflowRuntimeConfig::default()
        });
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "bounded", &timer_spec(3600))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        rt.tick(pool).await?;
        assert_eq!(history(&rt, pool, run_id).await?.len(), 3);

        let page1 = rt.history(pool, run_id, 0, 2).await?;
        assert_eq!(page1.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2]);
        let page2 = rt.history(pool, run_id, 2, 2).await?;
        assert_eq!(page2.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3]);
        assert_eq!(
            rt.history(pool, run_id, 0, 0)
                .await
                .expect_err("zero limit must fail")
                .code(),
            "workflow.invalid_batch_size"
        );
        assert_eq!(
            rt.history(pool, run_id, 0, 1001)
                .await
                .expect_err("oversized page must fail")
                .code(),
            "workflow.invalid_batch_size"
        );
        assert_eq!(
            rt.history(pool, run_id, -1, 2)
                .await
                .expect_err("negative cursor must fail")
                .code(),
            "workflow.invalid_history_cursor"
        );

        // Force the waiting timer due: replay must refuse to load history
        // beyond the configured bound, without committing a partial effect.
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(run_id.to_string())
        .execute(pool)
        .await?;
        let error = rt
            .tick(pool)
            .await
            .expect_err("bounded history limit must surface");
        assert_eq!(error.code(), "workflow.history_limit_exceeded");
        assert_eq!(rt.get_run(pool, run_id).await?.status, "waiting");
        assert_eq!(history(&rt, pool, run_id).await?.len(), 3);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn metrics_snapshot_tracks_lifecycle_outcomes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let complete = rt
            .create_definition(pool, "generic", "metrics-ok", &complete_spec("ok"))
            .await?;
        let fail = rt
            .create_definition(
                pool,
                "generic",
                "metrics-fail",
                &json!({
                    "schema_version": 1,
                    "kind": "generic",
                    "start": "stop",
                    "steps": [{"type": "fail", "id": "stop", "reason": "explicit_fail"}]
                }),
            )
            .await?;
        let ok_run = Uuid::now_v7();
        let fail_run = Uuid::now_v7();
        rt.start(pool, ok_run, complete.definition_id, json!({}))
            .await?;
        rt.start(pool, fail_run, fail.definition_id, json!({}))
            .await?;
        rt.tick(pool).await?;
        let metrics = rt.metrics();
        assert_eq!(metrics.runs_started, 2);
        assert_eq!(metrics.runs_completed, 1);
        assert_eq!(metrics.runs_failed, 1);
        assert!(metrics.history_events_appended >= 6);
        assert!(metrics.history_appends >= 6);
        assert!(metrics.history_append_nanos_total > 0);
        assert!(metrics.replay_mismatches == 0);
        assert!(metrics.lease_reclaims == 0);

        // Ensure stored step spec export/accessors stay consistent for evidence.
        let spec = open_engage_engine::workflow_runtime::parse_definition(
            &complete_spec("ok"),
            "generic",
        )?
        .spec;
        assert!(matches!(spec.step("done"), Some(StepSpec::Complete { .. })));
        assert_eq!(RunStatus::parse("completed"), Some(RunStatus::Completed));
        Ok(())
    }
    .await;
    finish(db, result).await
}

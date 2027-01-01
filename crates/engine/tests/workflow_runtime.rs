#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments,
    clippy::type_complexity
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

async fn jsonb_text_len(pool: &PgPool, value: &Value) -> Result<i64, Box<dyn std::error::Error>> {
    Ok(
        sqlx::query_scalar("SELECT octet_length(($1::jsonb)::text)::bigint")
            .bind(value)
            .fetch_one(pool)
            .await?,
    )
}

struct CaptureSubscriber {
    events: Arc<Mutex<Vec<String>>>,
}

struct CapturedFields(String);

impl tracing::field::Visit for CapturedFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        self.0.push_str(&format!("{}={:?}", field.name(), value));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        self.0.push_str(&format!("{}={}", field.name(), value));
    }
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("open_engage_engine")
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = CapturedFields(String::new());
        event.record(&mut fields);
        self.events
            .lock()
            .expect("lock")
            .push(format!("{} {}", event.metadata().name(), fields.0));
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}

    fn clone_span(&self, id: &tracing::span::Id) -> tracing::span::Id {
        id.clone()
    }

    fn try_close(&self, _id: tracing::span::Id) -> bool {
        true
    }
}

async fn advance_run_only(
    rt: &WorkflowRuntime,
    pool: &PgPool,
    expected: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut tx = pool.begin().await?;
    let claimed =
        store::claim_runs(&mut tx, Uuid::now_v7(), Duration::from_secs(30), expected).await?;
    assert_eq!(claimed.len(), expected);
    tx.commit().await?;
    for claimed_run in claimed {
        rt.advance_claimed_run(pool, &claimed_run.lease).await?;
    }
    Ok(())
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
        let metrics_before = rt.metrics();
        let error = rt
            .advance_claimed_run(pool, &stale_lease)
            .await
            .expect_err("expired lease must be rejected");
        assert!(matches!(error, WorkflowError::StaleLease { .. }));
        assert_eq!(error.code(), "workflow.stale_lease");
        assert_eq!(
            rt.metrics(),
            metrics_before,
            "stale lease must not move metrics"
        );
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
        let metrics_before = rt.metrics();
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
        assert_eq!(
            rt.metrics(),
            metrics_before,
            "rolled-back appends must not count"
        );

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

        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_claimed, 1);
        assert_eq!(report.runs_advanced, 0);
        assert_eq!(report.item_errors, 1);
        assert_eq!(report.replay_mismatches, 1);
        assert_eq!(report.runs_by_status[5], 1);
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
        assert_eq!(rt.metrics().runtime_errors, 1);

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
        let report = rt.tick(pool).await?;
        assert_eq!(report.item_errors, 1);
        assert_eq!(report.replay_mismatches, 0);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("history_limit_exceeded"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(events.len(), 4);
        assert_eq!(events[3].kind, HistoryKind::RunFailed);
        assert_eq!(events[3].payload["reason"], json!("history_limit_exceeded"));
        assert_eq!(
            events[3].payload["error"],
            json!("workflow.history_limit_exceeded")
        );
        assert!(!events.iter().any(|e| e.kind == HistoryKind::TimerFired));
        assert_eq!(rt.metrics().runtime_errors, 1);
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

#[tokio::test]
async fn missing_revision_fails_poisoned_run_and_tick_isolates_healthy_run() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let poison_def = rt
            .create_definition(
                pool,
                "generic",
                "poison-missing-rev",
                &complete_spec("poison"),
            )
            .await?;
        let healthy_def = rt
            .create_definition(pool, "generic", "healthy-run", &complete_spec("healthy"))
            .await?;
        let poison_run = Uuid::now_v7();
        let healthy_run = Uuid::now_v7();
        rt.start(pool, poison_run, poison_def.definition_id, json!({}))
            .await?;
        rt.start(pool, healthy_run, healthy_def.definition_id, json!({}))
            .await?;

        sqlx::query(
            "ALTER TABLE workflow.runs \
             DROP CONSTRAINT runs_definition_id_revision_fkey",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "UPDATE workflow.definitions SET active_revision = NULL WHERE definition_id = $1",
        )
        .bind(poison_def.definition_id)
        .execute(pool)
        .await?;
        sqlx::query(
            "ALTER TABLE workflow.definition_revisions \
             DISABLE TRIGGER workflow_definition_revisions_immutable",
        )
        .execute(pool)
        .await?;
        sqlx::query("DELETE FROM workflow.definition_revisions WHERE definition_id = $1")
            .bind(poison_def.definition_id)
            .execute(pool)
            .await?;
        sqlx::query(
            "ALTER TABLE workflow.definition_revisions \
             ENABLE TRIGGER workflow_definition_revisions_immutable",
        )
        .execute(pool)
        .await?;

        let report = rt.tick_with_budget(pool, 8).await?;
        assert_eq!(report.item_errors, 1);
        assert_eq!(report.runs_advanced, 1);
        assert_eq!(report.replay_mismatches, 0);

        let healthy = rt.get_run(pool, healthy_run).await?;
        assert_eq!(healthy.status, "completed");
        assert_eq!(healthy.end_reason.as_deref(), Some("healthy"));
        let poison = rt.get_run(pool, poison_run).await?;
        assert_eq!(poison.status, "failed");
        assert_eq!(poison.end_reason.as_deref(), Some("missing_revision"));
        let events = history(&rt, pool, poison_run).await?;
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![HistoryKind::RunStarted, HistoryKind::RunFailed]
        );
        assert_eq!(events[1].payload["reason"], json!("missing_revision"));
        assert_eq!(
            events[1].payload["error"],
            json!("workflow.revision_not_found")
        );
        let metrics = rt.metrics();
        assert_eq!(metrics.runtime_errors, 1);
        assert_eq!(metrics.runs_failed, 1);
        assert_eq!(metrics.runs_completed, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn checksum_mismatch_in_pinned_revision_fails_run_loudly() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "checksum-mismatch", &complete_spec("ok"))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        sqlx::query(
            "ALTER TABLE workflow.definition_revisions \
             DISABLE TRIGGER workflow_definition_revisions_immutable",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "UPDATE workflow.definition_revisions \
             SET checksum = decode(repeat('00', 32), 'hex') \
             WHERE definition_id = $1 AND revision = 1",
        )
        .bind(definition.definition_id)
        .execute(pool)
        .await?;
        sqlx::query(
            "ALTER TABLE workflow.definition_revisions \
             ENABLE TRIGGER workflow_definition_revisions_immutable",
        )
        .execute(pool)
        .await?;

        let report = rt.tick(pool).await?;
        assert_eq!(report.item_errors, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("checksum_mismatch"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![HistoryKind::RunStarted, HistoryKind::RunFailed]
        );
        assert_eq!(events[1].payload["reason"], json!("checksum_mismatch"));
        assert_eq!(
            events[1].payload["error"],
            json!("workflow.revision_checksum_mismatch")
        );
        assert_eq!(rt.metrics().runtime_errors, 1);
        assert_eq!(rt.metrics().runs_failed, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn unknown_history_kind_fails_run_loudly_with_safe_error_code() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "unknown-kind", &complete_spec("ok"))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload) \
             VALUES ($1, 2, 'bogus_kind', '{}'::jsonb)",
        )
        .bind(run_id)
        .execute(pool)
        .await?;

        let report = rt.tick(pool).await?;
        assert_eq!(report.item_errors, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("unknown_history_kind"));
        let rows: Vec<(i64, String, Value)> = sqlx::query_as(
            "SELECT seq, kind, payload FROM workflow.history_events \
             WHERE run_id = $1 ORDER BY seq",
        )
        .bind(run_id)
        .fetch_all(pool)
        .await?;
        assert_eq!(
            rows.iter()
                .map(|(_, kind, _)| kind.as_str())
                .collect::<Vec<_>>(),
            vec!["run_started", "bogus_kind", "run_failed"]
        );
        assert_eq!(rows[2].2["reason"], json!("unknown_history_kind"));
        assert_eq!(rows[2].2["error"], json!("workflow.unknown_history_kind"));
        assert_eq!(rt.metrics().runtime_errors, 1);
        assert_eq!(rt.metrics().runs_failed, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn storage_constraint_failure_rolls_back_and_stages_metrics() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "constraint-run", &complete_spec("done"))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        assert_eq!(rt.metrics().history_appends, 1);
        sqlx::query(
            "ALTER TABLE workflow.runs \
             ADD CONSTRAINT wf_test_reject_completed CHECK (status <> 'completed')",
        )
        .execute(pool)
        .await?;

        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_claimed, 1);
        assert_eq!(report.runs_advanced, 0);
        assert_eq!(report.item_errors, 1);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("constraint_violation"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![HistoryKind::RunStarted, HistoryKind::RunFailed]
        );
        assert_eq!(events[1].payload["reason"], json!("constraint_violation"));
        assert_eq!(
            events[1].payload["error"],
            json!("workflow.constraint_violation")
        );

        let metrics = rt.metrics();
        assert_eq!(
            metrics.history_appends, 2,
            "rolled-back appends must not count"
        );
        assert_eq!(metrics.history_events_appended, 2);
        assert_eq!(metrics.runtime_errors, 1);
        assert_eq!(metrics.runs_failed, 1);
        assert_eq!(metrics.runs_completed, 0);
        let buckets = metrics.history_append_latency_buckets;
        assert_eq!(buckets[7], metrics.history_appends);
        for pair in buckets.windows(2) {
            assert!(pair[0] <= pair[1], "buckets must be cumulative");
        }
        assert!(metrics.history_append_nanos_total > 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn slow_activity_handler_renews_leases_across_ttl_without_duplicate_execution() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let rt = runtime_with(WorkflowRuntimeConfig {
            lease_ttl: Duration::from_millis(150),
            tick_budget: 4,
            ..WorkflowRuntimeConfig::default()
        })
        .with_activity(
            "slow",
            fn_activity(move |_input| {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(450)).await;
                    Ok(json!({"ok": true}))
                }
            }),
        );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "slow-activity",
                &activity_spec("slow", 3, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;

        let (first, second) = tokio::join!(rt.tick(pool), rt.tick(pool));
        let first = first?;
        let second = second?;
        assert_eq!(first.item_errors + second.item_errors, 0);
        assert_eq!(first.activities_completed + second.activities_completed, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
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
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "done");

        let later = rt.tick(pool).await?;
        assert_eq!(later.item_errors, 0);
        assert_eq!(later.activities_completed, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(history(&rt, pool, run_id).await?.len(), 6);
        assert_eq!(rt.metrics().lease_reclaims, 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn seeded_pii_is_stripped_from_persisted_payloads_tasks_and_activity_io() -> TestResult {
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
                    Ok(json!({
                        "result": "ok",
                        "email": "person@example.com",
                        "profile": {
                            "full_name": "Ada",
                            "phone": "555-0100",
                            "note": "keep"
                        },
                        "token": "secret-token"
                    }))
                }
            }),
        );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "pii-activity",
                &activity_spec("deliver", 3, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(
            pool,
            run_id,
            definition.definition_id,
            json!({
                "order": 7,
                "email": "person@example.com",
                "profile": {
                    "phone": "555-0100",
                    "name": "Ada",
                    "password": "hunter2"
                },
                "secret": "top-secret",
                "correlation_id": "corr-flow-1"
            }),
        )
        .await?;
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.correlation_id.as_deref(), Some("corr-flow-1"));
        assert_eq!(
            run.input,
            json!({"order": 7, "profile": {}, "correlation_id": "corr-flow-1"})
        );

        let report = rt.tick(pool).await?;
        assert_eq!(report.activities_completed, 1);
        assert_eq!(report.item_errors, 0);
        let calls = seen.lock().expect("lock").clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].input, json!({"order": 42}));
        assert_eq!(calls[0].correlation_id.as_deref(), Some("corr-flow-1"));

        let events = history(&rt, pool, run_id).await?;
        assert_eq!(events[0].payload["correlation_id"], json!("corr-flow-1"));
        assert_eq!(events[0].payload["input"], run.input);
        assert_eq!(events[2].kind, HistoryKind::ActivityScheduled);
        assert_eq!(events[2].payload["correlation_id"], json!("corr-flow-1"));
        assert_eq!(events[3].kind, HistoryKind::ActivityCompleted);
        assert_eq!(events[3].payload["correlation_id"], json!("corr-flow-1"));
        assert_eq!(
            events[3].payload["output"],
            json!({"result": "ok", "profile": {"note": "keep"}})
        );
        for event in &events {
            assert!(
                event.payload.to_string().contains("corr-flow-1"),
                "event {:?} must carry correlation",
                event.kind
            );
            assert!(event.payload.to_string().len() < 1000);
        }

        let forbidden = [
            "person@example.com",
            "Ada",
            "555-0100",
            "hunter2",
            "top-secret",
            "secret-token",
            "\"email\"",
            "\"password\"",
            "\"phone\"",
            "\"full_name\"",
            "\"token\"",
        ];
        let (run_text,): (String,) =
            sqlx::query_as("SELECT input::text FROM workflow.runs WHERE run_id = $1")
                .bind(run_id)
                .fetch_one(pool)
                .await?;
        let history_texts: Vec<String> = sqlx::query_scalar(
            "SELECT payload::text FROM workflow.history_events WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_all(pool)
        .await?;
        let task_texts: Vec<String> = sqlx::query_scalar(
            "SELECT payload::text FROM ops.tasks \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_all(pool)
        .await?;
        assert_eq!(task_texts.len(), 1);
        for text in std::iter::once(&run_text)
            .chain(history_texts.iter())
            .chain(task_texts.iter())
        {
            for value in forbidden {
                assert!(
                    !text.contains(value),
                    "persisted payload leaked {value}: {text}"
                );
            }
        }
        assert!(task_texts[0].contains("corr-flow-1"));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn correlation_ids_propagate_and_invalid_values_are_rejected_without_echo() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let timer_def = rt
            .create_definition(pool, "generic", "corr-timer", &timer_spec(3600))
            .await?;
        let timer_run = Uuid::now_v7();
        let run = rt
            .start(
                pool,
                timer_run,
                timer_def.definition_id,
                json!({"correlation_id": "corr-start.1", "note": "ok"}),
            )
            .await?;
        assert_eq!(run.correlation_id.as_deref(), Some("corr-start.1"));
        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_advanced, 1);
        let events = history(&rt, pool, timer_run).await?;
        assert_eq!(events.len(), 3);
        for event in &events {
            assert_eq!(event.payload["correlation_id"], json!("corr-start.1"));
        }
        let (task_text,): (String,) = sqlx::query_as(
            "SELECT payload::text FROM ops.tasks \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(timer_run.to_string())
        .fetch_one(pool)
        .await?;
        assert!(task_text.contains("corr-start.1"));

        let bad_value = "bad correlation value";
        for key in ["correlation_id", "trace_id"] {
            let bad_run = Uuid::now_v7();
            let mut input = json!({"note": "x"});
            input[key] = json!(bad_value);
            let error = rt
                .start(pool, bad_run, timer_def.definition_id, input)
                .await
                .expect_err("invalid correlation must be rejected");
            assert_eq!(error.code(), "workflow.invalid_correlation_id");
            assert!(!error.to_string().contains(bad_value));
            let (count,): (i64,) =
                sqlx::query_as("SELECT count(*)::bigint FROM workflow.runs WHERE run_id = $1")
                    .bind(bad_run)
                    .fetch_one(pool)
                    .await?;
            assert_eq!(count, 0);
        }

        let signal_def = rt
            .create_definition(pool, "generic", "corr-signal", &signal_spec("go"))
            .await?;
        let signal_run = Uuid::now_v7();
        let run = rt
            .start(pool, signal_run, signal_def.definition_id, json!({}))
            .await?;
        assert_eq!(run.correlation_id, None);
        rt.tick(pool).await?;
        let invalid = rt
            .signal(
                pool,
                signal_run,
                "go",
                "api:bad-corr",
                json!({"trace_id": bad_value}),
            )
            .await
            .expect_err("invalid signal correlation must be rejected");
        assert_eq!(invalid.code(), "workflow.invalid_correlation_id");
        assert!(!invalid.to_string().contains(bad_value));
        let (bad_signals,): (i64,) = sqlx::query_as(
            "SELECT count(*)::bigint FROM workflow.signals WHERE dedupe_key = 'api:bad-corr'",
        )
        .fetch_one(pool)
        .await?;
        assert_eq!(bad_signals, 0);

        let receipt = rt
            .signal(
                pool,
                signal_run,
                "go",
                "api:good-corr",
                json!({"correlation_id": "corr-signal-2", "email": "pii@example.com"}),
            )
            .await?;
        let (signal_corr, signal_payload): (Option<String>, String) = sqlx::query_as(
            "SELECT correlation_id, payload::text FROM workflow.signals WHERE signal_id = $1",
        )
        .bind(receipt.signal_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(signal_corr.as_deref(), Some("corr-signal-2"));
        assert!(!signal_payload.contains("pii@example.com"));
        assert!(!signal_payload.contains("\"email\""));
        assert!(signal_payload.contains("corr-signal-2"));

        let report = rt.tick(pool).await?;
        assert_eq!(report.signals_processed, 1);
        let run = rt.get_run(pool, signal_run).await?;
        assert_eq!(run.status, "completed");
        assert_eq!(run.correlation_id.as_deref(), Some("corr-signal-2"));
        let events = history(&rt, pool, signal_run).await?;
        assert_eq!(events.len(), 6);
        assert!(events[0].payload.get("correlation_id").is_none());
        assert_eq!(events[3].payload["correlation_id"], json!("corr-signal-2"));
        assert_eq!(events[4].payload["correlation_id"], json!("corr-signal-2"));
        assert_eq!(events[5].payload["correlation_id"], json!("corr-signal-2"));
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn failure_logs_stay_pii_free_and_include_correlation_id() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let logs = Arc::new(Mutex::new(Vec::new()));
        let _guard = tracing::subscriber::set_default(CaptureSubscriber {
            events: Arc::clone(&logs),
        });
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "log-pii", &complete_spec("ok"))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(
            pool,
            run_id,
            definition.definition_id,
            json!({
                "correlation_id": "corr-log-1",
                "email": "person@example.com",
                "secret": "top-secret"
            }),
        )
        .await?;
        sqlx::query(
            "INSERT INTO workflow.history_events (run_id, seq, kind, payload) \
             VALUES ($1, 2, 'bogus_kind', '{}'::jsonb)",
        )
        .bind(run_id)
        .execute(pool)
        .await?;
        let report = rt.tick(pool).await?;
        assert_eq!(report.item_errors, 1);
        let captured = logs.lock().expect("lock").clone();
        assert!(
            captured
                .iter()
                .any(|line| line.contains("workflow run failed")),
            "captured: {captured:?}"
        );
        assert!(
            captured.iter().any(|line| line.contains("corr-log-1")),
            "captured: {captured:?}"
        );
        for line in &captured {
            for forbidden in [
                "person@example.com",
                "top-secret",
                "\"email\"",
                "\"secret\"",
            ] {
                assert!(!line.contains(forbidden), "log leaked PII: {line}");
            }
        }
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn dead_timer_task_fails_run_and_preserves_dead_row() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "dead-timer", &timer_spec(0))
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        advance_run_only(&rt, pool, 1).await?;
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(run_id.to_string())
        .execute(pool)
        .await?;
        let queue = TaskQueue::new(RuntimeConfig::default()).expect("queue");
        let mut claim_tx = pool.begin().await?;
        let tasks = queue
            .claim(
                &mut claim_tx,
                store::WORKFLOW_TIMER_TASK,
                Duration::from_millis(60),
                1,
            )
            .await?;
        claim_tx.commit().await?;
        assert_eq!(tasks.len(), 1);
        let task_id = tasks[0].lease.task_id;
        sqlx::query("UPDATE ops.tasks SET attempts = max_attempts WHERE id = $1")
            .bind(task_id)
            .execute(pool)
            .await?;
        tokio::time::sleep(Duration::from_millis(120)).await;

        let report = rt.tick(pool).await?;
        assert_eq!(report.tasks_reclaimed, 1);
        assert_eq!(report.dead_timers_failed, 1);
        assert_eq!(report.item_errors, 0);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("timer_failed:wait"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::TimerScheduled,
                HistoryKind::RunFailed
            ]
        );
        assert_eq!(events[3].payload["reason"], json!("timer_failed:wait"));
        assert_eq!(events[3].payload["error"], json!("timer_task_dead"));
        assert_eq!(events[3].payload["node_id"], json!("wait"));
        let (task_status, attempts, max_attempts): (String, i32, i32) =
            sqlx::query_as("SELECT status, attempts, max_attempts FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(task_status, "dead");
        assert_eq!(attempts, max_attempts);
        let (task_kind, reason): (String, String) = sqlx::query_as(
            "SELECT task_kind, reason FROM workflow.dead_task_handling WHERE task_id = $1",
        )
        .bind(task_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(task_kind, store::WORKFLOW_TIMER_TASK);
        assert_eq!(reason, "dead_timer_failed");

        let next = rt.tick(pool).await?;
        assert_eq!(next.dead_timers_failed, 0);
        assert_eq!(history(&rt, pool, run_id).await?.len(), 4);
        let metrics = rt.metrics();
        assert_eq!(metrics.dead_timers_failed, 1);
        assert_eq!(metrics.runs_failed, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn dead_activity_task_fails_run_and_preserves_dead_row() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "dead-activity",
                &activity_spec("work", 1, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        advance_run_only(&rt, pool, 1).await?;
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .execute(pool)
        .await?;
        let queue = TaskQueue::new(RuntimeConfig::default()).expect("queue");
        let mut claim_tx = pool.begin().await?;
        let tasks = queue
            .claim(
                &mut claim_tx,
                store::WORKFLOW_ACTIVITY_TASK,
                Duration::from_millis(60),
                1,
            )
            .await?;
        claim_tx.commit().await?;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].attempts, 1);
        assert_eq!(tasks[0].max_attempts, 1);
        let task_id = tasks[0].lease.task_id;
        tokio::time::sleep(Duration::from_millis(120)).await;

        let report = rt.tick(pool).await?;
        assert_eq!(report.tasks_reclaimed, 1);
        assert_eq!(report.dead_activities_failed, 1);
        assert_eq!(report.item_errors, 0);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("activity_failed:work"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityFailed,
                HistoryKind::RunFailed
            ]
        );
        assert_eq!(events[3].payload["attempt"], json!(1));
        assert_eq!(events[3].payload["terminal"], json!(true));
        assert_eq!(events[3].payload["permanent"], json!(false));
        assert_eq!(events[3].payload["error"], json!("lease_expired"));
        assert_eq!(events[4].payload["reason"], json!("activity_failed:work"));
        let (task_status,): (String,) =
            sqlx::query_as("SELECT status FROM ops.tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(pool)
                .await?;
        assert_eq!(task_status, "dead");
        let (task_kind, reason): (String, String) = sqlx::query_as(
            "SELECT task_kind, reason FROM workflow.dead_task_handling WHERE task_id = $1",
        )
        .bind(task_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(task_kind, store::WORKFLOW_ACTIVITY_TASK);
        assert_eq!(reason, "dead_activity_failed");

        let next = rt.tick(pool).await?;
        assert_eq!(next.dead_activities_failed, 0);
        assert_eq!(history(&rt, pool, run_id).await?.len(), 5);
        let metrics = rt.metrics();
        assert_eq!(metrics.dead_activities_failed, 1);
        assert_eq!(metrics.runs_failed, 1);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn payload_boundaries_allow_exact_limit_and_reject_overflow_without_side_effects(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;

        let signal_def = rt
            .create_definition(pool, "generic", "payload-signal", &signal_spec("go"))
            .await?;
        let signal_run = Uuid::now_v7();
        rt.start(pool, signal_run, signal_def.definition_id, json!({}))
            .await?;
        let base = json!({"pad": ""});
        let base_len = jsonb_text_len(pool, &base).await? as usize;
        let exact = json!({"pad": "x".repeat(65_536 - base_len)});
        assert_eq!(jsonb_text_len(pool, &exact).await?, 65_536);
        let receipt = rt
            .signal(pool, signal_run, "go", "api:exact-65536", exact)
            .await?;
        let stored_len: i64 = sqlx::query_scalar(
            "SELECT octet_length(payload::text)::bigint \
             FROM workflow.signals WHERE signal_id = $1",
        )
        .bind(receipt.signal_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(stored_len, 65_536);
        let over = json!({"pad": "x".repeat(65_537 - base_len)});
        let error = rt
            .signal(pool, signal_run, "go", "api:over-65537", over)
            .await
            .expect_err("oversized signal must fail");
        assert_eq!(error.code(), "workflow.payload_too_large");
        let (signal_count,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM workflow.signals")
                .fetch_one(pool)
                .await?;
        assert_eq!(signal_count, 1, "rejected signal must not persist");

        let start_def = rt
            .create_definition(pool, "generic", "payload-start", &complete_spec("ok"))
            .await?;
        let revision = rt.get_revision(pool, start_def.definition_id, 1).await?;
        let checksum: [u8; 32] = revision
            .checksum
            .as_slice()
            .try_into()
            .expect("32-byte checksum");
        let wrapper_base =
            run_started_payload(start_def.definition_id, 1, &checksum, &json!({"pad": ""}));
        let wrapper_base_len = jsonb_text_len(pool, &wrapper_base).await? as usize;
        let exact_input = json!({"pad": "x".repeat(65_536 - wrapper_base_len)});
        let exact_wrapper =
            run_started_payload(start_def.definition_id, 1, &checksum, &exact_input);
        assert_eq!(jsonb_text_len(pool, &exact_wrapper).await?, 65_536);
        let accepted_run = Uuid::now_v7();
        rt.start(pool, accepted_run, start_def.definition_id, exact_input)
            .await?;
        let stored_len: i64 = sqlx::query_scalar(
            "SELECT octet_length(payload::text)::bigint \
             FROM workflow.history_events WHERE run_id = $1 AND seq = 1",
        )
        .bind(accepted_run)
        .fetch_one(pool)
        .await?;
        assert_eq!(stored_len, 65_536);

        let over_input = json!({"pad": "x".repeat(65_537 - wrapper_base_len)});
        let over_wrapper = run_started_payload(start_def.definition_id, 1, &checksum, &over_input);
        assert_eq!(jsonb_text_len(pool, &over_wrapper).await?, 65_537);
        let rejected_run = Uuid::now_v7();
        let error = rt
            .start(pool, rejected_run, start_def.definition_id, over_input)
            .await
            .expect_err("oversized RunStarted wrapper must fail");
        assert_eq!(error.code(), "workflow.payload_too_large");
        let (run_count,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM workflow.runs WHERE run_id = $1")
                .bind(rejected_run)
                .fetch_one(pool)
                .await?;
        assert_eq!(run_count, 0);
        let (history_count,): (i64,) = sqlx::query_as(
            "SELECT count(*)::bigint FROM workflow.history_events WHERE run_id = $1",
        )
        .bind(rejected_run)
        .fetch_one(pool)
        .await?;
        assert_eq!(history_count, 0);
        let metrics = rt.metrics();
        assert_eq!(metrics.runs_started, 2);
        assert_eq!(metrics.history_appends, 2);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn oversized_activity_output_becomes_permanent_failure_without_huge_history() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime().with_activity(
            "blob",
            fn_activity(|_input| async move {
                Ok(json!({
                    "blob": "x".repeat(70_000),
                    "email": "person@example.com"
                }))
            }),
        );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "oversized-output",
                &activity_spec("blob", 3, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        let report = rt.tick(pool).await?;
        assert_eq!(report.activities_failed, 1);
        assert_eq!(report.item_errors, 0);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "failed");
        assert_eq!(run.end_reason.as_deref(), Some("activity_failed:work"));
        let events = history(&rt, pool, run_id).await?;
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            vec![
                HistoryKind::RunStarted,
                HistoryKind::NodeEntered,
                HistoryKind::ActivityScheduled,
                HistoryKind::ActivityFailed,
                HistoryKind::RunFailed
            ]
        );
        assert_eq!(events[3].payload["error"], json!("output_too_large"));
        assert_eq!(events[3].payload["terminal"], json!(true));
        assert_eq!(events[3].payload["permanent"], json!(true));
        assert_eq!(events[3].payload["attempt"], json!(1));
        let max_len: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(octet_length(payload::text)), 0)::bigint \
             FROM workflow.history_events WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await?;
        assert!(max_len < 65_536, "history must stay bounded, max={max_len}");
        for event in &events {
            let text = event.payload.to_string();
            assert!(!text.contains("person@example.com"));
            assert!(
                text.len() < 1000,
                "event payload too large: {} bytes",
                text.len()
            );
        }
        let (task_status, last_error): (String, Option<String>) = sqlx::query_as(
            "SELECT status, last_error FROM ops.tasks \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "dead");
        assert_eq!(last_error.as_deref(), Some("output_too_large"));
        let (marker_reason,): (String,) = sqlx::query_as(
            "SELECT h.reason FROM workflow.dead_task_handling h \
             JOIN ops.tasks t ON t.id = h.task_id \
             WHERE t.kind = $1 AND t.payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(marker_reason, "run_terminal");

        let next = rt.tick(pool).await?;
        assert_eq!(next.item_errors, 0);
        assert_eq!(history(&rt, pool, run_id).await?.len(), 5);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn activity_dispatch_disabled_leaves_task_pending_and_run_waiting() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let rt = runtime_with(WorkflowRuntimeConfig {
            activity_dispatch: false,
            ..WorkflowRuntimeConfig::default()
        })
        .with_activity(
            "work",
            fn_activity(move |_input| {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"ok": true}))
                }
            }),
        );
        let pool = &db.pool;
        let definition = rt
            .create_definition(
                pool,
                "generic",
                "dispatch-off",
                &activity_spec("work", 3, 5, 10),
            )
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        let report = rt.tick(pool).await?;
        assert_eq!(report.runs_advanced, 1);
        assert_eq!(report.activities_completed, 0);
        assert_eq!(report.activities_failed, 0);
        assert_eq!(report.item_errors, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let run = rt.get_run(pool, run_id).await?;
        assert_eq!(run.status, "waiting");
        let (task_status,): (String,) = sqlx::query_as(
            "SELECT status FROM ops.tasks \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(run_id.to_string())
        .fetch_one(pool)
        .await?;
        assert_eq!(task_status, "pending");

        let enabled_calls = Arc::new(AtomicUsize::new(0));
        let enabled_counter = Arc::clone(&enabled_calls);
        let enabled = runtime().with_activity(
            "work",
            fn_activity(move |_input| {
                let counter = Arc::clone(&enabled_counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"ok": true}))
                }
            }),
        );
        let report = enabled.tick(pool).await?;
        assert_eq!(report.activities_completed, 1);
        assert_eq!(enabled_calls.load(Ordering::SeqCst), 1);
        assert_eq!(enabled.get_run(pool, run_id).await?.status, "completed");
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn tick_reports_gauges_and_staged_history_latency_histogram() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime_with(WorkflowRuntimeConfig {
            activity_dispatch: false,
            tick_budget: 8,
            ..WorkflowRuntimeConfig::default()
        });
        let pool = &db.pool;
        let timer_def = rt
            .create_definition(pool, "generic", "gauge-timer", &timer_spec(3600))
            .await?;
        let activity_def = rt
            .create_definition(
                pool,
                "generic",
                "gauge-activity",
                &activity_spec("work", 3, 5, 10),
            )
            .await?;
        let complete_def = rt
            .create_definition(pool, "generic", "gauge-complete", &complete_spec("ok"))
            .await?;

        let activity_run = Uuid::now_v7();
        rt.start(pool, activity_run, activity_def.definition_id, json!({}))
            .await?;
        advance_run_only(&rt, pool, 1).await?;
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '15 seconds' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_ACTIVITY_TASK)
        .bind(activity_run.to_string())
        .execute(pool)
        .await?;

        let busy_timer_run = Uuid::now_v7();
        rt.start(pool, busy_timer_run, timer_def.definition_id, json!({}))
            .await?;
        advance_run_only(&rt, pool, 1).await?;
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '25 seconds' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(busy_timer_run.to_string())
        .execute(pool)
        .await?;
        {
            let mut tx = pool.begin().await?;
            let claimed = store::claim_run_for_event(
                &mut tx,
                busy_timer_run,
                Uuid::now_v7(),
                Duration::from_secs(30),
            )
            .await?;
            assert!(claimed.is_some());
            tx.commit().await?;
        }

        let stuck_run = Uuid::now_v7();
        rt.start(pool, stuck_run, timer_def.definition_id, json!({}))
            .await?;
        advance_run_only(&rt, pool, 1).await?;
        sqlx::query(
            "UPDATE ops.tasks SET status = 'done' \
             WHERE kind = $1 AND payload->>'run_id' = $2",
        )
        .bind(store::WORKFLOW_TIMER_TASK)
        .bind(stuck_run.to_string())
        .execute(pool)
        .await?;

        let complete_run = Uuid::now_v7();
        rt.start(pool, complete_run, complete_def.definition_id, json!({}))
            .await?;
        rt.signal(pool, stuck_run, "go", "api:gauge-signal", json!({}))
            .await?;
        sqlx::query(
            "INSERT INTO ops.outbox (topic, payload, dedupe_key, available_at) \
             VALUES ('test.topic', '{}'::jsonb, 'gauge-outbox', now() - interval '30 seconds')",
        )
        .execute(pool)
        .await?;

        let report = rt.tick(pool).await?;
        assert_eq!(report.item_errors, 0);
        assert_eq!(report.runs_advanced, 1);
        assert_eq!(report.signals_pending, 1);
        assert!(report.activity_task_lag_seconds >= 10, "{report:?}");
        assert!(report.timer_task_lag_seconds >= 20, "{report:?}");
        assert!(report.task_lag_seconds >= 20, "{report:?}");
        assert!(report.outbox_lag_seconds >= 20, "{report:?}");
        assert_eq!(report.stuck_waiting_runs, 1);
        let mut conn = pool.acquire().await?;
        let counts = store::runs_by_status_counts(&mut conn).await?;
        drop(conn);
        assert_eq!(report.runs_by_status, counts);
        assert_eq!(report.runs_by_status[1], 3);
        assert_eq!(report.runs_by_status[2], 1);

        let metrics = rt.metrics();
        assert_eq!(metrics.task_lag_seconds, report.task_lag_seconds);
        assert_eq!(
            metrics.timer_task_lag_seconds,
            report.timer_task_lag_seconds
        );
        assert_eq!(
            metrics.activity_task_lag_seconds,
            report.activity_task_lag_seconds
        );
        assert_eq!(metrics.outbox_lag_seconds, report.outbox_lag_seconds);
        assert_eq!(metrics.signals_pending, report.signals_pending);
        assert_eq!(metrics.stuck_waiting_runs, report.stuck_waiting_runs);
        assert_eq!(metrics.runs_by_status, report.runs_by_status);
        let buckets = metrics.history_append_latency_buckets;
        assert_eq!(buckets.len(), 8);
        assert_eq!(buckets[7], metrics.history_appends);
        for pair in buckets.windows(2) {
            assert!(pair[0] <= pair[1], "buckets must be cumulative");
        }
        assert!(metrics.history_appends >= 6);
        assert!(metrics.history_append_nanos_total > 0);
        Ok(())
    }
    .await;
    finish(db, result).await
}

#[tokio::test]
async fn audit_rows_record_definition_lifecycle_and_cancel() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let rt = runtime();
        let pool = &db.pool;
        let definition = rt
            .create_definition(pool, "generic", "audited", &complete_spec("v1"))
            .await?;
        let published = rt
            .publish_revision(pool, definition.definition_id, &complete_spec("v2"))
            .await?;
        assert_eq!(published.revision, 2);
        rt.set_active_revision(pool, definition.definition_id, 2)
            .await?;
        let run_id = Uuid::now_v7();
        rt.start(pool, run_id, definition.definition_id, json!({}))
            .await?;
        rt.cancel(pool, run_id, "audit cancel").await?;

        let rows: Vec<(
            i64,
            String,
            String,
            Option<String>,
            Option<String>,
            Value,
            String,
            String,
        )> = sqlx::query_as(
            "SELECT seq, event_type, actor_type, subject_type, subject_id, payload, \
                    prev_hash, entry_hash \
             FROM app.audit_log WHERE event_type LIKE 'workflow.%' ORDER BY seq",
        )
        .fetch_all(pool)
        .await?;
        assert_eq!(rows.len(), 4);
        let expected = [
            (
                "workflow.definition.created",
                "workflow_definition",
                Some(definition.definition_id.to_string()),
            ),
            (
                "workflow.revision.published",
                "workflow_definition",
                Some(definition.definition_id.to_string()),
            ),
            (
                "workflow.revision.activated",
                "workflow_definition",
                Some(definition.definition_id.to_string()),
            ),
            (
                "workflow.run.cancelled",
                "workflow_run",
                Some(run_id.to_string()),
            ),
        ];
        for (index, (event_type, subject_type, subject_id)) in expected.iter().enumerate() {
            let (
                seq,
                kind,
                actor,
                actual_subject_type,
                actual_subject_id,
                _,
                prev_hash,
                entry_hash,
            ) = &rows[index];
            assert_eq!(*seq, index as i64 + 1);
            assert_eq!(kind, event_type);
            assert_eq!(actor, "system");
            assert_eq!(actual_subject_type.as_deref(), Some(*subject_type));
            assert_eq!(actual_subject_id.as_deref(), subject_id.as_deref());
            assert_eq!(prev_hash.len(), 64);
            assert_eq!(entry_hash.len(), 64);
            if index > 0 {
                assert_eq!(prev_hash, &rows[index - 1].7, "audit hash chain must link");
            }
        }
        assert_eq!(rows[0].5["kind"], json!("generic"));
        assert_eq!(rows[0].5["name"], json!("audited"));
        assert_eq!(rows[0].5["revision"], json!(1));
        assert_eq!(rows[1].5["revision"], json!(2));
        assert_eq!(rows[2].5["revision"], json!(2));
        assert_eq!(rows[3].5["reason"], json!("audit cancel"));
        Ok(())
    }
    .await;
    finish(db, result).await
}

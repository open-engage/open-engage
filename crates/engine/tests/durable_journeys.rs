#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! DUR-004 journey runtime adapter integration tests on disposable PostgreSQL 18.

use std::time::Duration;

use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use open_engage_engine::journeys::{self, JourneyRuntime};
use open_engage_storage::durable::{
    FailOutcome, Failure, RuntimeConfig, RuntimeError, MAX_ERROR_BYTES,
};
use open_engage_storage::journeys as store;
use open_engage_storage::journeys::{
    drain_journey_bridge, JourneyRuntimeAdapter, JourneyRuntimeConfig,
};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn cfg() -> Config {
    Config {
        database_url: String::new(),
        master_key: Vec::new(),
        pii_hash_key: Vec::new(),
        kdl_dsn: None,
        export_dir: String::new(),
        http_addr: String::new(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

fn adapter_config(runtime: RuntimeConfig, bridge_batch: usize) -> JourneyRuntimeConfig {
    JourneyRuntimeConfig {
        runtime,
        lease_ttl: Duration::from_secs(30),
        claim_batch: 100,
        bridge_batch,
    }
}

async fn durable_tick(pool: &PgPool) -> TestResult {
    journeys::tick_with_mode(pool, &cfg(), JourneyRuntime::Durable).await?;
    Ok(())
}

async fn seed_signal(
    pool: &PgPool,
    signal_type: &str,
    dedupe_key: &str,
    event_type: Option<&str>,
    user_id: &str,
    payload: Value,
) -> TestResult<(Uuid, Option<Uuid>)> {
    let signal_id = Uuid::now_v7();
    let event_id = event_type.map(|_| Uuid::now_v7());
    sqlx::query(
        "INSERT INTO journeys.journey_signals \
         (signal_id, signal_type, dedupe_key, event_id, event_type, user_id, occurred_at, payload) \
         VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), $7)",
    )
    .bind(signal_id)
    .bind(signal_type)
    .bind(dedupe_key)
    .bind(event_id)
    .bind(event_type)
    .bind(user_id)
    .bind(payload)
    .execute(pool)
    .await?;
    Ok((signal_id, event_id))
}

async fn seed_run(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    node: &str,
) -> TestResult<Uuid> {
    let run = store::create_run(
        pool,
        journey_id,
        version,
        user_id,
        1,
        node,
        json!({"trigger_type": "api"}),
    )
    .await?;
    Ok(run.run_id)
}

#[allow(clippy::too_many_arguments)]
async fn seed_waiter(
    pool: &PgPool,
    journey_id: Uuid,
    version: i32,
    user_id: &str,
    node: &str,
    wait_type: &str,
    event_type: Option<&str>,
    due_at: Option<DateTime<Utc>>,
) -> TestResult<Uuid> {
    let run_id = seed_run(pool, journey_id, version, user_id, node).await?;
    sqlx::query(
        "UPDATE journeys.journey_runs SET status = 'waiting', updated_at = clock_timestamp() \
         WHERE run_id = $1",
    )
    .bind(run_id)
    .execute(pool)
    .await?;
    store::insert_waiter(
        pool, run_id, node, journey_id, user_id, wait_type, event_type, due_at,
    )
    .await?;
    Ok(run_id)
}

async fn task_status(
    pool: &PgPool,
    kind: &str,
    dedupe_key: &str,
) -> TestResult<(String, i32, i64)> {
    let row: (String, i32, i64) = sqlx::query_as(
        "SELECT status, attempts, fencing_token FROM ops.tasks WHERE kind = $1 AND dedupe_key = $2",
    )
    .bind(kind)
    .bind(dedupe_key)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

#[tokio::test]
async fn event_signal_runs_journey_through_durable_task() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 event",
            "always",
            json!({
                "trigger": {"type": "event", "event": "dur004_signup"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-signup-1",
            Some("dur004_signup"),
            "usr_dur004_evt",
            json!({}),
        )
        .await?;

        durable_tick(&db.pool).await?;

        let run: (String, String) = sqlx::query_as(
            "SELECT status, context->>'trigger_type' FROM journeys.journey_runs \
             WHERE journey_id = $1 AND user_id = 'usr_dur004_evt'",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(run, ("completed".to_string(), "event".to_string()));
        let signal: (String, Option<String>, bool, bool) = sqlx::query_as(
            "SELECT status, error, processed_at IS NOT NULL, lease_id IS NULL \
             FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(signal, ("processed".to_string(), None, true, true));
        let dedupe = format!("journey.signal:{signal_id}");
        assert_eq!(
            task_status(&db.pool, "journey.signal", &dedupe).await?,
            ("done".to_string(), 1, 1)
        );
        let payload: Value = sqlx::query_scalar(
            "SELECT payload FROM ops.tasks WHERE kind = 'journey.signal' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(payload["signal_id"], signal_id.to_string());
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn duration_waiter_fires_through_timer_task() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 timer",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_duration", "duration": "P1D"},
                    {"id": "end", "type": "end", "outcome": "completed"}
                ],
                "edges": [{"from": "wait", "to": "end", "label": "next"}]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_timer",
            "wait",
            "duration",
            None,
            Some(Utc::now() - chrono::Duration::seconds(1)),
        )
        .await?;

        durable_tick(&db.pool).await?;

        let run: (String, Option<String>) = sqlx::query_as(
            "SELECT status, end_reason FROM journeys.journey_runs WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            run,
            ("completed".to_string(), Some("completed".to_string()))
        );
        let waiter: (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status, fired_reason, lease_id IS NULL FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            waiter,
            ("fired".to_string(), Some("timer".to_string()), true)
        );
        let dedupe = format!("journey.waiter:{run_id}:wait");
        assert_eq!(
            task_status(&db.pool, "journey.timer", &dedupe).await?,
            ("done".to_string(), 1, 1)
        );
        let payload: Value = sqlx::query_scalar(
            "SELECT payload FROM ops.tasks WHERE kind = 'journey.timer' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(payload["run_id"], run_id.to_string());
        assert_eq!(payload["node_id"], "wait");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn event_waiter_matches_untimed_early_and_timeout_paths() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 event wait",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_until_event", "event": "dur004_paid", "timeout": "P7D"},
                    {"id": "end", "type": "end", "outcome": "completed"},
                    {"id": "timeout_end", "type": "end", "outcome": "completed"}
                ],
                "edges": [
                    {"from": "wait", "to": "end", "label": "matched"},
                    {"from": "wait", "to": "timeout_end", "label": "timeout"}
                ]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;

        // Untimed event waiter maps to journey.event_waiter.
        let untimed = store::create_journey(
            &db.pool,
            "dur004 untimed event wait",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_until_event", "event": "dur004_untimed"},
                    {"id": "end", "type": "end", "outcome": "completed"}
                ],
                "edges": [{"from": "wait", "to": "end", "label": "matched"}]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, untimed.journey_id, untimed.version).await?;
        let untimed_run = seed_waiter(
            &db.pool,
            untimed.journey_id,
            untimed.version,
            "usr_dur004_untimed",
            "wait",
            "event",
            Some("dur004_untimed"),
            None,
        )
        .await?;
        let timed_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_early",
            "wait",
            "event",
            Some("dur004_paid"),
            Some(Utc::now() + chrono::Duration::days(1)),
        )
        .await?;

        durable_tick(&db.pool).await?;
        assert_eq!(
            task_status(
                &db.pool,
                "journey.event_waiter",
                &format!("journey.waiter:{untimed_run}:wait")
            )
            .await?,
            ("pending".to_string(), 0, 0)
        );
        assert_eq!(
            task_status(
                &db.pool,
                "journey.timer",
                &format!("journey.waiter:{timed_run}:wait")
            )
            .await?,
            ("pending".to_string(), 0, 0)
        );

        let (_, event_id) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-untimed-1",
            Some("dur004_untimed"),
            "usr_dur004_untimed",
            json!({}),
        )
        .await?;
        seed_signal(
            &db.pool,
            "event",
            "event:dur004-early-1",
            Some("dur004_paid"),
            "usr_dur004_early",
            json!({}),
        )
        .await?;
        durable_tick(&db.pool).await?;

        let untimed_state: (String, Option<String>, Option<Uuid>) = sqlx::query_as(
            "SELECT status, fired_reason, fired_by_event_id FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(untimed_run)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            untimed_state,
            (
                "fired".to_string(),
                Some("event".to_string()),
                event_id
            )
        );
        assert_eq!(
            task_status(
                &db.pool,
                "journey.event_waiter",
                &format!("journey.waiter:{untimed_run}:wait")
            )
            .await?,
            ("done".to_string(), 1, 1)
        );
        let early_state: (String, Option<String>) = sqlx::query_as(
            "SELECT r.status, w.fired_reason FROM journeys.journey_runs r \
             JOIN journeys.journey_waiters w ON w.run_id = r.run_id \
             WHERE r.run_id = $1 AND w.node_id = 'wait'",
        )
        .bind(timed_run)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            early_state,
            ("completed".to_string(), Some("event".to_string())),
            "early event must claim the timer task before its future due_at"
        );
        assert_eq!(
            task_status(
                &db.pool,
                "journey.timer",
                &format!("journey.waiter:{timed_run}:wait")
            )
            .await?,
            ("done".to_string(), 1, 1)
        );

        // Event-wait timeout path fires through the timer task.
        let timeout_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_timeout",
            "wait",
            "event",
            Some("dur004_paid"),
            Some(Utc::now() - chrono::Duration::seconds(1)),
        )
        .await?;
        durable_tick(&db.pool).await?;
        let timeout_state: (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT r.status, w.fired_reason, r.end_reason FROM journeys.journey_runs r \
             JOIN journeys.journey_waiters w ON w.run_id = r.run_id \
             WHERE r.run_id = $1 AND w.node_id = 'wait'",
        )
        .bind(timeout_run)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            timeout_state,
            (
                "completed".to_string(),
                Some("timeout".to_string()),
                Some("completed".to_string())
            )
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
async fn bridge_maps_signal_and_waiter_kinds_and_is_idempotent() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 bridge kinds",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-bridge-1",
            Some("dur004_bridge"),
            "usr_dur004_bridge_sig",
            json!({}),
        )
        .await?;
        let duration_due = Utc::now() + chrono::Duration::hours(1);
        let timeout_due = Utc::now() + chrono::Duration::hours(2);
        let duration_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_bridge_dur",
            "dur",
            "duration",
            None,
            Some(duration_due),
        )
        .await?;
        let timeout_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_bridge_timeout",
            "ev_timeout",
            "event",
            Some("dur004_later"),
            Some(timeout_due),
        )
        .await?;
        let open_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_bridge_open",
            "ev_open",
            "event",
            Some("dur004_never"),
            None,
        )
        .await?;

        assert_eq!(
            JourneyRuntimeAdapter::new(JourneyRuntimeConfig {
                bridge_batch: 0,
                ..JourneyRuntimeConfig::default()
            })
            .expect_err("zero bridge batch must fail")
            .code(),
            "runtime.invalid_batch_size"
        );
        assert_eq!(
            JourneyRuntimeAdapter::new(JourneyRuntimeConfig {
                lease_ttl: Duration::ZERO,
                ..JourneyRuntimeConfig::default()
            })
            .expect_err("zero lease ttl must fail")
            .code(),
            "runtime.invalid_lease_ttl"
        );
        assert_eq!(
            JourneyRuntimeAdapter::new(JourneyRuntimeConfig {
                claim_batch: 101,
                ..JourneyRuntimeConfig::default()
            })
            .expect_err("oversized claim batch must fail")
            .code(),
            "runtime.invalid_batch_size"
        );
        let adapter = JourneyRuntimeAdapter::new(adapter_config(RuntimeConfig::default(), 100))?;
        let first = adapter.bridge_legacy_rows(&db.pool).await?;
        assert_eq!((first.signals_bridged, first.waiters_bridged), (1, 3));
        let second = adapter.bridge_legacy_rows(&db.pool).await?;
        assert_eq!((second.signals_bridged, second.waiters_bridged), (0, 0));
        let total: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter')",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(total, 4);

        let (payload, due): (Value, DateTime<Utc>) = sqlx::query_as(
            "SELECT payload, due_at FROM ops.tasks WHERE kind = 'journey.signal' AND dedupe_key = $1",
        )
        .bind(format!("journey.signal:{signal_id}"))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(payload["signal_id"], signal_id.to_string());
        assert!(due <= Utc::now());

        for (run_id, node, kind, expected_due) in [
            (duration_run, "dur", "journey.timer", Some(duration_due)),
            (timeout_run, "ev_timeout", "journey.timer", Some(timeout_due)),
            (open_run, "ev_open", "journey.event_waiter", None),
        ] {
            let dedupe = format!("journey.waiter:{run_id}:{node}");
            let (payload, due): (Value, DateTime<Utc>) = sqlx::query_as(
                "SELECT payload, due_at FROM ops.tasks WHERE kind = $1 AND dedupe_key = $2",
            )
            .bind(kind)
            .bind(&dedupe)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(payload["run_id"], run_id.to_string());
            assert_eq!(payload["node_id"], node);
            if let Some(expected) = expected_due {
                assert!((due - expected).num_milliseconds().abs() < 50);
            } else {
                assert!(due <= Utc::now(), "untimed event waiter is due immediately");
            }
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
async fn bridge_is_bounded_and_legacy_and_runtime_claims_are_disjoint() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 bridge bounded",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (first_signal, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-bounded-1",
            Some("dur004_bounded"),
            "usr_dur004_bound_a",
            json!({}),
        )
        .await?;
        let (second_signal, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-bounded-2",
            Some("dur004_bounded"),
            "usr_dur004_bound_b",
            json!({}),
        )
        .await?;
        let past = Utc::now() - chrono::Duration::seconds(1);
        let first_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_bound_wa",
            "wait",
            "duration",
            None,
            Some(past),
        )
        .await?;
        let second_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_bound_wb",
            "wait",
            "duration",
            None,
            Some(past),
        )
        .await?;

        let adapter = JourneyRuntimeAdapter::new(adapter_config(RuntimeConfig::default(), 1))?;
        let bridged = adapter.bridge_legacy_rows(&db.pool).await?;
        assert_eq!((bridged.signals_bridged, bridged.waiters_bridged), (1, 1));
        let mapped: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter')",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(mapped, 2);
        let mapped_signal: Uuid = sqlx::query_scalar(
            "SELECT (payload->>'signal_id')::uuid FROM ops.tasks WHERE kind = 'journey.signal'",
        )
        .fetch_one(&db.pool)
        .await?;
        let mapped_waiter: Uuid = sqlx::query_scalar(
            "SELECT (payload->>'run_id')::uuid FROM ops.tasks WHERE kind = 'journey.timer'",
        )
        .fetch_one(&db.pool)
        .await?;

        let legacy_lease = Uuid::now_v7();
        let legacy_signals = store::claim_signals(&db.pool, legacy_lease, 10).await?;
        assert_eq!(legacy_signals.len(), 1);
        assert_ne!(legacy_signals[0].signal_id, mapped_signal);
        assert!(
            mapped_signal == first_signal || mapped_signal == second_signal,
            "mapped signal must be one of the seeded signals"
        );
        let legacy_waiters = store::claim_due_waiters(&db.pool, legacy_lease, 10).await?;
        assert_eq!(legacy_waiters.len(), 1);
        assert_ne!(legacy_waiters[0].run_id, mapped_waiter);
        assert!(mapped_waiter == first_run || mapped_waiter == second_run);

        let claimed_signals = adapter.claim_signals(&db.pool).await?;
        assert_eq!(claimed_signals.len(), 1);
        assert_eq!(claimed_signals[0].signal.signal_id, mapped_signal);
        assert_ne!(claimed_signals[0].signal.signal_id, legacy_signals[0].signal_id);
        let claimed_waiters = adapter.claim_due_waiters(&db.pool).await?;
        assert_eq!(claimed_waiters.len(), 1);
        assert_eq!(claimed_waiters[0].waiter.run_id, mapped_waiter);
        assert_ne!(claimed_waiters[0].waiter.run_id, legacy_waiters[0].run_id);

        // Each row is owned by exactly one side.
        let signal_owners: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(mapped_signal)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal_owners,
            ("processing".to_string(), Some(claimed_signals[0].task.lease.lease_id))
        );
        let waiter_owner: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(mapped_waiter)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            waiter_owner,
            ("claimed".to_string(), Some(claimed_waiters[0].task.lease.lease_id))
        );
        assert_ne!(
            legacy_signals[0].signal_id, claimed_signals[0].signal.signal_id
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
async fn scheduled_signal_defers_without_attempt_loss_then_fans_out_and_replays_once() -> TestResult
{
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_dur004_u', '{\"country\":\"TR\"}')")
            .execute(&db.pool)
            .await?;
        let rule = json!({"type": "attribute", "attribute": "country", "op": "eq", "value": "TR"});
        let segment = open_engage_storage::segments::create_segment(
            &db.pool,
            "dur004-sched-aud",
            None,
            "dynamic",
            Some(rule),
            None,
        )
        .await?;
        let journey = store::create_journey(
            &db.pool,
            "dur004 sched",
            "always",
            json!({
                "trigger": {
                    "type": "scheduled",
                    "cron": "* * * * *",
                    "timezone": "UTC",
                    "segment_id": segment.segment_id
                },
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "scheduled",
            &format!("scheduled:{}:dur004-1", journey.journey_id),
            None,
            "system",
            json!({
                "journey_id": journey.journey_id.to_string(),
                "segment_id": segment.segment_id.to_string()
            }),
        )
        .await?;

        durable_tick(&db.pool).await?;
        let signal: (String, Option<String>) = sqlx::query_as(
            "SELECT status, error FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal,
            ("pending".to_string(), Some("audience_pending".to_string()))
        );
        let dedupe = format!("journey.signal:{signal_id}");
        let task: (String, i32, i64, Option<String>) = sqlx::query_as(
            "SELECT status, attempts, fencing_token, last_error FROM ops.tasks \
             WHERE kind = 'journey.signal' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            task,
            (
                "pending".to_string(),
                0,
                1,
                Some("audience_pending".to_string())
            ),
            "deferral must reschedule without consuming an attempt"
        );

        open_engage_engine::segments::tick(&db.pool, &cfg()).await?;
        durable_tick(&db.pool).await?;
        let runs: Vec<String> = sqlx::query_scalar(
            "SELECT user_id FROM journeys.journey_runs WHERE journey_id = $1 ORDER BY user_id",
        )
        .bind(journey.journey_id)
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(runs, vec!["usr_dur004_u".to_string()]);
        let processed: (String, Option<String>) = sqlx::query_as(
            "SELECT status, error FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(processed, ("processed".to_string(), None));
        assert_eq!(
            task_status(&db.pool, "journey.signal", &dedupe).await?,
            ("done".to_string(), 1, 2)
        );

        // Replayed occurrence: re-open the legacy row as stale processing. The
        // terminal task is re-armed but the preserved snapshot prevents a second run.
        sqlx::query("UPDATE journeys.journey_runs SET status = 'completed', ended_at = clock_timestamp() WHERE journey_id = $1")
            .bind(journey.journey_id)
            .execute(&db.pool)
            .await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET status = 'processing', lease_id = uuidv7(), \
             lease_until = clock_timestamp() - interval '1 second' WHERE signal_id = $1",
        )
        .bind(signal_id)
        .execute(&db.pool)
        .await?;
        durable_tick(&db.pool).await?;
        let total_runs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(total_runs, 1);
        assert_eq!(
            task_status(&db.pool, "journey.signal", &dedupe).await?,
            ("done".to_string(), 1, 3)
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
async fn scheduled_fanout_pages_are_bounded_and_complete_all_members() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let segment = open_engage_storage::segments::create_segment(
            &db.pool,
            "dur004-sched-page-aud",
            None,
            "static",
            None,
            None,
        )
        .await?;
        for i in 0..55 {
            let user = format!("usr_dur004_page_{i:02}");
            sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ($1)")
                .bind(&user)
                .execute(&db.pool)
                .await?;
            open_engage_storage::segments::apply_membership(
                &db.pool,
                segment.segment_id,
                &user,
                true,
                1,
            )
            .await?;
        }
        let journey = store::create_journey(
            &db.pool,
            "dur004 sched page",
            "always",
            json!({
                "trigger": {
                    "type": "scheduled",
                    "cron": "* * * * *",
                    "timezone": "UTC",
                    "segment_id": segment.segment_id
                },
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "scheduled",
            &format!("scheduled:{}:dur004-page", journey.journey_id),
            None,
            "system",
            json!({
                "journey_id": journey.journey_id.to_string(),
                "segment_id": segment.segment_id.to_string()
            }),
        )
        .await?;
        durable_tick(&db.pool).await?;
        let runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1")
                .bind(journey.journey_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(runs, 55);
        let signal_status: String =
            sqlx::query_scalar("SELECT status FROM journeys.journey_signals WHERE signal_id = $1")
                .bind(signal_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(signal_status, "processed");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn quiet_hours_reschedules_waiter_task_without_consuming_attempt() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_dur004_quiet', '{}')",
        )
        .execute(&db.pool)
        .await?;
        let now = Utc::now();
        let start = (now - chrono::Duration::hours(1))
            .format("%H:%M")
            .to_string();
        let end = (now + chrono::Duration::hours(1))
            .format("%H:%M")
            .to_string();
        let journey = store::create_journey(
            &db.pool,
            "dur004 quiet",
            "always",
            json!({
                "trigger": {
                    "type": "api",
                    "quiet_hours": {"start": start, "end": end, "timezone": "UTC"}
                },
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_duration", "duration": "PT1S"},
                    {"id": "end", "type": "end", "outcome": "completed"}
                ],
                "edges": [{"from": "wait", "to": "end", "label": "next"}]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let run = store::create_run(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_quiet",
            1,
            "wait",
            json!({"trigger_type": "api"}),
        )
        .await?;
        durable_tick(&db.pool).await?;
        sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run.run_id)
        .execute(&db.pool)
        .await?;

        durable_tick(&db.pool).await?;
        let waiter: (String, DateTime<Utc>, i32) = sqlx::query_as(
            "SELECT status, due_at, attempts FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run.run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter.0, "waiting");
        assert!(waiter.1 > Utc::now() + chrono::Duration::seconds(30));
        assert_eq!(waiter.2, 1);
        let dedupe = format!("journey.waiter:{}:wait", run.run_id);
        let task: (String, i32, i64, DateTime<Utc>) = sqlx::query_as(
            "SELECT status, attempts, fencing_token, due_at FROM ops.tasks \
             WHERE kind = 'journey.timer' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((task.0.as_str(), task.1, task.2), ("pending", 0, 1));
        assert!((task.3 - waiter.1).num_milliseconds().abs() < 50);
        let run_status: String =
            sqlx::query_scalar("SELECT status FROM journeys.journey_runs WHERE run_id = $1")
                .bind(run.run_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(run_status, "waiting");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn stale_settlement_is_fenced_and_crashed_lease_replays_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 crash",
            "always",
            json!({
                "trigger": {"type": "event", "event": "dur004_crash"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-crash-1",
            Some("dur004_crash"),
            "usr_dur004_crash",
            json!({}),
        )
        .await?;
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let first = adapter.claim_signals(&db.pool).await?;
        assert_eq!(first.len(), 1);
        let stale_lease = first[0].task.lease;

        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(stale_lease.task_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .execute(&db.pool)
        .await?;
        let reclaimed = adapter.reclaim_expired(&db.pool).await?;
        assert_eq!(reclaimed.requeued, 1);
        let second = adapter.claim_signals(&db.pool).await?;
        assert_eq!(second.len(), 1);
        assert_ne!(second[0].task.lease.lease_id, stale_lease.lease_id);

        let stale = adapter
            .settle_signal(&db.pool, &stale_lease, signal_id, "processed", None)
            .await;
        assert!(matches!(stale, Err(RuntimeError::StaleLease { .. })));
        let owned: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            owned,
            (
                "processing".to_string(),
                Some(second[0].task.lease.lease_id)
            ),
            "stale worker must not change the new owner's legacy row"
        );

        // Simulate a crash after claim: expire the lease and let the worker
        // tick reclaim, replay, and settle the signal exactly once.
        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(second[0].task.lease.task_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .execute(&db.pool)
        .await?;
        durable_tick(&db.pool).await?;
        let runs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1 AND user_id = 'usr_dur004_crash'",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(runs, 1);
        let signal: (String, bool) = sqlx::query_as(
            "SELECT status, lease_id IS NULL FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(signal, ("processed".to_string(), true));
        let dedupe = format!("journey.signal:{signal_id}");
        assert_eq!(
            task_status(&db.pool, "journey.signal", &dedupe).await?,
            ("done".to_string(), 3, 5)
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
async fn exhausted_tasks_mark_legacy_signal_and_waiter_failed() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 dead",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-dead-1",
            Some("dur004_dead"),
            "usr_dur004_dead_sig",
            json!({}),
        )
        .await?;
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_dead_wait",
            "wait",
            "duration",
            None,
            Some(Utc::now() - chrono::Duration::seconds(1)),
        )
        .await?;

        let runtime = RuntimeConfig {
            default_max_attempts: 1,
            ..RuntimeConfig::default()
        };
        let adapter = JourneyRuntimeAdapter::new(adapter_config(runtime, 10))?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let signals = adapter.claim_signals(&db.pool).await?;
        assert_eq!(signals.len(), 1);
        let waiters = adapter.claim_due_waiters(&db.pool).await?;
        assert_eq!(waiters.len(), 1);

        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' \
             WHERE kind IN ('journey.signal', 'journey.timer', 'journey.event_waiter')",
        )
        .execute(&db.pool)
        .await?;
        let reclaimed = adapter.reclaim_expired(&db.pool).await?;
        assert_eq!(reclaimed.dead, 2);

        let signal: (String, Option<String>, bool, bool) = sqlx::query_as(
            "SELECT status, error, processed_at IS NOT NULL, lease_id IS NULL \
             FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(signal.0, "failed");
        assert!(signal.1.is_some());
        assert!(signal.2 && signal.3);
        let waiter: (String, bool, bool) = sqlx::query_as(
            "SELECT status, completed_at IS NOT NULL, lease_id IS NULL \
             FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter, ("failed".to_string(), true, true));
        let dead: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter') AND status = 'dead'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(dead, 2);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn drain_bridge_restores_legacy_rows_and_legacy_tick_resumes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let signal_journey = store::create_journey(
            &db.pool,
            "dur004 drain signal",
            "always",
            json!({
                "trigger": {"type": "event", "event": "dur004_drain"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, signal_journey.journey_id, signal_journey.version)
            .await?;
        let wait_journey = store::create_journey(
            &db.pool,
            "dur004 drain wait",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_duration", "duration": "P1D"},
                    {"id": "end", "type": "end", "outcome": "completed"}
                ],
                "edges": [{"from": "wait", "to": "end", "label": "next"}]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, wait_journey.journey_id, wait_journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-drain-1",
            Some("dur004_drain"),
            "usr_dur004_drain",
            json!({}),
        )
        .await?;
        let run_id = seed_waiter(
            &db.pool,
            wait_journey.journey_id,
            wait_journey.version,
            "usr_dur004_drain_wait",
            "wait",
            "duration",
            None,
            Some(Utc::now() - chrono::Duration::seconds(1)),
        )
        .await?;

        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let claimed_signal = adapter.claim_signals(&db.pool).await?;
        let claimed_waiter = adapter.claim_due_waiters(&db.pool).await?;
        assert_eq!((claimed_signal.len(), claimed_waiter.len()), (1, 1));

        let first = drain_journey_bridge(&db.pool, 1).await?;
        assert_eq!(first.tasks_deleted, 1);
        let second = drain_journey_bridge(&db.pool, 1).await?;
        assert_eq!(second.tasks_deleted, 1);
        let third = drain_journey_bridge(&db.pool, 1).await?;
        assert_eq!(third.tasks_deleted, 0);

        let tasks: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter') \
             AND status IN ('pending', 'claimed', 'dead')",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(tasks, 0);
        let signal: (String, bool, Option<String>) = sqlx::query_as(
            "SELECT status, lease_id IS NULL, error FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(signal, ("pending".to_string(), true, None));
        let waiter: (String, bool) = sqlx::query_as(
            "SELECT status, lease_id IS NULL FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter, ("waiting".to_string(), true));

        // Rollback: the default legacy tick claims and completes both rows
        // without creating durable tasks.
        journeys::tick(&db.pool, &cfg()).await?;
        let signal_status: String = sqlx::query_scalar(
            "SELECT status FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(signal_status, "processed");
        let waiter_status: String = sqlx::query_scalar(
            "SELECT status FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter_status, "fired");
        let new_tasks: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter')",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(new_tasks, 0);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn timed_event_waiter_failure_preserves_deadline_and_times_out() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 timed event failure",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_until_event", "event": "dur004_timeout_fail", "timeout": "P1D"},
                    {"id": "end", "type": "end", "outcome": "completed"},
                    {"id": "timeout_end", "type": "end", "outcome": "completed"}
                ],
                "edges": [
                    {"from": "wait", "to": "end", "label": "matched"},
                    {"from": "wait", "to": "timeout_end", "label": "timeout"}
                ]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let deadline = Utc::now() + chrono::Duration::hours(1);
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_timeout_fail",
            "wait",
            "event",
            Some("dur004_timeout_fail"),
            Some(deadline),
        )
        .await?;
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let claimed = adapter
            .claim_event_waiters(&db.pool, "dur004_timeout_fail", "usr_dur004_timeout_fail")
            .await?;
        assert_eq!(claimed.len(), 1);
        let lease = claimed[0].task.lease;
        let outcome = adapter
            .fail_waiter(
                &db.pool,
                &lease,
                run_id,
                "wait",
                Failure::transient("journey.processing_failed"),
            )
            .await?;
        assert!(matches!(outcome, FailOutcome::Retried { .. }));
        let waiter: (String, Option<Uuid>, DateTime<Utc>, i32) = sqlx::query_as(
            "SELECT status, lease_id, due_at, attempts FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter.0, "waiting");
        assert_eq!(waiter.1, None);
        assert!((waiter.2 - deadline).num_milliseconds().abs() < 50);
        assert_eq!(waiter.3, 1);
        let dedupe = format!("journey.waiter:{run_id}:wait");
        let task: (String, i32, i32, DateTime<Utc>, Option<String>) = sqlx::query_as(
            "SELECT status, attempts, max_attempts, due_at, last_error FROM ops.tasks \
             WHERE kind = 'journey.timer' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            (task.0.as_str(), task.1, task.2),
            ("pending", 1, 8),
            "transient event-match failure must keep the attempt and retry"
        );
        assert!(
            (task.3 - deadline).num_milliseconds().abs() < 50,
            "waiter retry must retain the original timeout deadline, got {}",
            task.3
        );
        assert_eq!(task.4.as_deref(), Some("journey.processing_failed"));

        // Even if the task due_at is tampered earlier, the real legacy deadline
        // gates due-waiter claims and timeout firing.
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' WHERE kind = 'journey.timer' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .execute(&db.pool)
        .await?;
        let early = adapter.claim_due_waiters(&db.pool).await?;
        assert!(early.is_empty(), "timeout must wait for journey_waiters.due_at");
        let still_pending: (String, String) = sqlx::query_as(
            "SELECT t.status, w.status FROM ops.tasks t \
             JOIN journeys.journey_waiters w \
               ON t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
             WHERE t.kind = 'journey.timer' AND t.dedupe_key = $1",
        )
        .bind(&dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(still_pending, ("pending".to_string(), "waiting".to_string()));

        sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = 'journey.timer' AND dedupe_key = $1",
        )
        .bind(&dedupe)
        .execute(&db.pool)
        .await?;
        durable_tick(&db.pool).await?;
        let fired: (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status, fired_reason, lease_id IS NULL FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(fired, ("fired".to_string(), Some("timeout".to_string()), true));
        let run: (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT status, current_node_id, end_reason FROM journeys.journey_runs \
             WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            run,
            (
                "completed".to_string(),
                Some("timeout_end".to_string()),
                Some("completed".to_string())
            )
        );
        assert_eq!(
            task_status(&db.pool, "journey.timer", &dedupe).await?,
            ("done".to_string(), 2, 2)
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
async fn event_waiter_match_failure_does_not_settle_signal_processed() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 match failure",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_until_event", "event": "dur004_match_fail", "timeout": "P1D"},
                    {"id": "next_wait", "type": "wait_duration", "duration": "PT1S",
                     "quiet_hours": {"start": "not-a-time", "end": "not-a-time", "timezone": "UTC"}},
                    {"id": "end", "type": "end", "outcome": "completed"},
                    {"id": "timeout_end", "type": "end", "outcome": "completed"}
                ],
                "edges": [
                    {"from": "wait", "to": "next_wait", "label": "matched"},
                    {"from": "next_wait", "to": "end", "label": "next"},
                    {"from": "wait", "to": "timeout_end", "label": "timeout"}
                ]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_match_fail",
            "wait",
            "event",
            Some("dur004_match_fail"),
            Some(Utc::now() + chrono::Duration::hours(1)),
        )
        .await?;
        let (signal_id, event_id) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-match-fail-1",
            Some("dur004_match_fail"),
            "usr_dur004_match_fail",
            json!({}),
        )
        .await?;

        // The next node has invalid quiet hours, so run execution fails after
        // the event waiter is fired. The signal must stay failed/retryable, not
        // processed.
        durable_tick(&db.pool).await?;
        let signal: (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status, error, lease_id IS NULL FROM journeys.journey_signals \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal,
            (
                "pending".to_string(),
                Some("journey.processing_failed".to_string()),
                true
            )
        );
        let signal_dedupe = format!("journey.signal:{signal_id}");
        let signal_task: (String, i32, Option<String>) = sqlx::query_as(
            "SELECT status, attempts, last_error FROM ops.tasks \
             WHERE kind = 'journey.signal' AND dedupe_key = $1",
        )
        .bind(&signal_dedupe)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal_task,
            (
                "pending".to_string(),
                1,
                Some("journey.processing_failed".to_string())
            )
        );
        let waiter: (String, Option<String>, Option<Uuid>) = sqlx::query_as(
            "SELECT status, fired_reason, fired_by_event_id FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            waiter,
            ("fired".to_string(), Some("event".to_string()), event_id)
        );
        let waiter_dedupe = format!("journey.waiter:{run_id}:wait");
        assert_eq!(
            task_status(&db.pool, "journey.timer", &waiter_dedupe).await?,
            ("done".to_string(), 1, 1)
        );

        // Retrying the signal must not duplicate the matched event effect.
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = 'journey.signal' AND dedupe_key = $1",
        )
        .bind(&signal_dedupe)
        .execute(&db.pool)
        .await?;
        durable_tick(&db.pool).await?;
        let processed: (String, Option<String>) = sqlx::query_as(
            "SELECT status, error FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(processed, ("processed".to_string(), None));
        let runs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1 AND user_id = 'usr_dur004_match_fail'",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(runs, 1);
        let fired_after: (String, Option<String>, Option<Uuid>) = sqlx::query_as(
            "SELECT status, fired_reason, fired_by_event_id FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            fired_after,
            ("fired".to_string(), Some("event".to_string()), event_id)
        );
        assert_eq!(
            task_status(&db.pool, "journey.signal", &signal_dedupe).await?,
            ("done".to_string(), 2, 2)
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
async fn dead_waiters_and_signals_beyond_batch_are_not_resurrected() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 many dead",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let past = Utc::now() - chrono::Duration::seconds(5);
        let mut signal_ids = Vec::new();
        for i in 0..3 {
            let (id, _) = seed_signal(
                &db.pool,
                "event",
                &format!("event:dur004-many-dead-{i}"),
                Some("dur004_many_dead"),
                &format!("usr_dur004_many_dead_s{i}"),
                json!({}),
            )
            .await?;
            signal_ids.push(id);
        }
        let mut duration_runs = Vec::new();
        for i in 0..3 {
            let run_id = seed_waiter(
                &db.pool,
                journey.journey_id,
                journey.version,
                &format!("usr_dur004_many_dead_d{i}"),
                "wait",
                "duration",
                None,
                Some(past),
            )
            .await?;
            duration_runs.push(run_id);
        }
        let mut event_runs = Vec::new();
        for i in 0..3 {
            let user = format!("usr_dur004_many_dead_e{i}");
            let run_id = seed_waiter(
                &db.pool,
                journey.journey_id,
                journey.version,
                &user,
                "wait_ev",
                "event",
                Some("dur004_many_dead_event"),
                None,
            )
            .await?;
            event_runs.push((run_id, user));
        }

        let runtime = RuntimeConfig {
            default_max_attempts: 1,
            ..RuntimeConfig::default()
        };
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig {
            runtime,
            lease_ttl: Duration::from_secs(30),
            claim_batch: 2,
            bridge_batch: 100,
        })?;
        let bridged = adapter.bridge_legacy_rows(&db.pool).await?;
        assert_eq!((bridged.signals_bridged, bridged.waiters_bridged), (3, 6));

        let mut claimed_signals = 0;
        loop {
            let part = adapter.claim_signals(&db.pool).await?;
            if part.is_empty() {
                break;
            }
            claimed_signals += part.len();
        }
        assert_eq!(claimed_signals, 3);
        let mut claimed_due = 0;
        loop {
            let part = adapter.claim_due_waiters(&db.pool).await?;
            if part.is_empty() {
                break;
            }
            claimed_due += part.len();
        }
        assert_eq!(claimed_due, 3);
        let mut claimed_events = 0;
        for (_, user) in &event_runs {
            let part = adapter
                .claim_event_waiters(&db.pool, "dur004_many_dead_event", user)
                .await?;
            claimed_events += part.len();
        }
        assert_eq!(claimed_events, 3);

        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' \
             WHERE kind IN ('journey.signal', 'journey.timer', 'journey.event_waiter')",
        )
        .execute(&db.pool)
        .await?;
        let first = adapter.reclaim_expired(&db.pool).await?;
        assert_eq!(first.dead, 6, "two dead per kind across three kinds");
        let dead_after_first: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter') \
             AND status = 'dead' AND attempts = 1 AND max_attempts = 1",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(dead_after_first, 6);
        let failed_waiters: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_waiters WHERE status = 'failed'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            failed_waiters, 4,
            "all dead waiters across both waiter kinds must be marked failed in the same sweep"
        );
        let failed_signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE status = 'failed'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(failed_signals, 2);

        // Re-opening a dead waiter's legacy row must not re-arm its dead task.
        let (reopen_run, reopen_node): (Uuid, String) = sqlx::query_as(
            "SELECT w.run_id, w.node_id FROM journeys.journey_waiters w \
             JOIN ops.tasks t \
               ON t.dedupe_key = 'journey.waiter:' || w.run_id::text || ':' || w.node_id \
             WHERE t.status = 'dead' AND w.status = 'failed' LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_waiters SET status = 'waiting', lease_id = NULL, \
             lease_until = NULL, completed_at = NULL WHERE run_id = $1 AND node_id = $2",
        )
        .bind(reopen_run)
        .bind(&reopen_node)
        .execute(&db.pool)
        .await?;
        let bridge_after = adapter.bridge_legacy_rows(&db.pool).await?;
        assert_eq!(
            (bridge_after.signals_bridged, bridge_after.waiters_bridged),
            (0, 0),
            "bridge must not re-arm dead tasks"
        );
        let reopen_task: (String, i32, i32, i64) = sqlx::query_as(
            "SELECT status, attempts, max_attempts, fencing_token FROM ops.tasks \
             WHERE kind IN ('journey.timer', 'journey.event_waiter') \
               AND dedupe_key = 'journey.waiter:' || $1::text || ':' || $2",
        )
        .bind(reopen_run)
        .bind(&reopen_node)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(reopen_task.0, "dead");
        assert_eq!((reopen_task.1, reopen_task.2), (1, 1));

        let second = adapter.reclaim_expired(&db.pool).await?;
        assert_eq!(second.dead, 3);
        let total_dead: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter') \
             AND status = 'dead' AND attempts = 1 AND max_attempts = 1",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(total_dead, 9);
        let all_failed_waiters: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_waiters WHERE status = 'failed'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(all_failed_waiters, 6);
        let all_failed_signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE status = 'failed'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(all_failed_signals, 3);
        assert_eq!(
            adapter.bridge_legacy_rows(&db.pool).await?,
            open_engage_storage::journeys::BridgeOutcome::default()
        );
        durable_tick(&db.pool).await?;
        let resurrected: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN \
             ('journey.signal', 'journey.timer', 'journey.event_waiter') \
             AND (status <> 'dead' OR attempts <> 1 OR max_attempts <> 1)",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(resurrected, 0);
        // Silence unused helper variable warning while keeping ids asserted.
        for id in &signal_ids {
            let status: String = sqlx::query_scalar(
                "SELECT status FROM journeys.journey_signals WHERE signal_id = $1",
            )
            .bind(id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(status, "failed");
        }
        for run_id in &duration_runs {
            let status: String =
                sqlx::query_scalar("SELECT status FROM journeys.journey_waiters WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_one(&db.pool)
                    .await?;
            assert_eq!(status, "failed");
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
async fn concurrent_claims_are_unique_and_legacy_and_durable_are_disjoint() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 concurrent",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let adapter =
            JourneyRuntimeAdapter::new(adapter_config(RuntimeConfig::default(), 100))?;

        // Two durable workers race to claim the same bridged signals.
        let mut signal_ids = Vec::new();
        for i in 0..12 {
            let (id, _) = seed_signal(
                &db.pool,
                "event",
                &format!("event:dur004-conc-sig-{i}"),
                Some("dur004_conc"),
                &format!("usr_dur004_conc_s{i}"),
                json!({}),
            )
            .await?;
            signal_ids.push(id);
        }
        adapter.bridge_legacy_rows(&db.pool).await?;
        let a = adapter.clone();
        let b = adapter.clone();
        let (first, second) = tokio::join!(a.claim_signals(&db.pool), b.claim_signals(&db.pool));
        let claimed = first?.into_iter().chain(second?.into_iter()).collect::<Vec<_>>();
        let mut unique = std::collections::HashSet::new();
        for item in &claimed {
            assert!(unique.insert(item.signal.signal_id));
            let owner: (String, Option<Uuid>) = sqlx::query_as(
                "SELECT status, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
            )
            .bind(item.signal.signal_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(
                owner,
                (
                    "processing".to_string(),
                    Some(item.task.lease.lease_id)
                )
            );
        }
        assert_eq!(unique.len(), 12);
        assert_eq!(
            unique,
            signal_ids.iter().copied().collect::<std::collections::HashSet<_>>()
        );

        // Legacy and durable workers race on a fresh batch; each row has exactly
        // one owner and no row is claimed by both sides.
        let mut race_ids = Vec::new();
        for i in 0..12 {
            let (id, _) = seed_signal(
                &db.pool,
                "event",
                &format!("event:dur004-conc-race-{i}"),
                Some("dur004_conc_race"),
                &format!("usr_dur004_conc_r{i}"),
                json!({}),
            )
            .await?;
            race_ids.push(id);
        }
        let legacy_lease = Uuid::now_v7();
        let race_adapter = adapter.clone();
        let (legacy, durable) = tokio::join!(
            store::claim_signals(&db.pool, legacy_lease, 100),
            async {
                race_adapter.bridge_legacy_rows(&db.pool).await?;
                race_adapter.claim_signals(&db.pool).await
            }
        );
        let legacy = legacy?;
        let durable = durable?;
        let legacy_ids = legacy
            .iter()
            .map(|s| s.signal_id)
            .collect::<std::collections::HashSet<_>>();
        let durable_ids = durable
            .iter()
            .map(|s| s.signal.signal_id)
            .collect::<std::collections::HashSet<_>>();
        assert!(legacy_ids.is_disjoint(&durable_ids));
        // Any row left pending after an interleaving is drained by the next
        // legacy pass and remains owned by one side only.
        let leftover = store::claim_signals(&db.pool, legacy_lease, 100).await?;
        let leftover_ids = leftover
            .iter()
            .map(|s| s.signal_id)
            .collect::<std::collections::HashSet<_>>();
        assert!(leftover_ids.is_disjoint(&durable_ids));
        assert!(leftover_ids.is_disjoint(&legacy_ids));
        for id in &race_ids {
            let task: Option<(String, Option<Uuid>)> = sqlx::query_as(
                "SELECT status, lease_id FROM ops.tasks WHERE kind = 'journey.signal' \
                 AND dedupe_key = 'journey.signal:' || $1::text",
            )
            .bind(id)
            .fetch_optional(&db.pool)
            .await?;
            let row: (String, Option<Uuid>) = sqlx::query_as(
                "SELECT status, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
            )
            .bind(id)
            .fetch_one(&db.pool)
            .await?;
            if let Some((task_status, task_lease)) = task {
                assert_eq!(task_status, "claimed");
                assert_eq!(row.0, "processing");
                assert_eq!(row.1, task_lease);
                assert_ne!(row.1, Some(legacy_lease));
                assert!(durable_ids.contains(id));
            } else {
                assert_eq!(row.0, "processing");
                assert_eq!(row.1, Some(legacy_lease));
                assert!(legacy_ids.contains(id) || leftover_ids.contains(id));
            }
        }

        // Two durable workers race on due waiters; every waiter is claimed once.
        let past = Utc::now() - chrono::Duration::seconds(5);
        let mut waiter_runs = Vec::new();
        for i in 0..10 {
            let run_id = seed_waiter(
                &db.pool,
                journey.journey_id,
                journey.version,
                &format!("usr_dur004_conc_w{i}"),
                "wait",
                "duration",
                None,
                Some(past),
            )
            .await?;
            waiter_runs.push(run_id);
        }
        adapter.bridge_legacy_rows(&db.pool).await?;
        let a = adapter.clone();
        let b = adapter.clone();
        let (first, second) =
            tokio::join!(a.claim_due_waiters(&db.pool), b.claim_due_waiters(&db.pool));
        let claimed_waiters = first?
            .into_iter()
            .chain(second?.into_iter())
            .collect::<Vec<_>>();
        let mut unique_waiters = std::collections::HashSet::new();
        for item in &claimed_waiters {
            assert!(unique_waiters.insert(item.waiter.run_id));
            let owner: (String, Option<Uuid>) = sqlx::query_as(
                "SELECT status, lease_id FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
            )
            .bind(item.waiter.run_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(owner, ("claimed".to_string(), Some(item.task.lease.lease_id)));
        }
        assert_eq!(unique_waiters.len(), 10);
        assert_eq!(
            unique_waiters,
            waiter_runs.iter().copied().collect::<std::collections::HashSet<_>>()
        );

        // Concurrent targeted event claims hand the single task to one worker.
        let event_run = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_conc_evt",
            "wait_ev",
            "event",
            Some("dur004_conc_event"),
            None,
        )
        .await?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let a = adapter.clone();
        let b = adapter.clone();
        let (first, second) = tokio::join!(
            a.claim_event_waiters(&db.pool, "dur004_conc_event", "usr_dur004_conc_evt"),
            b.claim_event_waiters(&db.pool, "dur004_conc_event", "usr_dur004_conc_evt")
        );
        let first = first?;
        let second = second?;
        assert_eq!(first.len() + second.len(), 1);
        let winner = first.into_iter().chain(second.into_iter()).next().unwrap();
        assert_eq!(winner.waiter.run_id, event_run);
        let owner: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait_ev'",
        )
        .bind(event_run)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(owner, ("claimed".to_string(), Some(winner.task.lease.lease_id)));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn crash_after_effect_committed_before_settlement_settles_once() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let segment = open_engage_storage::segments::create_segment(
            &db.pool,
            "dur004 crash effect aud",
            None,
            "static",
            None,
            None,
        )
        .await?;
        sqlx::query("INSERT INTO identity.profiles (user_id) VALUES ('usr_dur004_crash_effect')")
            .execute(&db.pool)
            .await?;
        open_engage_storage::segments::apply_membership(
            &db.pool,
            segment.segment_id,
            "usr_dur004_crash_effect",
            true,
            1,
        )
        .await?;
        let journey = store::create_journey(
            &db.pool,
            "dur004 crash effect",
            "always",
            json!({
                "trigger": {
                    "type": "scheduled",
                    "cron": "* * * * *",
                    "timezone": "UTC",
                    "segment_id": segment.segment_id
                },
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "scheduled",
            "scheduled:dur004-crash-effect",
            None,
            "system",
            json!({
                "journey_id": journey.journey_id.to_string(),
                "segment_id": segment.segment_id.to_string()
            }),
        )
        .await?;
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let claimed = adapter.claim_signals(&db.pool).await?;
        let scheduled = claimed
            .iter()
            .find(|item| item.signal.signal_id == signal_id)
            .unwrap();
        let lease = scheduled.task.lease;

        // Commit the full fan-out effect, then "crash" before settlement:
        // the signal row and task remain owned by the abandoned lease.
        store::ensure_scheduled_snapshot(&db.pool, signal_id, segment.segment_id).await?;
        loop {
            let page = store::scheduled_fanout_page(&db.pool, signal_id, 50).await?;
            if page.is_empty() {
                break;
            }
            for (_, user_id) in page {
                store::create_scheduled_run_limited(
                    &db.pool,
                    signal_id,
                    journey.journey_id,
                    journey.version,
                    &user_id,
                    0,
                    "end",
                    json!({
                        "trigger_type": "scheduled",
                        "signal_id": signal_id.to_string()
                    }),
                    &journey.reentry_policy,
                    None,
                )
                .await?;
            }
        }
        let runs_before: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(runs_before, 1);

        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(lease.task_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .execute(&db.pool)
        .await?;

        durable_tick(&db.pool).await?;
        let runs_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs WHERE journey_id = $1",
        )
        .bind(journey.journey_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(runs_after, 1, "effect must settle once across crash recovery");
        let processed_members: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.schedule_fanout_members \
             WHERE signal_id = $1 AND processed = true",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(processed_members, 1);
        let signal: (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status, error, lease_id IS NULL FROM journeys.journey_signals \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal,
            ("processed".to_string(), None, true)
        );
        assert_eq!(
            task_status(&db.pool, "journey.signal", &format!("journey.signal:{signal_id}"))
                .await?,
            ("done".to_string(), 2, 3)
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
async fn stale_leases_and_legacy_cancellation_fence_settle_and_fail() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 stale fence",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        let past = Utc::now() - chrono::Duration::seconds(5);
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_stale_wait",
            "wait",
            "duration",
            None,
            Some(past),
        )
        .await?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let first = adapter.claim_due_waiters(&db.pool).await?;
        assert_eq!(first.len(), 1);
        let lease1 = first[0].task.lease;
        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(lease1.task_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_waiters SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .execute(&db.pool)
        .await?;
        let reclaimed = adapter.reclaim_expired(&db.pool).await?;
        assert_eq!(reclaimed.requeued, 1);
        let second = adapter.claim_due_waiters(&db.pool).await?;
        assert_eq!(second.len(), 1);
        let lease2 = second[0].task.lease;
        assert_ne!(lease1.lease_id, lease2.lease_id);

        assert!(matches!(
            adapter.settle_waiter(&db.pool, &lease1, run_id, "wait").await,
            Err(RuntimeError::StaleLease { .. })
        ));
        assert!(matches!(
            adapter
                .fail_waiter(
                    &db.pool,
                    &lease1,
                    run_id,
                    "wait",
                    Failure::transient("journey.processing_failed"),
                )
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        let waiter_owner: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            waiter_owner,
            ("claimed".to_string(), Some(lease2.lease_id))
        );

        let retry = adapter
            .fail_waiter(
                &db.pool,
                &lease2,
                run_id,
                "wait",
                Failure::transient("journey.processing_failed"),
            )
            .await?;
        assert!(matches!(retry, FailOutcome::Retried { .. }));
        let backoff: DateTime<Utc> = sqlx::query_scalar(
            "SELECT due_at FROM ops.tasks WHERE kind = 'journey.timer' \
             AND dedupe_key = 'journey.waiter:' || $1::text || ':wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert!(backoff > Utc::now(), "retry must respect backoff");
        assert!(adapter.claim_due_waiters(&db.pool).await?.is_empty());

        // Concurrent legacy cancellation makes the legacy update a no-op; the
        // task failure must roll back with a typed fencing error.
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' \
             WHERE kind = 'journey.timer' AND dedupe_key = 'journey.waiter:' || $1::text || ':wait'",
        )
        .bind(run_id)
        .execute(&db.pool)
        .await?;
        let third = adapter.claim_due_waiters(&db.pool).await?;
        assert_eq!(third.len(), 1);
        let lease3 = third[0].task.lease;
        store::cancel_waiter(&db.pool, run_id, "wait", "cancel").await?;
        assert!(matches!(
            adapter
                .fail_waiter(
                    &db.pool,
                    &lease3,
                    run_id,
                    "wait",
                    Failure::transient("journey.processing_failed"),
                )
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        let cancelled: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(cancelled, ("cancelled".to_string(), None));
        let task_holder: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM ops.tasks WHERE kind = 'journey.timer' \
             AND dedupe_key = 'journey.waiter:' || $1::text || ':wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            task_holder,
            ("claimed".to_string(), Some(lease3.lease_id)),
            "failed legacy update must not leave task state diverged"
        );
        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(lease3.task_id)
        .execute(&db.pool)
        .await?;
        assert_eq!(adapter.reclaim_expired(&db.pool).await?.requeued, 1);
        assert!(adapter.claim_due_waiters(&db.pool).await?.is_empty());
        assert_eq!(
            task_status(
                &db.pool,
                "journey.timer",
                &format!("journey.waiter:{run_id}:wait")
            )
            .await?,
            ("done".to_string(), 4, 6)
        );

        // Signal stale fencing and zero-row legacy update handling.
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-stale-sig-1",
            Some("dur004_stale"),
            "usr_dur004_stale_sig",
            json!({}),
        )
        .await?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let first = adapter.claim_signals(&db.pool).await?;
        assert_eq!(first.len(), 1);
        let sig1 = first[0].task.lease;
        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(sig1.task_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_signals SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE signal_id = $1",
        )
        .bind(signal_id)
        .execute(&db.pool)
        .await?;
        assert_eq!(adapter.reclaim_expired(&db.pool).await?.requeued, 1);
        let second = adapter.claim_signals(&db.pool).await?;
        assert_eq!(second.len(), 1);
        let sig2 = second[0].task.lease;
        assert!(matches!(
            adapter
                .settle_signal(&db.pool, &sig1, signal_id, "processed", None)
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        assert!(matches!(
            adapter
                .fail_signal(
                    &db.pool,
                    &sig1,
                    signal_id,
                    Failure::transient("journey.processing_failed"),
                )
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        let signal_owner: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal_owner,
            ("processing".to_string(), Some(sig2.lease_id))
        );
        let sig_retry = adapter
            .fail_signal(
                &db.pool,
                &sig2,
                signal_id,
                Failure::transient("journey.processing_failed"),
            )
            .await?;
        assert!(matches!(sig_retry, FailOutcome::Retried { .. }));
        assert!(adapter.claim_signals(&db.pool).await?.is_empty());
        sqlx::query(
            "UPDATE ops.tasks SET due_at = now() - interval '1 second' WHERE kind = 'journey.signal' \
             AND dedupe_key = 'journey.signal:' || $1::text",
        )
        .bind(signal_id)
        .execute(&db.pool)
        .await?;
        let third = adapter.claim_signals(&db.pool).await?;
        assert_eq!(third.len(), 1);
        let sig3 = third[0].task.lease;
        store::complete_signal(
            &db.pool,
            signal_id,
            sig3.lease_id,
            "failed",
            Some("concurrent"),
        )
        .await?;
        assert!(matches!(
            adapter
                .fail_signal(
                    &db.pool,
                    &sig3,
                    signal_id,
                    Failure::transient("journey.processing_failed"),
                )
                .await,
            Err(RuntimeError::StaleLease { .. })
        ));
        let signal_final: (String, Option<String>, Option<Uuid>) = sqlx::query_as(
            "SELECT status, error, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal_final,
            (
                "failed".to_string(),
                Some("concurrent".to_string()),
                None
            )
        );
        let sig_task_holder: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM ops.tasks WHERE kind = 'journey.signal' \
             AND dedupe_key = 'journey.signal:' || $1::text",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            sig_task_holder,
            ("claimed".to_string(), Some(sig3.lease_id))
        );
        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' WHERE id = $1",
        )
        .bind(sig3.task_id)
        .execute(&db.pool)
        .await?;
        assert_eq!(adapter.reclaim_expired(&db.pool).await?.requeued, 1);
        assert!(adapter.claim_signals(&db.pool).await?.is_empty());
        assert_eq!(
            task_status(
                &db.pool,
                "journey.signal",
                &format!("journey.signal:{signal_id}")
            )
            .await?,
            ("done".to_string(), 4, 6)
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
async fn event_waiter_claim_fences_legacy_lease_and_permanent_failure_is_dead() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 event fence",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_event_fence",
            "wait",
            "event",
            Some("dur004_event_fence"),
            None,
        )
        .await?;
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let foreign_lease = Uuid::now_v7();
        sqlx::query(
            "UPDATE journeys.journey_waiters SET status = 'claimed', lease_id = $2, \
             lease_until = clock_timestamp() + interval '1 hour' \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .bind(foreign_lease)
        .execute(&db.pool)
        .await?;
        assert!(
            adapter
                .claim_event_waiters(&db.pool, "dur004_event_fence", "usr_dur004_event_fence")
                .await?
                .is_empty(),
            "claim must not steal a live legacy lease"
        );
        sqlx::query(
            "UPDATE journeys.journey_waiters SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .execute(&db.pool)
        .await?;
        let claimed = adapter
            .claim_event_waiters(&db.pool, "dur004_event_fence", "usr_dur004_event_fence")
            .await?;
        assert_eq!(claimed.len(), 1);
        let lease = claimed[0].task.lease;
        assert_ne!(lease.lease_id, foreign_lease);
        assert!(
            adapter
                .claim_event_waiters(&db.pool, "dur004_event_fence", "usr_dur004_event_fence")
                .await?
                .is_empty()
        );
        let dead = adapter
            .fail_waiter(
                &db.pool,
                &lease,
                run_id,
                "wait",
                Failure::permanent("journey.processing_failed"),
            )
            .await?;
        assert!(matches!(dead, FailOutcome::Dead));
        let waiter: (String, bool, bool) = sqlx::query_as(
            "SELECT status, completed_at IS NOT NULL, lease_id IS NULL \
             FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter, ("failed".to_string(), true, true));
        assert_eq!(
            task_status(
                &db.pool,
                "journey.event_waiter",
                &format!("journey.waiter:{run_id}:wait")
            )
            .await?,
            ("dead".to_string(), 1, 1)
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
async fn permanent_segment_conflict_marks_signal_failed_with_sanitized_code() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 missing segment",
            "always",
            json!({
                "trigger": {
                    "type": "scheduled",
                    "cron": "* * * * *",
                    "timezone": "UTC",
                    "segment_id": Uuid::now_v7()
                },
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let missing_segment = Uuid::now_v7();
        let (signal_id, _) = seed_signal(
            &db.pool,
            "scheduled",
            "scheduled:dur004-missing-segment",
            None,
            "system",
            json!({
                "journey_id": journey.journey_id.to_string(),
                "segment_id": missing_segment.to_string()
            }),
        )
        .await?;

        durable_tick(&db.pool).await?;

        let signal: (String, Option<String>) = sqlx::query_as(
            "SELECT status, error FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal,
            (
                "failed".to_string(),
                Some("journey.segment_unavailable".to_string())
            )
        );
        let task: (String, Option<String>) = sqlx::query_as(
            "SELECT status, last_error FROM ops.tasks \
             WHERE kind = 'journey.signal' AND dedupe_key = $1",
        )
        .bind(format!("journey.signal:{signal_id}"))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            task,
            (
                "dead".to_string(),
                Some("journey.segment_unavailable".to_string())
            )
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
async fn event_waiter_batch_settles_other_matches_after_one_fails() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let failing = store::create_journey(
            &db.pool,
            "dur004 batch fail",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_until_event", "event": "dur004_batch_match", "timeout": "P1D"},
                    {"id": "next_wait", "type": "wait_duration", "duration": "PT1S",
                     "quiet_hours": {"start": "not-a-time", "end": "not-a-time", "timezone": "UTC"}},
                    {"id": "end", "type": "end", "outcome": "completed"},
                    {"id": "timeout_end", "type": "end", "outcome": "completed"}
                ],
                "edges": [
                    {"from": "wait", "to": "next_wait", "label": "matched"},
                    {"from": "next_wait", "to": "end", "label": "next"},
                    {"from": "wait", "to": "timeout_end", "label": "timeout"}
                ]
            }),
            None,
        )
        .await?;
        let succeeding = store::create_journey(
            &db.pool,
            "dur004 batch ok",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "wait",
                "nodes": [
                    {"id": "wait", "type": "wait_until_event", "event": "dur004_batch_match", "timeout": "P1D"},
                    {"id": "end", "type": "end", "outcome": "completed"},
                    {"id": "timeout_end", "type": "end", "outcome": "completed"}
                ],
                "edges": [
                    {"from": "wait", "to": "end", "label": "matched"},
                    {"from": "wait", "to": "timeout_end", "label": "timeout"}
                ]
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, failing.journey_id, failing.version).await?;
        store::activate_journey(&db.pool, succeeding.journey_id, succeeding.version).await?;
        let failing_run = seed_waiter(
            &db.pool,
            failing.journey_id,
            failing.version,
            "usr_dur004_batch",
            "wait",
            "event",
            Some("dur004_batch_match"),
            Some(Utc::now() + chrono::Duration::hours(1)),
        )
        .await?;
        let succeeding_run = seed_waiter(
            &db.pool,
            succeeding.journey_id,
            succeeding.version,
            "usr_dur004_batch",
            "wait",
            "event",
            Some("dur004_batch_match"),
            Some(Utc::now() + chrono::Duration::hours(1)),
        )
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_waiters SET created_at = clock_timestamp() - interval '1 minute' \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(failing_run)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_waiters SET created_at = clock_timestamp() \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(succeeding_run)
        .execute(&db.pool)
        .await?;
        let (signal_id, event_id) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-batch-match-1",
            Some("dur004_batch_match"),
            "usr_dur004_batch",
            json!({}),
        )
        .await?;

        durable_tick(&db.pool).await?;

        let signal: (String, Option<String>) = sqlx::query_as(
            "SELECT status, error FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal,
            ("pending".to_string(), Some("journey.processing_failed".to_string())),
            "one failed match must still fail the signal transiently"
        );
        let failing_waiter: (String, Option<String>, Option<Uuid>) = sqlx::query_as(
            "SELECT status, fired_reason, fired_by_event_id FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(failing_run)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            failing_waiter,
            ("fired".to_string(), Some("event".to_string()), event_id)
        );
        let succeeding_waiter: (String, Option<String>, Option<Uuid>, Option<Uuid>) =
            sqlx::query_as(
                "SELECT status, fired_reason, fired_by_event_id, lease_id \
                 FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
            )
            .bind(succeeding_run)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(
            succeeding_waiter,
            ("fired".to_string(), Some("event".to_string()), event_id, None),
            "remaining matched waiter must be fired and settled after an earlier waiter fails"
        );
        let succeeding_run_state: String = sqlx::query_scalar(
            "SELECT status FROM journeys.journey_runs WHERE run_id = $1",
        )
        .bind(succeeding_run)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(succeeding_run_state, "completed");
        for run_id in [failing_run, succeeding_run] {
            assert_eq!(
                task_status(
                    &db.pool,
                    "journey.timer",
                    &format!("journey.waiter:{run_id}:wait")
                )
                .await?,
                ("done".to_string(), 1, 1)
            );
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
async fn reclaim_dead_sweep_skips_locked_legacy_rows_and_next_sweep_settles() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let journey = store::create_journey(
            &db.pool,
            "dur004 reclaim lock order",
            "always",
            json!({
                "trigger": {"type": "api"},
                "entry_node_id": "end",
                "nodes": [{"id": "end", "type": "end", "outcome": "completed"}],
                "edges": []
            }),
            None,
        )
        .await?;
        store::activate_journey(&db.pool, journey.journey_id, journey.version).await?;
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-reclaim-lock-1",
            Some("dur004_reclaim_lock"),
            "usr_dur004_reclaim_sig",
            json!({}),
        )
        .await?;
        let run_id = seed_waiter(
            &db.pool,
            journey.journey_id,
            journey.version,
            "usr_dur004_reclaim_wait",
            "wait",
            "duration",
            None,
            Some(Utc::now() - chrono::Duration::seconds(1)),
        )
        .await?;
        let runtime = RuntimeConfig {
            default_max_attempts: 1,
            ..RuntimeConfig::default()
        };
        let adapter = JourneyRuntimeAdapter::new(adapter_config(runtime, 10))?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        assert_eq!(adapter.claim_signals(&db.pool).await?.len(), 1);
        assert_eq!(adapter.claim_due_waiters(&db.pool).await?.len(), 1);
        sqlx::query(
            "UPDATE ops.tasks SET lease_until = now() - interval '1 second' \
             WHERE kind IN ('journey.signal', 'journey.timer')",
        )
        .execute(&db.pool)
        .await?;

        let mut holder = db.pool.begin().await?;
        sqlx::query(
            "SELECT signal_id FROM journeys.journey_signals WHERE signal_id = $1 FOR UPDATE",
        )
        .bind(signal_id)
        .execute(&mut *holder)
        .await?;
        sqlx::query(
            "SELECT run_id FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait' FOR UPDATE",
        )
        .bind(run_id)
        .execute(&mut *holder)
        .await?;

        let reclaimed =
            match tokio::time::timeout(Duration::from_secs(2), adapter.reclaim_expired(&db.pool))
                .await
            {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => {
                    let _ = holder.rollback().await;
                    return Err(format!("reclaim failed: {error}").into());
                }
                Err(_) => {
                    let _ = holder.rollback().await;
                    return Err("reclaim waited on a locked legacy row".into());
                }
            };
        assert_eq!(reclaimed.dead, 2);
        let dead: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.tasks WHERE kind IN ('journey.signal', 'journey.timer') \
             AND status = 'dead'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(dead, 2);
        let locked_signal: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(locked_signal.0, "processing");
        assert!(locked_signal.1.is_some());
        let locked_waiter: (String, Option<Uuid>) = sqlx::query_as(
            "SELECT status, lease_id FROM journeys.journey_waiters \
             WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(locked_waiter.0, "claimed");
        assert!(locked_waiter.1.is_some());

        holder.rollback().await?;
        let next = adapter.reclaim_expired(&db.pool).await?;
        assert_eq!((next.requeued, next.dead), (0, 0));
        let signal: (String, Option<String>, Option<Uuid>, bool) = sqlx::query_as(
            "SELECT status, error, lease_id, processed_at IS NOT NULL \
             FROM journeys.journey_signals WHERE signal_id = $1",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            signal,
            (
                "failed".to_string(),
                Some("lease_expired".to_string()),
                None,
                true
            )
        );
        let waiter: (String, Option<Uuid>, bool) = sqlx::query_as(
            "SELECT status, lease_id, completed_at IS NOT NULL \
             FROM journeys.journey_waiters WHERE run_id = $1 AND node_id = 'wait'",
        )
        .bind(run_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(waiter, ("failed".to_string(), None, true));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn fail_signal_sanitizes_legacy_error_like_task_error() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let (signal_id, _) = seed_signal(
            &db.pool,
            "event",
            "event:dur004-long-error-1",
            Some("dur004_long_error"),
            "usr_dur004_long_error",
            json!({}),
        )
        .await?;
        let adapter = JourneyRuntimeAdapter::new(JourneyRuntimeConfig::default())?;
        adapter.bridge_legacy_rows(&db.pool).await?;
        let claimed = adapter.claim_signals(&db.pool).await?;
        assert_eq!(claimed.len(), 1);
        let lease = claimed[0].task.lease;
        let long_error = "x".repeat(MAX_ERROR_BYTES + 64);
        let outcome = adapter
            .fail_signal(
                &db.pool,
                &lease,
                signal_id,
                Failure::transient(long_error.clone()),
            )
            .await?;
        assert!(matches!(outcome, FailOutcome::Retried { .. }));
        let legacy_error: Option<String> =
            sqlx::query_scalar("SELECT error FROM journeys.journey_signals WHERE signal_id = $1")
                .bind(signal_id)
                .fetch_one(&db.pool)
                .await?;
        let task_error: Option<String> = sqlx::query_scalar(
            "SELECT last_error FROM ops.tasks WHERE kind = 'journey.signal' \
             AND dedupe_key = 'journey.signal:' || $1::text",
        )
        .bind(signal_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            legacy_error.as_deref().map(str::len),
            Some(MAX_ERROR_BYTES),
            "legacy signal error must be bounded like the task error"
        );
        assert_eq!(legacy_error, task_error);
        assert_eq!(
            legacy_error.as_deref(),
            Some(long_error[..MAX_ERROR_BYTES].to_string().as_str())
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

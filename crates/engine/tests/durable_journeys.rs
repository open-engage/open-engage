#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! DUR-004 journey runtime adapter integration tests on disposable PostgreSQL 18.

use std::time::Duration;

use chrono::{DateTime, Utc};
use open_engage_contracts::Config;
use open_engage_engine::journeys::{self, JourneyRuntime};
use open_engage_storage::durable::{RuntimeConfig, RuntimeError};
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

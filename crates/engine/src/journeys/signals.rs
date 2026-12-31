use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::segments::evaluate_profile;
use crate::Result;
use open_engage_storage::journeys as store;

use super::decisions::*;
use super::scheduling::settle_waiter_task;
use super::transitions::*;

async fn process_claimed_event_waiter(
    pool: &PgPool,
    w: &store::Waiter,
    lease: Uuid,
    event_id: Option<Uuid>,
) -> Result<()> {
    let Some(run) = store::claim_waiting_run(pool, w.run_id, lease).await? else {
        let _ = store::release_waiter(pool, w.run_id, &w.node_id, lease).await;
        return Ok(());
    };
    if store::fire_waiter(pool, w.run_id, &w.node_id, lease, "event", event_id).await? {
        execute_run(pool, &run, lease, Some("matched".to_string())).await?;
    }
    Ok(())
}

pub(super) async fn process_event_signal(
    pool: &PgPool,
    signal: &store::Signal,
    lease: Uuid,
    durable: Option<&store::JourneyRuntimeAdapter>,
) -> Result<String> {
    // 1) Goals from the event.
    let _ = record_goals_for_event(pool, signal).await;
    // 2) Wait-until-event matches take precedence over exits.
    let mut matched_any = false;
    if let Some(ev) = &signal.event_type {
        match durable {
            None => {
                let waiters =
                    store::claim_waiters_for_event(pool, ev, &signal.user_id, lease, 50).await?;
                for w in waiters {
                    matched_any = true;
                    process_claimed_event_waiter(pool, &w, lease, signal.event_id).await?;
                }
            }
            Some(adapter) => {
                let waiters = adapter
                    .claim_event_waiters(pool, ev, &signal.user_id)
                    .await?;
                for claimed in waiters {
                    matched_any = true;
                    let w = &claimed.waiter;
                    let waiter_lease = claimed.task.lease.lease_id;
                    if process_claimed_event_waiter(pool, w, waiter_lease, signal.event_id)
                        .await
                        .is_err()
                    {
                        tracing::warn!(
                            task_id = claimed.task.lease.task_id,
                            "journey event waiter processing failed"
                        );
                    }
                    settle_waiter_task(pool, adapter, &claimed.task.lease, w.run_id, &w.node_id)
                        .await?;
                }
            }
        }
    }
    // 3) Exit conditions for runs still waiting for this user.
    let waiting = store::list_waiting_runs_for_user(pool, &signal.user_id, 200).await?;
    for run in &waiting {
        let _ = exit_waiting_run(pool, run, lease).await;
    }
    // 4) Event-trigger fan-out.
    let mut blocked = false;
    let active = store::list_active_journeys(pool).await?;
    for journey in &active {
        let trig = journey
            .definition
            .get("trigger")
            .cloned()
            .unwrap_or(Value::Null);
        if trig.get("type").and_then(Value::as_str) == Some("event")
            && trig.get("event").and_then(Value::as_str) == signal.event_type.as_deref()
        {
            if let Some(rule) = journey
                .definition
                .get("entry_conditions")
                .filter(|v| !v.is_null())
            {
                if !evaluate_profile(pool, &signal.user_id, rule).await? {
                    continue;
                }
            }
            let extra = serde_json::json!({"trigger_event_id": signal.event_id});
            match try_create_run(pool, journey, &signal.user_id, "event", extra).await? {
                Some(_) => {}
                None => blocked = true,
            }
        }
    }
    let _ = matched_any;
    Ok(if blocked {
        "failed:reentry_blocked".to_string()
    } else {
        "processed".to_string()
    })
}

pub(super) async fn process_segment_signal(
    pool: &PgPool,
    signal: &store::Signal,
    enter: bool,
) -> Result<String> {
    if !enter {
        return Ok("processed".to_string());
    }
    let segment_id = signal
        .payload
        .get("segment_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let active = store::list_active_journeys(pool).await?;
    let mut blocked = false;
    for journey in &active {
        let trig = journey
            .definition
            .get("trigger")
            .cloned()
            .unwrap_or(Value::Null);
        if trig.get("type").and_then(Value::as_str) == Some("segment_enter")
            && trig.get("segment_id").and_then(Value::as_str) == Some(segment_id)
        {
            if let Some(rule) = journey
                .definition
                .get("entry_conditions")
                .filter(|v| !v.is_null())
            {
                if !evaluate_profile(pool, &signal.user_id, rule).await? {
                    continue;
                }
            }
            match try_create_run(
                pool,
                journey,
                &signal.user_id,
                "segment_enter",
                serde_json::json!({}),
            )
            .await?
            {
                Some(_) => {}
                None => blocked = true,
            }
        }
    }
    Ok(if blocked {
        "failed:reentry_blocked".to_string()
    } else {
        "processed".to_string()
    })
}

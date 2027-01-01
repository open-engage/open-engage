use open_engage_contracts::Config;
use open_engage_storage::durable::{Failure, Lease, RuntimeError};
use open_engage_storage::journeys::{self as store, JourneyRuntimeAdapter, JourneyRuntimeConfig};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{EngineError, Result};

use super::decisions::*;
use super::signals::*;
use super::transitions::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JourneyRuntime {
    Legacy,
    Durable,
    Workflow,
}

/// One worker pass: signals, due waiters, running runs, exit scan.
pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    tick_with_mode(pool, cfg, JourneyRuntime::Legacy).await
}

pub async fn tick_with_mode(pool: &PgPool, _cfg: &Config, runtime: JourneyRuntime) -> Result<()> {
    tick_with_mode_batch(pool, _cfg, runtime, 100).await
}

pub async fn tick_with_mode_batch(
    pool: &PgPool,
    _cfg: &Config,
    runtime: JourneyRuntime,
    batch: usize,
) -> Result<()> {
    // 0) Materialize due cron occurrences for scheduled journeys.
    if let Err(error) = materialize_scheduled(pool).await {
        tracing::warn!(%error, "scheduled journey materialization failed");
    }
    match runtime {
        JourneyRuntime::Legacy => tick_legacy(pool, batch).await?,
        JourneyRuntime::Durable => tick_durable(pool, batch).await?,
        JourneyRuntime::Workflow => {
            let _ = super::workflow_runtime::tick(pool).await?;
        }
    }
    Ok(())
}

async fn tick_legacy(pool: &PgPool, batch: usize) -> Result<()> {
    let batch = batch.max(1) as i64;
    // 1) Signals (event waits/exits/triggers, segment enters).
    let lease = Uuid::now_v7();
    let signals = store::claim_signals(pool, lease, batch).await?;
    for signal in &signals {
        let outcome = match signal.signal_type.as_str() {
            "event" => process_event_signal(pool, signal, lease, None).await,
            "segment_enter" => process_segment_signal(pool, signal, true).await,
            "segment_exit" | "api_trigger" => Ok("processed".to_string()),
            "scheduled" => process_scheduled_signal(pool, signal, lease).await,
            _ => Ok("processed".to_string()),
        };
        match outcome {
            Ok(status) if status == "processed" => {
                let _ =
                    store::complete_signal(pool, signal.signal_id, lease, "processed", None).await;
            }
            Ok(status) => {
                let err = status.strip_prefix("failed:").unwrap_or("reentry_blocked");
                let _ = store::complete_signal(pool, signal.signal_id, lease, "failed", Some(err))
                    .await;
            }
            Err(e) => {
                let _ = store::complete_signal(
                    pool,
                    signal.signal_id,
                    lease,
                    "failed",
                    Some(&e.to_string()),
                )
                .await;
            }
        }
    }

    // 2) Due waiters (duration timers + event-wait timeouts).
    let due = store::claim_due_waiters(pool, lease, batch).await?;
    for w in &due {
        advance_due_waiter(pool, w, lease).await?;
    }
    run_running_and_sweep(pool, lease, batch).await
}

async fn tick_durable(pool: &PgPool, batch: usize) -> Result<()> {
    let claim_batch = batch.max(1);
    let config = JourneyRuntimeConfig {
        runtime: open_engage_storage::durable::RuntimeConfig {
            max_batch: claim_batch,
            ..open_engage_storage::durable::RuntimeConfig::default()
        },
        claim_batch,
        ..JourneyRuntimeConfig::default()
    };
    let adapter = JourneyRuntimeAdapter::new(config)?;
    adapter.reclaim_expired(pool).await?;
    adapter.bridge_legacy_rows(pool).await?;

    // 1) Signals claimed through durable tasks.
    let signals = adapter.claim_signals(pool).await?;
    for claimed in &signals {
        let signal = &claimed.signal;
        let lease = claimed.task.lease.lease_id;
        let outcome = match signal.signal_type.as_str() {
            "event" => process_event_signal(pool, signal, lease, Some(&adapter)).await,
            "segment_enter" => process_segment_signal(pool, signal, true).await,
            "segment_exit" | "api_trigger" => Ok("processed".to_string()),
            "scheduled" => process_scheduled_signal(pool, signal, lease).await,
            _ => Ok("processed".to_string()),
        };
        match outcome {
            Ok(status) if status == "processed" => {
                settle_signal_task(
                    pool,
                    &adapter,
                    &claimed.task.lease,
                    signal.signal_id,
                    "processed",
                    None,
                )
                .await?;
            }
            Ok(status) => {
                let err = status.strip_prefix("failed:").unwrap_or("reentry_blocked");
                settle_signal_task(
                    pool,
                    &adapter,
                    &claimed.task.lease,
                    signal.signal_id,
                    "failed",
                    Some(err),
                )
                .await?;
            }
            Err(error) => {
                let permanent = matches!(
                    &error,
                    EngineError::Conflict(message)
                        if message.starts_with("segment_failed")
                            || message.starts_with("segment_missing")
                );
                let failure = if permanent {
                    Failure::permanent("journey.segment_unavailable")
                } else {
                    Failure::transient("journey.processing_failed")
                };
                tracing::warn!(
                    task_id = claimed.task.lease.task_id,
                    permanent,
                    "journey signal processing failed"
                );
                match adapter
                    .fail_signal(pool, &claimed.task.lease, signal.signal_id, failure)
                    .await
                {
                    Ok(_) | Err(RuntimeError::StaleLease { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }

    // 2) Due waiters claimed through timer tasks.
    let due = adapter.claim_due_waiters(pool).await?;
    for claimed in &due {
        let w = &claimed.waiter;
        let lease = claimed.task.lease.lease_id;
        if advance_due_waiter(pool, w, lease).await.is_err() {
            tracing::warn!(
                task_id = claimed.task.lease.task_id,
                "journey due waiter processing failed"
            );
        }
        settle_waiter_task(pool, &adapter, &claimed.task.lease, w.run_id, &w.node_id).await?;
    }
    let lease = Uuid::now_v7();
    run_running_and_sweep(pool, lease, i64::try_from(claim_batch).unwrap_or(i64::MAX)).await
}

async fn settle_signal_task(
    pool: &PgPool,
    adapter: &JourneyRuntimeAdapter,
    lease: &Lease,
    signal_id: Uuid,
    status: &str,
    error: Option<&str>,
) -> Result<()> {
    match adapter
        .settle_signal(pool, lease, signal_id, status, error)
        .await
    {
        Ok(_) => Ok(()),
        Err(RuntimeError::StaleLease { task_id }) => {
            tracing::warn!(task_id, "journey signal settlement fenced");
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn settle_waiter_task(
    pool: &PgPool,
    adapter: &JourneyRuntimeAdapter,
    lease: &Lease,
    run_id: Uuid,
    node_id: &str,
) -> Result<()> {
    match adapter.settle_waiter(pool, lease, run_id, node_id).await {
        Ok(_) => Ok(()),
        Err(RuntimeError::StaleLease { task_id }) => {
            tracing::warn!(task_id, "journey waiter settlement fenced");
            match adapter
                .fail_waiter(
                    pool,
                    lease,
                    run_id,
                    node_id,
                    Failure::transient("journey.processing_failed"),
                )
                .await
            {
                Ok(_) | Err(RuntimeError::StaleLease { .. }) => Ok(()),
                Err(error) => Err(error.into()),
            }
        }
        Err(error) => Err(error.into()),
    }
}

async fn advance_due_waiter(pool: &PgPool, w: &store::Waiter, lease: Uuid) -> Result<()> {
    if let Some(due_at) = w.due_at {
        if due_at > store::now(pool).await? {
            let _ = store::release_waiter(pool, w.run_id, &w.node_id, lease).await;
            return Ok(());
        }
    }
    let run = match store::claim_waiting_run(pool, w.run_id, lease).await {
        Ok(Some(r)) => r,
        _ => {
            let _ = store::release_waiter(pool, w.run_id, &w.node_id, lease).await;
            return Ok(());
        }
    };
    // Exit conditions are evaluated while waiting: a due timer whose
    // exit condition now holds exits instead of advancing.
    let journey = store::get_journey_version(pool, run.journey_id, run.journey_version).await?;
    let should_exit = match &journey {
        Some(j) => exit_condition_met(pool, &j.definition, &run.user_id).await?,
        None => false,
    };
    if should_exit {
        let _ = store::cancel_waiter(pool, w.run_id, &w.node_id, "exit").await;
        let _ = store::set_run_state(
            pool,
            run.run_id,
            Some(lease),
            "exited",
            run.current_node_id.as_deref(),
            None,
            Some("exit_condition"),
        )
        .await?;
        return Ok(());
    }
    // Resume eligibility: erased profiles never advance, and a wake that
    // lands inside quiet hours is deferred to the next allowed time
    // instead of firing (durable waiter due time).
    let erased = open_engage_storage::identity::profile_is_erased(pool, &run.user_id).await?;
    if erased {
        let _ = store::cancel_waiter(pool, w.run_id, &w.node_id, "user_erased").await;
        let _ = store::set_run_state(
            pool,
            run.run_id,
            Some(lease),
            "exited",
            run.current_node_id.as_deref(),
            None,
            Some("user_erased"),
        )
        .await?;
        return Ok(());
    }
    if let Some(j) = &journey {
        let node = j
            .definition
            .get("nodes")
            .and_then(Value::as_array)
            .and_then(|nodes| {
                nodes
                    .iter()
                    .find(|n| n.get("id").and_then(Value::as_str) == Some(w.node_id.as_str()))
            });
        let now = chrono::Utc::now();
        let adjusted = quiet_adjusted_due(pool, &j.definition, node, &run.user_id, now).await?;
        if adjusted > now + chrono::Duration::seconds(30) {
            if store::reschedule_waiter(pool, w.run_id, &w.node_id, lease, adjusted).await? {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "waiting",
                    run.current_node_id.as_deref(),
                    None,
                    None,
                )
                .await?;
            }
            return Ok(());
        }
    }
    let reason = if w.wait_type == "event" {
        "timeout"
    } else {
        "timer"
    };
    let label = if w.wait_type == "event" {
        "timeout"
    } else {
        "next"
    };
    if store::fire_waiter(pool, w.run_id, &w.node_id, lease, reason, None).await? {
        execute_run(pool, &run, lease, Some(label.to_string())).await?;
    }
    Ok(())
}

async fn run_running_and_sweep(pool: &PgPool, lease: Uuid, batch: i64) -> Result<()> {
    // 3) Running runs (fresh triggers and resumed runs).
    let running = store::claim_running_runs(pool, lease, batch).await?;
    for run in &running {
        if let Err(error) = execute_run(pool, run, lease, None).await {
            tracing::warn!(run_id=%run.run_id, %error,"journey execution failed");
        }
    }

    // 4) Exit-while-waiting scan for remaining waiting runs.
    let waiting = store::next_waiting_runs_page(pool, batch).await?;
    for run in &waiting {
        let _ = exit_waiting_run(pool, run, lease).await;
    }
    Ok(())
}

async fn process_scheduled_signal(
    pool: &PgPool,
    signal: &store::Signal,
    lease: Uuid,
) -> Result<String> {
    // Scheduled signals carry {journey_id, segment_id} in payload.
    let journey_id = signal
        .payload
        .get("journey_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Uuid>().ok());
    let segment_id = signal
        .payload
        .get("segment_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Uuid>().ok());
    let (Some(jid), Some(sid)) = (journey_id, segment_id) else {
        return Ok("processed".into());
    };
    let journey = match store::get_active_journey(pool, jid).await? {
        Some(j) => j,
        None => return Ok("processed".into()),
    };
    let entry = journey
        .definition
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    match store::ensure_scheduled_snapshot(pool, signal.signal_id, sid).await {
        Ok(()) => {}
        Err(open_engage_storage::StorageError::Conflict(message))
            if message.starts_with("segment_pending") =>
        {
            // Leave the occurrence pending with visible reason; the next
            // worker tick retries once the audience becomes ready. No empty
            // or partial fanout snapshot was committed.
            let _ =
                store::defer_scheduled_signal(pool, signal.signal_id, lease, "audience_pending")
                    .await?;
            return Ok("processed".into());
        }
        Err(open_engage_storage::StorageError::Conflict(message))
            if message.starts_with("segment_failed") || message.starts_with("segment_missing") =>
        {
            return Err(crate::EngineError::Conflict(message));
        }
        Err(error) => return Err(error.into()),
    }
    loop {
        let page = store::scheduled_fanout_page(pool, signal.signal_id, 50).await?;
        if page.is_empty() {
            break;
        }
        for (_ordinal, user_id) in page {
            let context = serde_json::json!({
                "trigger_type": "scheduled",
                "signal_id": signal.signal_id.to_string(),
            });
            // Same advisory lock, re-entry policy and frequency cap as
            // interactive entry; blocked members consume their fan-out slot
            // without creating a run.
            store::create_scheduled_run_limited(
                pool,
                signal.signal_id,
                journey.journey_id,
                journey.version,
                &user_id,
                0,
                &entry,
                context,
                &journey.reentry_policy,
                frequency_cap(&journey.definition),
            )
            .await?;
        }
    }
    Ok("processed".into())
}

// ---------------------------------------------------------------------------
// Scheduled (cron) trigger materialization
// ---------------------------------------------------------------------------

fn expand_cron_field(field: &str, min: i64, max: i64) -> Option<Vec<i64>> {
    let mut values = Vec::new();
    for part in field.split(',') {
        let (base, step) = match part.split_once('/') {
            Some((base, step)) => (base, step.parse::<i64>().ok()?),
            None => (part, 1),
        };
        if step < 1 {
            return None;
        }
        let (lo, hi) = if base == "*" {
            (min, max)
        } else if let Some((a, b)) = base.split_once('-') {
            (a.parse().ok()?, b.parse().ok()?)
        } else {
            (base.parse().ok()?, base.parse().ok()?)
        };
        if lo < min || hi > max || lo > hi {
            return None;
        }
        let mut value = lo;
        while value <= hi {
            values.push(value);
            value += step;
        }
    }
    values.sort_unstable();
    values.dedup();
    Some(values)
}

/// Most recent cron occurrence at or before now in the trigger timezone.
async fn previous_cron_occurrence(
    pool: &PgPool,
    cron: &str,
    timezone: &str,
) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
    use chrono::Datelike;
    let fields: Vec<&str> = cron.split_whitespace().collect();
    if fields.len() != 5 {
        return Ok(None);
    }
    let minutes = expand_cron_field(fields[0], 0, 59)
        .ok_or_else(|| crate::EngineError::InvalidInput("invalid cron minute field".to_string()))?;
    let hours = expand_cron_field(fields[1], 0, 23)
        .ok_or_else(|| crate::EngineError::InvalidInput("invalid cron hour field".to_string()))?;
    let doms = expand_cron_field(fields[2], 1, 31).ok_or_else(|| {
        crate::EngineError::InvalidInput("invalid cron day-of-month field".to_string())
    })?;
    let months = expand_cron_field(fields[3], 1, 12)
        .ok_or_else(|| crate::EngineError::InvalidInput("invalid cron month field".to_string()))?;
    let mut dows = expand_cron_field(fields[4], 0, 7).ok_or_else(|| {
        crate::EngineError::InvalidInput("invalid cron day-of-week field".to_string())
    })?;
    for dow in &mut dows {
        if *dow == 7 {
            *dow = 0;
        }
    }
    let dom_restricted = fields[2] != "*";
    let dow_restricted = fields[4] != "*";
    let local_now = open_engage_storage::journeys::local_now(pool, timezone).await?;
    // Day-wise lookback (covers yearly schedules); time-of-day candidates are
    // enumerated latest-first so the first match is the previous occurrence.
    for offset in 0..=370_i64 {
        let date = local_now.date() - chrono::Duration::days(offset);
        if !months.contains(&(date.month() as i64)) {
            continue;
        }
        let dom_match = doms.contains(&(date.day() as i64));
        let dow_match = dows.contains(&(date.weekday().num_days_from_sunday() as i64));
        let day_ok = if dom_restricted && dow_restricted {
            dom_match || dow_match
        } else {
            dom_match && dow_match
        };
        if !day_ok {
            continue;
        }
        for hour in hours.iter().rev() {
            for minute in minutes.iter().rev() {
                let candidate = date
                    .and_hms_opt(*hour as u32, *minute as u32, 0)
                    .ok_or_else(|| {
                        crate::EngineError::InvalidInput("invalid cron candidate".to_string())
                    })?;
                if offset == 0 && candidate > local_now {
                    continue;
                }
                let occurrence =
                    open_engage_storage::journeys::local_to_utc(pool, candidate, timezone).await?;
                return Ok(Some(occurrence));
            }
        }
    }
    Ok(None)
}

async fn materialize_scheduled(pool: &PgPool) -> Result<()> {
    let journeys = store::list_journeys(pool, Some("active"), 0, 100).await?;
    for journey in &journeys {
        let trigger = journey.definition.get("trigger");
        let is_scheduled =
            trigger.and_then(|t| t.get("type")).and_then(Value::as_str) == Some("scheduled");
        if !is_scheduled {
            continue;
        }
        let (Some(cron), Some(timezone), Some(segment_id)) = (
            trigger.and_then(|t| t.get("cron")).and_then(Value::as_str),
            trigger
                .and_then(|t| t.get("timezone"))
                .and_then(Value::as_str)
                .filter(|z| !z.is_empty()),
            trigger
                .and_then(|t| t.get("segment_id"))
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<Uuid>().ok()),
        ) else {
            continue;
        };
        if let Some(occurrence) = previous_cron_occurrence(pool, cron, timezone).await? {
            store::insert_scheduled_signal(
                pool,
                journey.journey_id,
                journey.version,
                segment_id,
                occurrence,
            )
            .await?;
        }
    }
    Ok(())
}

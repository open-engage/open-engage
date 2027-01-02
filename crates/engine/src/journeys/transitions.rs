use chrono::Utc;
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::segments::{evaluate_profile, parse_duration_secs};
use crate::{EngineError, Result};
use open_engage_storage::journeys as store;

use super::decisions::*;

/// Quiet-hours configuration for a wait: node-level `quiet_hours` wins over
/// the trigger-level window. Returns (tz, start, end) when configured.
pub(super) fn wait_quiet_hours<'a>(
    def: &'a Value,
    node: Option<&'a Value>,
) -> Option<(String, String, String)> {
    let quiet = node
        .and_then(|n| n.get("quiet_hours"))
        .filter(|v| v.is_object())
        .or_else(|| {
            def.get("trigger")
                .and_then(|t| t.get("quiet_hours"))
                .filter(|v| v.is_object())
        })?;
    let start = quiet.get("start").and_then(Value::as_str)?.to_string();
    let end = quiet.get("end").and_then(Value::as_str)?.to_string();
    if start.is_empty() || end.is_empty() {
        return None;
    }
    let tz = quiet
        .get("timezone")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    Some((tz, start, end))
}

/// Move a wake time out of quiet hours (DST-aware via the Postgres timezone
/// database) so waits resume at the next allowed local time. Invalid profile
/// timezones fall back to UTC, mirroring the delivery policy gate.
pub(super) async fn quiet_adjusted_due(
    pool: &PgPool,
    def: &Value,
    node: Option<&Value>,
    user_id: &str,
    due: chrono::DateTime<Utc>,
) -> Result<chrono::DateTime<Utc>> {
    let mut tx = pool.begin().await?;
    let adjusted = quiet_adjusted_due_conn(&mut tx, def, node, user_id, due).await?;
    tx.commit().await?;
    Ok(adjusted)
}

/// Same quiet-hours adjustment pinned to the caller's connection/transaction.
pub(super) async fn quiet_adjusted_due_conn(
    conn: &mut PgConnection,
    def: &Value,
    node: Option<&Value>,
    user_id: &str,
    due: chrono::DateTime<Utc>,
) -> Result<chrono::DateTime<Utc>> {
    let Some((mut tz, start, end)) = wait_quiet_hours(def, node) else {
        return Ok(due);
    };
    if tz.is_empty() || tz == "profile" {
        tz = open_engage_storage::identity::profile_timezone(&mut *conn, user_id)
            .await
            .ok()
            .flatten()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "UTC".to_string());
    }
    let first =
        open_engage_storage::delivery::quiet_hours_next_at(&mut *conn, &tz, &start, &end, due)
            .await;
    let (in_quiet, next_allowed) = match first {
        Ok(result) => result,
        Err(_) => {
            open_engage_storage::delivery::quiet_hours_next_at(&mut *conn, "UTC", &start, &end, due)
                .await?
        }
    };
    Ok(if in_quiet {
        next_allowed.unwrap_or(due).max(due)
    } else {
        due
    })
}

/// Executes a run from its current node (or via `via_label` from the node it
/// was waiting on) until it waits or terminates. `lease` fences run updates.
pub(super) async fn execute_run(
    pool: &PgPool,
    run: &store::JourneyRun,
    lease: Uuid,
    via_label: Option<String>,
) -> Result<()> {
    let journey =
        match store::get_journey_version(pool, run.journey_id, run.journey_version).await? {
            Some(j) => j,
            None => return Ok(()),
        };
    let def = journey.definition.clone();
    let mut context = run.context.clone();
    let mut current = run.current_node_id.clone().unwrap_or_default();

    // Entry conditions evaluated once per run.
    if context.get("entry_checked").is_none() {
        context["entry_checked"] = Value::Bool(true);
        if let Some(rule) = def.get("entry_conditions").filter(|v| !v.is_null()) {
            if !evaluate_profile(pool, &run.user_id, rule).await? {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "exited",
                    Some(&current),
                    Some(context),
                    Some("entry_condition"),
                )
                .await?;
                return Ok(());
            }
        }
    }

    if let Some(label) = via_label {
        match next_node(&def, &current, &label) {
            Some(next) => current = next,
            None => {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "failed",
                    Some(&current),
                    Some(context),
                    Some("error"),
                )
                .await?;
                return Ok(());
            }
        }
    }

    let max_steps = 64usize;
    for _ in 0..max_steps {
        let node = match node_by_id(&def, &current) {
            Some(n) => n.clone(),
            None => {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "failed",
                    Some(&current),
                    Some(context),
                    Some("error"),
                )
                .await?;
                return Ok(());
            }
        };
        let ty = node
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        match ty.as_str() {
            "wait_duration" => {
                let secs = node
                    .get("duration")
                    .and_then(Value::as_str)
                    .and_then(parse_duration_secs)
                    .unwrap_or(0);
                let due = quiet_adjusted_due(
                    pool,
                    &def,
                    Some(&node),
                    &run.user_id,
                    Utc::now() + chrono::Duration::seconds(secs),
                )
                .await?;
                store::insert_waiter(
                    pool,
                    run.run_id,
                    &current,
                    run.journey_id,
                    &run.user_id,
                    "duration",
                    None,
                    Some(due),
                )
                .await?;
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "waiting",
                    Some(&current),
                    Some(context),
                    None,
                )
                .await?;
                return Ok(());
            }
            "wait_until_event" => {
                let ev = node
                    .get("event")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let due = match node
                    .get("timeout")
                    .and_then(Value::as_str)
                    .and_then(parse_duration_secs)
                {
                    Some(secs) => Some(
                        quiet_adjusted_due(
                            pool,
                            &def,
                            Some(&node),
                            &run.user_id,
                            Utc::now() + chrono::Duration::seconds(secs),
                        )
                        .await?,
                    ),
                    None => None,
                };
                store::insert_waiter(
                    pool,
                    run.run_id,
                    &current,
                    run.journey_id,
                    &run.user_id,
                    "event",
                    Some(&ev),
                    due,
                )
                .await?;
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "waiting",
                    Some(&current),
                    Some(context),
                    None,
                )
                .await?;
                return Ok(());
            }
            "condition" => {
                let matched = match node.get("rule") {
                    Some(rule) => evaluate_profile(pool, &run.user_id, rule).await?,
                    None => false,
                };
                let label = if matched { "true" } else { "false" };
                context[&current] = Value::String(label.to_string());
                current = match next_node(&def, &current, label) {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "ab_split" => {
                let variants: Vec<(String, i64)> = node
                    .get("variants")
                    .and_then(Value::as_array)
                    .map(|vs| {
                        vs.iter()
                            .map(|v| {
                                (
                                    v.get("key")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                    v.get("weight").and_then(Value::as_i64).unwrap_or(0),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let chosen = ab_variant(run.journey_id, run.run_id, &current, &variants);
                context[&current] = Value::String(chosen.clone());
                current = match next_node(&def, &current, &chosen) {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "send_email" | "send_sms" | "send_push" | "send_in_app" => {
                use open_engage_domain::ChannelKind;
                let channel = match ty.as_str() {
                    "send_email" => ChannelKind::Email,
                    "send_sms" => ChannelKind::Sms,
                    "send_push" => ChannelKind::Push,
                    _ => ChannelKind::InApp,
                };
                let provider = node
                    .get("provider_key")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .unwrap_or("route")
                    .to_string();
                let connection_id = node
                    .get("connection_id")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<Uuid>().ok());
                let template_id = node
                    .get("template_id")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<Uuid>().ok());
                let (message_id, idem) = crate::delivery::journey_message_id(
                    &run.run_id.to_string(),
                    &current,
                    i64::from(run.journey_version),
                );
                let mut metadata = serde_json::Map::new();
                if let Some(quiet) = def
                    .get("trigger")
                    .and_then(|t| t.get("quiet_hours"))
                    .filter(|v| v.is_object())
                {
                    metadata.insert("quiet_hours".into(), quiet.clone());
                }
                let row = open_engage_storage::delivery::NewLedger {
                    message_id: message_id.clone(),
                    user_id: run.user_id.clone(),
                    channel: channel.as_str().to_string(),
                    origin: "journey".into(),
                    idempotency_key: idem,
                    journey_id: Some(run.journey_id),
                    run_id: Some(run.run_id),
                    node_id: Some(current.clone()),
                    journey_version: Some(run.journey_version),
                    template_id,
                    recipient_hash: None,
                    provider,
                    metadata: Value::Object(metadata),
                };
                let mut tx = pool.begin().await.map_err(EngineError::from)?;
                open_engage_storage::delivery::insert_ledger_with_routing(
                    &mut tx,
                    &row,
                    connection_id,
                    connection_id.is_none(),
                )
                .await?;
                let mut job_payload = serde_json::json!({ "message_id": message_id });
                if let Some(trace_context) = crate::delivery::current_trace_metadata() {
                    job_payload["trace_context"] = trace_context;
                }
                open_engage_storage::delivery::insert_job(
                    &mut tx,
                    "delivery.send",
                    &job_payload,
                    Some(&message_id),
                    5,
                    None,
                )
                .await?;
                tx.commit().await.map_err(EngineError::from)?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "webhook" => {
                let destination = node["destination_id"]
                    .as_str()
                    .and_then(|s| s.parse::<Uuid>().ok());
                let mut body = node
                    .get("payload")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let vars = serde_json::json!({"user_id":run.user_id,"journey_id":run.journey_id,
                    "run_id":run.run_id,"node_id":current,"context":context});
                let sent = match destination {
                    Some(id)
                        if body.is_object()
                            && render_webhook(&mut body, &vars, &mut 32_768).is_ok()
                            && body.to_string().len() <= 32_768 =>
                    {
                        match store::enqueue_webhook_node(pool, run, lease, &current, id, body)
                            .await
                        {
                            Ok(()) => true,
                            Err(open_engage_storage::StorageError::NotFound(_)) => false,
                            Err(e) => return Err(EngineError::Storage(e)),
                        }
                    }
                    _ => false,
                };
                if !sent {
                    store::set_run_state(
                        pool,
                        run.run_id,
                        Some(lease),
                        "failed",
                        Some(&current),
                        Some(context),
                        Some("webhook_error"),
                    )
                    .await?;
                    return Ok(());
                }
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "partner_sync" => {
                let flow_id = node
                    .get("flow_id")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<Uuid>().ok());
                let op = node.get("op").and_then(Value::as_str).unwrap_or("add");
                let on_missing_flow =
                    if node.get("on_error").and_then(Value::as_str) == Some("fail") {
                        "fail"
                    } else {
                        "continue"
                    };
                let fail_reason = match flow_id {
                    Some(id) => match open_engage_storage::delivery::enqueue_partner_sync_for_run(
                        pool,
                        run.run_id,
                        lease,
                        run.journey_id,
                        &run.user_id,
                        &current,
                        id,
                        op,
                        on_missing_flow,
                    )
                    .await
                    {
                        Ok(Some(delivery_id)) => {
                            context["last_partner_sync"] = serde_json::json!({
                                "node_id": current,
                                "flow_id": id.to_string(),
                                "op": op,
                                "outcome": "queued",
                                "delivery_id": delivery_id.to_string()
                            });
                            None
                        }
                        Ok(None) => {
                            context["last_partner_sync"] = serde_json::json!({
                                "node_id": current,
                                "flow_id": id.to_string(),
                                "op": op,
                                "outcome": "skipped",
                                "reason": "flow_not_active_connected_or_tested"
                            });
                            None
                        }
                        Err(open_engage_storage::StorageError::NotFound(_)) => {
                            Some("partner_sync_flow_inactive")
                        }
                        Err(e) => return Err(EngineError::Storage(e)),
                    },
                    None => Some("partner_sync_error"),
                };
                if let Some(reason) = fail_reason {
                    store::set_run_state(
                        pool,
                        run.run_id,
                        Some(lease),
                        "failed",
                        Some(&current),
                        Some(context),
                        Some(reason),
                    )
                    .await?;
                    return Ok(());
                }
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "update_attribute" => {
                let attrs = if let Some(obj) = node.get("attributes").and_then(Value::as_object) {
                    Value::Object(obj.clone())
                } else {
                    let key = node
                        .get("key")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let mut obj = serde_json::Map::new();
                    obj.insert(key, node.get("value").cloned().unwrap_or(Value::Null));
                    Value::Object(obj)
                };
                store::update_attribute(pool, &run.user_id, attrs).await?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "goal" => {
                let goal_key = node
                    .get("goal")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let ev_type = def.get("goals").and_then(Value::as_array).and_then(|gs| {
                    gs.iter().find_map(|g| {
                        if g.get("name").and_then(Value::as_str) == Some(goal_key.as_str()) {
                            g.get("event").and_then(Value::as_str).map(str::to_string)
                        } else {
                            None
                        }
                    })
                });
                let at = store::now(pool).await?;
                store::insert_goal(
                    pool,
                    run.run_id,
                    run.journey_id,
                    &run.user_id,
                    Some(&current),
                    &goal_key,
                    ev_type.as_deref(),
                    None,
                    at,
                )
                .await?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await?;
                        return Ok(());
                    }
                };
            }
            "end" => {
                let outcome = node
                    .get("outcome")
                    .and_then(Value::as_str)
                    .unwrap_or("completed");
                let (status, reason) = if outcome == "exited" {
                    ("exited", "exited")
                } else {
                    ("completed", "completed")
                };
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    status,
                    Some(&current),
                    Some(context),
                    Some(reason),
                )
                .await?;
                // Goal reached via end node: keep goal_name derived from goals.
                return Ok(());
            }
            _ => {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "failed",
                    Some(&current),
                    Some(context),
                    Some("error"),
                )
                .await?;
                return Ok(());
            }
        }
    }
    let _ = store::set_run_state(
        pool,
        run.run_id,
        Some(lease),
        "failed",
        Some(&current),
        Some(context),
        Some("error"),
    )
    .await?;
    Ok(())
}

/// Exits a waiting run on its exit conditions (waiter cancelled, no sends).
pub(super) async fn exit_waiting_run(
    pool: &PgPool,
    run: &store::JourneyRun,
    lease: Uuid,
) -> Result<bool> {
    let journey =
        match store::get_journey_version(pool, run.journey_id, run.journey_version).await? {
            Some(j) => j,
            None => return Ok(false),
        };
    if !exit_condition_met(pool, &journey.definition, &run.user_id).await? {
        return Ok(false);
    }
    // Claim the waiting run first so the fenced terminal update lands
    // (a waiting run carries no lease to fence against).
    if store::claim_waiting_run(pool, run.run_id, lease)
        .await?
        .is_none()
    {
        return Ok(false);
    }
    if let Some(node) = &run.current_node_id {
        let _ = store::cancel_waiter(pool, run.run_id, node, "exit").await;
    }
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
    Ok(true)
}

pub(super) async fn record_goals_for_event(pool: &PgPool, signal: &store::Signal) -> Result<()> {
    let ev = match &signal.event_type {
        Some(e) => e.clone(),
        None => return Ok(()),
    };
    let runs = store::list_open_runs_for_user(pool, &signal.user_id).await?;
    for run in &runs {
        let journey =
            match store::get_journey_version(pool, run.journey_id, run.journey_version).await? {
                Some(j) => j,
                None => continue,
            };
        let goals = journey
            .definition
            .get("goals")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for g in &goals {
            if g.get("event").and_then(Value::as_str) == Some(ev.as_str()) {
                let win = g
                    .get("window")
                    .and_then(Value::as_str)
                    .and_then(parse_duration_secs)
                    .unwrap_or(0);
                let within = signal.occurred_at <= run.started_at + chrono::Duration::seconds(win)
                    && signal.occurred_at >= run.started_at - chrono::Duration::seconds(300);
                if within {
                    if let Some(name) = g.get("name").and_then(Value::as_str) {
                        store::insert_goal(
                            pool,
                            run.run_id,
                            run.journey_id,
                            &run.user_id,
                            None,
                            name,
                            Some(&ev),
                            signal.event_id,
                            signal.occurred_at,
                        )
                        .await?;
                    }
                }
            }
        }
    }
    Ok(())
}

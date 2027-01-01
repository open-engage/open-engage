//! WF-002 journey runtime over the WF-001 durable workflow storage.
//!
//! Legacy `journeys.*` rows remain the API/dashboard projection and admission
//! source; immutable workflow revisions and append-only history are the
//! decision source of truth. Every run transition, side effect and bridge
//! marker commits in one fenced transaction so crashes never duplicate or
//! lose work.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use open_engage_domain::ChannelKind;
use open_engage_storage::journeys::{
    self as store, ClaimedSignal, ClaimedWaiter, FanoutCursor, ProjectedWait, ReconcileCandidate,
    RunProjection, Signal, TriggerRunOutcome,
};
use open_engage_storage::workflow::{
    self as wf, ClaimedRun, RunLease, RunRecord, WorkflowStoreError,
};
use open_engage_storage::StorageError;
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::segments::{evaluate_profile, evaluate_profile_tx};
use crate::{EngineError, Result};

use super::decisions::{
    ab_variant, exit_condition_met_tx, frequency_cap, node_by_id, reentry_allowed, render_webhook,
};
use super::transitions::{quiet_adjusted_due_conn, record_goals_for_event};
use super::workflow_model::{
    apply_event, decide, validate_journey_revision, JourneyCommand, JourneyEffect, JourneyRunInput,
    ModelError, ReplayExpectation, ReplayState,
};

const JOURNEY_WORKFLOW_KIND: &str = "journey";
const MAX_FANOUT_PAGE_SIZE: usize = 1_000;
const MAX_HISTORY_PAGE_SIZE: usize = 1_000;
const WEBHOOK_BUDGET_BYTES: usize = 32_768;

static LAST_TICK_EPOCH: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct JourneyWorkflowConfig {
    pub lease_ttl: Duration,
    pub definition_batch: i64,
    pub adoption_batch: i64,
    pub reconcile_batch: i64,
    pub run_batch: usize,
    pub waiter_batch: i64,
    pub signal_batch: i64,
    pub trigger_page_size: i64,
    pub fanout_page_size: usize,
    pub fanout_page_budget: usize,
    pub history_page_size: usize,
    pub max_history_events: usize,
    pub max_commands_per_pass: usize,
    pub sweep_batch: i64,
    pub drain_batch: usize,
}

impl Default for JourneyWorkflowConfig {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            definition_batch: 50,
            adoption_batch: 50,
            reconcile_batch: 50,
            run_batch: 50,
            waiter_batch: 100,
            signal_batch: 100,
            trigger_page_size: 100,
            fanout_page_size: 50,
            fanout_page_budget: 4,
            history_page_size: 256,
            max_history_events: 10_000,
            max_commands_per_pass: 128,
            sweep_batch: 100,
            drain_batch: 100,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct JourneyWorkflowTickReport {
    pub definitions_synced: u64,
    pub definition_errors: u64,
    pub runs_adopted: u64,
    pub runs_reconciled: u64,
    pub runs_advanced: u64,
    pub triggers: u64,
    pub transitions: u64,
    pub signals_processed: u64,
    pub signals_deferred: u64,
    pub signals_failed: u64,
    pub signals_quarantined: u64,
    pub waiters_processed: u64,
    pub waiters_rescheduled: u64,
    pub waiters_quarantined: u64,
    pub fanout_pages: u64,
    pub fanout_members: u64,
    pub parity_divergences: i64,
    pub errors: u64,
    pub signals_pending: i64,
    pub signal_lag_seconds: i64,
    pub waiters_pending: i64,
    pub waiter_lag_seconds: i64,
    pub worker_freshness_seconds: i64,
}

/// Normalized legacy journey signal consumed by the durable runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalWorkflow {
    Event {
        legacy_signal_id: Uuid,
        event_id: Option<Uuid>,
        event_type: Option<String>,
        user_id: String,
        occurred_at: DateTime<Utc>,
    },
    SegmentEnter {
        legacy_signal_id: Uuid,
        segment_id: String,
        user_id: String,
    },
    SegmentExit {
        legacy_signal_id: Uuid,
        user_id: String,
    },
    ApiTrigger {
        legacy_signal_id: Uuid,
        user_id: String,
    },
    Scheduled {
        legacy_signal_id: Uuid,
        journey_id: Uuid,
        segment_id: Uuid,
    },
}

fn nonempty(value: &str) -> bool {
    !value.trim().is_empty()
}

/// Parse and validate a legacy signal row into the bridge protocol. Failures
/// are quarantine reasons: a malformed signal is never executed half-way.
pub fn parse_signal_workflow(signal: &Signal) -> std::result::Result<SignalWorkflow, &'static str> {
    match signal.signal_type.as_str() {
        "event" => {
            if !nonempty(&signal.user_id) {
                return Err("invalid_event_signal");
            }
            if let Some(event_type) = &signal.event_type {
                if !nonempty(event_type) {
                    return Err("invalid_event_signal");
                }
            }
            Ok(SignalWorkflow::Event {
                legacy_signal_id: signal.signal_id,
                event_id: signal.event_id,
                event_type: signal.event_type.clone(),
                user_id: signal.user_id.clone(),
                occurred_at: signal.occurred_at,
            })
        }
        "segment_enter" => {
            let segment_id = signal
                .payload
                .get("segment_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if !nonempty(&segment_id) || !nonempty(&signal.user_id) {
                return Err("invalid_segment_signal");
            }
            Ok(SignalWorkflow::SegmentEnter {
                legacy_signal_id: signal.signal_id,
                segment_id,
                user_id: signal.user_id.clone(),
            })
        }
        "segment_exit" => {
            if !nonempty(&signal.user_id) {
                return Err("invalid_segment_signal");
            }
            Ok(SignalWorkflow::SegmentExit {
                legacy_signal_id: signal.signal_id,
                user_id: signal.user_id.clone(),
            })
        }
        "api_trigger" => {
            if !nonempty(&signal.user_id) {
                return Err("invalid_segment_signal");
            }
            Ok(SignalWorkflow::ApiTrigger {
                legacy_signal_id: signal.signal_id,
                user_id: signal.user_id.clone(),
            })
        }
        "scheduled" => {
            let journey_id = signal
                .payload
                .get("journey_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<Uuid>().ok());
            let segment_id = signal
                .payload
                .get("segment_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<Uuid>().ok());
            match (journey_id, segment_id) {
                (Some(journey_id), Some(segment_id)) => Ok(SignalWorkflow::Scheduled {
                    legacy_signal_id: signal.signal_id,
                    journey_id,
                    segment_id,
                }),
                _ => Err("invalid_scheduled_signal"),
            }
        }
        _ => Err("unknown_signal_type"),
    }
}

// ---------------------------------------------------------------------------
// Error classification
// ---------------------------------------------------------------------------

#[derive(Debug)]
enum RunError {
    Transient(EngineError),
    Permanent(String),
}

impl From<EngineError> for RunError {
    fn from(error: EngineError) -> Self {
        RunError::Transient(error)
    }
}

impl From<sqlx::Error> for RunError {
    fn from(error: sqlx::Error) -> Self {
        RunError::Transient(EngineError::Database(error))
    }
}

impl From<StorageError> for RunError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Conflict(message) if message == "workflow stale lease" => {
                RunError::Transient(EngineError::Conflict(message))
            }
            StorageError::Db(_) | StorageError::Conflict(_) => {
                RunError::Transient(EngineError::Storage(error))
            }
            StorageError::Runtime(ref runtime) if runtime.retryable() => {
                RunError::Transient(EngineError::Storage(error))
            }
            StorageError::Runtime(ref runtime) => {
                RunError::Permanent(format!("{}: {runtime}", runtime.code()))
            }
            StorageError::Invalid(message) | StorageError::NotFound(message) => {
                RunError::Permanent(message)
            }
        }
    }
}

fn model_error(error: ModelError) -> RunError {
    RunError::Permanent(error.0)
}

fn wf_error(error: WorkflowStoreError) -> RunError {
    match &error {
        WorkflowStoreError::StaleLease { .. } => {
            RunError::Transient(EngineError::Conflict("workflow stale lease".into()))
        }
        WorkflowStoreError::Db { retryable: true } => RunError::Transient(
            EngineError::Internal(format!("workflow transient db error: {}", error.code())),
        ),
        _ => RunError::Permanent(format!("{}: {error}", error.code())),
    }
}

fn short_reason(reason: &str) -> String {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return "error".to_string();
    }
    trimmed.chars().take(200).collect()
}

fn is_terminal_status(status: &str) -> bool {
    matches!(status, "completed" | "exited" | "cancelled" | "failed")
}

fn terminal_event(legacy_status: &str, legacy_reason: Option<&str>) -> Option<(&'static str, Value)> {
    let fallback = match legacy_status {
        "completed" => "completed",
        "exited" => "exit_condition",
        "cancelled" => "cancelled",
        "failed" => "error",
        _ => return None,
    };
    let reason = legacy_reason
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(fallback)
        .to_string();
    match legacy_status {
        "completed" => Some((
            "run_completed",
            json!({ "status": "completed", "reason": reason }),
        )),
        "exited" => Some(("run_exited", json!({ "reason": reason }))),
        "cancelled" => Some(("run_cancelled", json!({ "reason": reason }))),
        "failed" => Some(("run_failed", json!({ "reason": reason }))),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Replay and fenced transition helpers
// ---------------------------------------------------------------------------

async fn load_def_and_expectation(
    conn: &mut PgConnection,
    run: &RunRecord,
) -> std::result::Result<(Value, ReplayExpectation), RunError> {
    let revision = wf::get_revision(&mut *conn, run.definition_id, run.revision)
        .await
        .map_err(wf_error)?
        .ok_or_else(|| {
            RunError::Permanent(format!(
                "workflow revision {}:{} missing",
                run.definition_id, run.revision
            ))
        })?;
    let def = validate_journey_revision(run.definition_id, run.revision, &revision)
        .map_err(model_error)?;
    let input: JourneyRunInput = serde_json::from_value(run.input.clone())
        .map_err(|error| RunError::Permanent(format!("run input invalid: {error}")))?;
    if input.journey_id != run.definition_id {
        return Err(RunError::Permanent(
            "run input journey_id mismatch".to_string(),
        ));
    }
    let expectation = ReplayExpectation {
        run_id: run.run_id,
        definition_id: run.definition_id,
        revision: run.revision,
        checksum_hex: hex::encode(revision.checksum),
        started_at: run.started_at,
        input,
    };
    Ok((def, expectation))
}

async fn replay_history(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    expectation: &ReplayExpectation,
    def: &Value,
) -> std::result::Result<(ReplayState, i64), RunError> {
    let page_size = cfg.history_page_size.clamp(1, MAX_HISTORY_PAGE_SIZE);
    let mut after_seq = 0_i64;
    let mut state: Option<ReplayState> = None;
    let mut count = 0_usize;
    loop {
        let page = wf::list_history_page(&mut *conn, expectation.run_id, after_seq, page_size)
            .await
            .map_err(wf_error)?;
        if page.is_empty() {
            break;
        }
        let fetched = page.len();
        for event in page {
            if count >= cfg.max_history_events {
                return Err(RunError::Permanent(
                    "workflow history event limit exceeded".to_string(),
                ));
            }
            if event.seq != after_seq + 1 {
                return Err(RunError::Permanent(format!(
                    "workflow history sequence gap: expected {}, got {}",
                    after_seq + 1,
                    event.seq
                )));
            }
            state = Some(
                apply_event(
                    def,
                    state,
                    expectation,
                    event.seq,
                    &event.kind,
                    &event.payload,
                )
                .map_err(model_error)?,
            );
            after_seq = event.seq;
            count += 1;
        }
        if fetched < page_size {
            break;
        }
    }
    let Some(state) = state else {
        return Err(RunError::Permanent(
            "workflow history has no run_started event".to_string(),
        ));
    };
    Ok((state, after_seq))
}

#[allow(clippy::too_many_arguments)]
async fn record_event(
    conn: &mut PgConnection,
    lease: &RunLease,
    def: &Value,
    expectation: &ReplayExpectation,
    state: &mut ReplayState,
    seq: &mut i64,
    kind: &str,
    payload: Value,
) -> std::result::Result<(), RunError> {
    let next_seq = *seq + 1;
    let next_state = apply_event(
        def,
        Some(state.clone()),
        expectation,
        next_seq,
        kind,
        &payload,
    )
    .map_err(model_error)?;
    wf::append_history_fenced(&mut *conn, lease, next_seq, kind, &payload, None)
        .await
        .map_err(wf_error)?;
    *seq = next_seq;
    *state = next_state;
    Ok(())
}

fn state_json(state: &ReplayState) -> std::result::Result<Value, RunError> {
    serde_json::to_value(state)
        .map_err(|error| RunError::Permanent(format!("run state serialization failed: {error}")))
}

fn projection_for(state: &ReplayState) -> RunProjection {
    let wait = if state.status == "waiting" {
        state.wait.as_ref().map(|wait| ProjectedWait {
            node_id: wait.node_id.clone(),
            wait_type: wait.wait_type.clone(),
            event_type: wait.event_type.clone(),
            due_at: wait.due_at,
        })
    } else {
        None
    };
    RunProjection {
        run_id: state.run_id,
        journey_id: state.journey_id,
        journey_version: state.revision,
        user_id: state.input.user_id.clone(),
        status: state.status.clone(),
        current_node_id: state.current_node_id.clone(),
        context: state.context.clone(),
        end_reason: state.end_reason.clone(),
        wait,
    }
}

async fn persist_run_tx(
    conn: &mut PgConnection,
    lease: &RunLease,
    state: &ReplayState,
    project: bool,
) -> std::result::Result<bool, RunError> {
    let value = state_json(state)?;
    wf::update_run_fenced(
        &mut *conn,
        lease,
        &state.status,
        state.current_node_id.as_deref(),
        &value,
        state.end_reason.as_deref(),
    )
    .await
    .map_err(wf_error)?;
    if !project {
        return Ok(false);
    }
    let projection = projection_for(state);
    Ok(store::project_run_tx(&mut *conn, &projection).await?)
}

/// Mirror a terminal legacy projection into the workflow run by appending the
/// matching terminal event. Used for API cancel/pause/erasure races.
async fn reconcile_terminal_in_tx(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    lease: &RunLease,
    run: &RunRecord,
    legacy_status: &str,
    legacy_reason: Option<&str>,
) -> std::result::Result<bool, RunError> {
    let (def, expectation) = load_def_and_expectation(&mut *conn, run).await?;
    let (mut state, mut seq) = replay_history(&mut *conn, cfg, &expectation, &def).await?;
    let mut appended = false;
    if !is_terminal_status(&state.status) {
        let Some((kind, payload)) = terminal_event(legacy_status, legacy_reason) else {
            return Err(RunError::Permanent(format!(
                "unmapped legacy terminal status {legacy_status}"
            )));
        };
        record_event(
            &mut *conn,
            lease,
            &def,
            &expectation,
            &mut state,
            &mut seq,
            kind,
            payload,
        )
        .await?;
        appended = true;
    }
    persist_run_tx(&mut *conn, lease, &state, false).await?;
    let _ = store::settle_claimed_waiter_bridges_for_run_tx(
        &mut *conn,
        run.run_id,
        "run_terminal",
    )
    .await?;
    Ok(appended)
}

enum EffectOutcome {
    Completed { patch: Option<Value> },
    Failed { reason: String },
}

fn send_channel_kind(channel: &str) -> ChannelKind {
    match channel {
        "email" => ChannelKind::Email,
        "sms" => ChannelKind::Sms,
        "push" => ChannelKind::Push,
        _ => ChannelKind::InApp,
    }
}

async fn execute_effect_tx(
    conn: &mut PgConnection,
    def: &Value,
    expectation: &ReplayExpectation,
    state: &ReplayState,
    node_id: &str,
    effect: &JourneyEffect,
) -> std::result::Result<EffectOutcome, RunError> {
    let Some(node) = node_by_id(def, node_id) else {
        return Err(RunError::Permanent(format!(
            "effect node {node_id} missing from revision"
        )));
    };
    match effect {
        JourneyEffect::Send { channel } => {
            let channel_kind = send_channel_kind(channel);
            let provider = node
                .get("provider_key")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or("route")
                .to_string();
            let connection_id = node
                .get("connection_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<Uuid>().ok());
            let template_id = node
                .get("template_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<Uuid>().ok());
            let run_id_str = expectation.run_id.to_string();
            let (message_id, idempotency_key) = crate::delivery::journey_message_id(
                &run_id_str,
                node_id,
                i64::from(expectation.revision),
            );
            let mut metadata = serde_json::Map::new();
            if let Some(quiet) = def
                .get("trigger")
                .and_then(|trigger| trigger.get("quiet_hours"))
                .filter(|value| value.is_object())
            {
                metadata.insert("quiet_hours".into(), quiet.clone());
            }
            let row = open_engage_storage::delivery::NewLedger {
                message_id: message_id.clone(),
                user_id: expectation.input.user_id.clone(),
                channel: channel_kind.as_str().to_string(),
                origin: "journey".into(),
                idempotency_key,
                journey_id: Some(expectation.definition_id),
                run_id: Some(expectation.run_id),
                node_id: Some(node_id.to_string()),
                journey_version: Some(expectation.revision),
                template_id,
                recipient_hash: None,
                provider,
                metadata: Value::Object(metadata),
            };
            open_engage_storage::delivery::insert_ledger_with_routing(
                &mut *conn,
                &row,
                connection_id,
                connection_id.is_none(),
            )
            .await
            .map_err(|error| RunError::Transient(error.into()))?;
            open_engage_storage::delivery::insert_job(
                &mut *conn,
                "delivery.send",
                &json!({ "message_id": message_id }),
                Some(&message_id),
                5,
                None,
            )
            .await
            .map_err(|error| RunError::Transient(error.into()))?;
            Ok(EffectOutcome::Completed { patch: None })
        }
        JourneyEffect::Webhook => {
            let destination = node
                .get("destination_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<Uuid>().ok());
            let mut body = node.get("payload").cloned().unwrap_or_else(|| json!({}));
            let vars = json!({
                "user_id": expectation.input.user_id,
                "journey_id": expectation.definition_id,
                "run_id": expectation.run_id,
                "node_id": node_id,
                "context": state.context,
            });
            let mut budget = WEBHOOK_BUDGET_BYTES;
            let renderable = destination.is_some()
                && body.is_object()
                && render_webhook(&mut body, &vars, &mut budget).is_ok()
                && body.to_string().len() <= WEBHOOK_BUDGET_BYTES;
            if !renderable {
                return Ok(EffectOutcome::Failed {
                    reason: "webhook_error".to_string(),
                });
            }
            let Some(destination_id) = destination else {
                return Ok(EffectOutcome::Failed {
                    reason: "webhook_error".to_string(),
                });
            };
            match store::enqueue_webhook_node_tx(
                &mut *conn,
                expectation.run_id,
                expectation.definition_id,
                expectation.revision,
                &expectation.input.user_id,
                node_id,
                destination_id,
                body,
            )
            .await
            {
                Ok(()) => Ok(EffectOutcome::Completed { patch: None }),
                Err(StorageError::NotFound(_)) => Ok(EffectOutcome::Failed {
                    reason: "webhook_error".to_string(),
                }),
                Err(error) => Err(RunError::Transient(error.into())),
            }
        }
        JourneyEffect::PartnerSync => {
            let flow_id = node
                .get("flow_id")
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<Uuid>().ok());
            let op = node.get("op").and_then(Value::as_str).unwrap_or("add");
            let on_missing_flow =
                if node.get("on_error").and_then(Value::as_str) == Some("fail") {
                    "fail"
                } else {
                    "continue"
                };
            let Some(flow_id) = flow_id else {
                return Ok(EffectOutcome::Failed {
                    reason: "partner_sync_error".to_string(),
                });
            };
            match open_engage_storage::delivery::enqueue_partner_sync_node(
                &mut *conn,
                expectation.definition_id,
                &expectation.input.user_id,
                node_id,
                expectation.run_id,
                flow_id,
                op,
                on_missing_flow,
            )
            .await
            {
                Ok(Some(delivery_id)) => {
                    let patch = json!({
                        "last_partner_sync": {
                            "node_id": node_id,
                            "flow_id": flow_id.to_string(),
                            "op": op,
                            "outcome": "queued",
                            "delivery_id": delivery_id.to_string(),
                        }
                    });
                    Ok(EffectOutcome::Completed { patch: Some(patch) })
                }
                Ok(None) => {
                    let patch = json!({
                        "last_partner_sync": {
                            "node_id": node_id,
                            "flow_id": flow_id.to_string(),
                            "op": op,
                            "outcome": "skipped",
                            "reason": "flow_not_active_connected_or_tested",
                        }
                    });
                    Ok(EffectOutcome::Completed { patch: Some(patch) })
                }
                Err(StorageError::NotFound(_)) => Ok(EffectOutcome::Failed {
                    reason: "partner_sync_flow_inactive".to_string(),
                }),
                Err(error) => Err(RunError::Transient(error.into())),
            }
        }
        JourneyEffect::UpdateAttribute => {
            let attrs = if let Some(obj) = node.get("attributes").and_then(Value::as_object) {
                Value::Object(obj.clone())
            } else {
                let key = node.get("key").and_then(Value::as_str).unwrap_or("");
                let mut obj = serde_json::Map::new();
                obj.insert(
                    key.to_string(),
                    node.get("value").cloned().unwrap_or(Value::Null),
                );
                Value::Object(obj)
            };
            store::update_attribute_tx(&mut *conn, &expectation.input.user_id, attrs).await?;
            Ok(EffectOutcome::Completed { patch: None })
        }
        JourneyEffect::Goal => {
            let goal_key = node
                .get("goal")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let event_type = def
                .get("goals")
                .and_then(Value::as_array)
                .and_then(|goals| {
                    goals.iter().find_map(|goal| {
                        if goal.get("name").and_then(Value::as_str)
                            == Some(goal_key.as_str())
                        {
                            goal.get("event")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        } else {
                            None
                        }
                    })
                });
            let at = wf::database_now(&mut *conn).await.map_err(wf_error)?;
            store::insert_goal_tx(
                &mut *conn,
                expectation.run_id,
                expectation.definition_id,
                &expectation.input.user_id,
                Some(node_id),
                &goal_key,
                event_type.as_deref(),
                None,
                at,
            )
            .await?;
            Ok(EffectOutcome::Completed { patch: None })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_command_tx(
    conn: &mut PgConnection,
    lease: &RunLease,
    def: &Value,
    expectation: &ReplayExpectation,
    state: &mut ReplayState,
    seq: &mut i64,
    command: JourneyCommand,
) -> std::result::Result<(), RunError> {
    match command {
        JourneyCommand::EvaluateEntry { rule } => {
            let allowed = match rule {
                Some(rule) => evaluate_profile_tx(&mut *conn, &expectation.input.user_id, &rule)
                    .await
                    .map_err(RunError::Transient)?,
                None => true,
            };
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "entry_evaluated",
                json!({ "allowed": allowed }),
            )
            .await?;
        }
        JourneyCommand::EnterNode { node_id } => {
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "node_entered",
                json!({ "node_id": node_id }),
            )
            .await?;
        }
        JourneyCommand::EvaluateCondition { node_id, rule } => {
            let matched = match rule {
                Some(rule) => evaluate_profile_tx(&mut *conn, &expectation.input.user_id, &rule)
                    .await
                    .map_err(RunError::Transient)?,
                None => false,
            };
            let label = if matched { "true" } else { "false" };
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "condition_evaluated",
                json!({ "node_id": node_id, "label": label }),
            )
            .await?;
        }
        JourneyCommand::SelectSplit { node_id, variants } => {
            let choice = ab_variant(state.journey_id, state.run_id, &node_id, &variants);
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "split_selected",
                json!({ "node_id": node_id, "choice": choice }),
            )
            .await?;
        }
        JourneyCommand::ScheduleWait {
            node_id,
            wait_type,
            event_type,
            delay_secs,
        } => {
            let now = wf::database_now(&mut *conn).await.map_err(wf_error)?;
            let node = node_by_id(def, &node_id);
            let due_at = if wait_type == "duration" {
                let base = now + chrono::Duration::seconds(delay_secs.unwrap_or(0));
                Some(quiet_adjusted_due_conn(
                    &mut *conn,
                    def,
                    node,
                    &expectation.input.user_id,
                    base,
                )
                .await
                .map_err(RunError::Transient)?)
            } else {
                match delay_secs {
                    Some(secs) => {
                        let base = now + chrono::Duration::seconds(secs);
                        Some(quiet_adjusted_due_conn(
                            &mut *conn,
                            def,
                            node,
                            &expectation.input.user_id,
                            base,
                        )
                        .await
                        .map_err(RunError::Transient)?)
                    }
                    None => None,
                }
            };
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "wait_scheduled",
                json!({
                    "node_id": node_id,
                    "wait_type": wait_type,
                    "event_type": event_type,
                    "due_at": due_at,
                }),
            )
            .await?;
        }
        JourneyCommand::ExecuteEffect { node_id, effect } => {
            let activity_kind = effect.kind();
            let outcome =
                execute_effect_tx(&mut *conn, def, expectation, state, &node_id, &effect).await?;
            match outcome {
                EffectOutcome::Completed { patch } => {
                    record_event(
                        conn,
                        lease,
                        def,
                        expectation,
                        state,
                        seq,
                        "activity_completed",
                        json!({
                            "node_id": node_id,
                            "activity_kind": activity_kind,
                            "context_patch": patch,
                        }),
                    )
                    .await?;
                }
                EffectOutcome::Failed { reason } => {
                    record_event(
                        conn,
                        lease,
                        def,
                        expectation,
                        state,
                        seq,
                        "activity_failed",
                        json!({ "node_id": node_id, "reason": reason }),
                    )
                    .await?;
                }
            }
        }
        JourneyCommand::CompleteRun { node_id: _, outcome } => {
            let (status, reason) = if outcome == "exited" {
                ("exited", "exited")
            } else {
                ("completed", "completed")
            };
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "run_completed",
                json!({ "status": status, "reason": reason }),
            )
            .await?;
        }
        JourneyCommand::FailRun { node_id: _, reason } => {
            let reason = short_reason(&reason);
            record_event(
                conn,
                lease,
                def,
                expectation,
                state,
                seq,
                "run_failed",
                json!({ "reason": reason }),
            )
            .await?;
        }
    }
    Ok(())
}

async fn drive_run_tx(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    lease: &RunLease,
    def: &Value,
    expectation: &ReplayExpectation,
    state: &mut ReplayState,
    seq: &mut i64,
    report: &mut JourneyWorkflowTickReport,
) -> std::result::Result<(), RunError> {
    let mut commands = 0_usize;
    while state.status == "running" {
        if commands >= cfg.max_commands_per_pass {
            break;
        }
        let Some(command) = decide(def, state) else {
            break;
        };
        commands += 1;
        execute_command_tx(conn, lease, def, expectation, state, seq, command).await?;
        report.transitions += 1;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tick pipeline: reconciliation, adoption, waiters, signals and fan-out
// ---------------------------------------------------------------------------

fn merge_report(dst: &mut JourneyWorkflowTickReport, src: &JourneyWorkflowTickReport) {
    dst.definitions_synced += src.definitions_synced;
    dst.definition_errors += src.definition_errors;
    dst.runs_adopted += src.runs_adopted;
    dst.runs_reconciled += src.runs_reconciled;
    dst.runs_advanced += src.runs_advanced;
    dst.triggers += src.triggers;
    dst.transitions += src.transitions;
    dst.signals_processed += src.signals_processed;
    dst.signals_deferred += src.signals_deferred;
    dst.signals_failed += src.signals_failed;
    dst.signals_quarantined += src.signals_quarantined;
    dst.waiters_processed += src.waiters_processed;
    dst.waiters_rescheduled += src.waiters_rescheduled;
    dst.waiters_quarantined += src.waiters_quarantined;
    dst.fanout_pages += src.fanout_pages;
    dst.fanout_members += src.fanout_members;
    dst.errors += src.errors;
}

fn legacy_waiter_reason(status: &str, reason: Option<&str>) -> &'static str {
    match (status, reason) {
        ("exited", Some("user_erased")) => "erasure",
        ("exited", _) => "exit",
        ("cancelled", _) => "cancel",
        _ => "cancel",
    }
}

fn state_waiter_reason(status: &str, reason: Option<&str>) -> &'static str {
    legacy_waiter_reason(status, reason)
}

async fn release_lease(pool: &PgPool, lease: &RunLease) {
    match pool.acquire().await {
        Ok(mut conn) => {
            if let Err(error) = wf::release_run_lease_fenced(&mut conn, lease)
                .await
                .map_err(wf_error)
            {
                tracing::warn!(run_id = %lease.run_id, ?error, "journey run lease release failed");
            }
        }
        Err(error) => {
            tracing::warn!(run_id = %lease.run_id, %error, "journey run lease release failed");
        }
    }
}

async fn release_waiter_transient(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    lease_id: Uuid,
) {
    match pool.acquire().await {
        Ok(mut conn) => {
            if let Err(error) = store::release_claimed_waiter_tx(
                &mut conn,
                run_id,
                node_id,
                lease_id,
                "transient_error",
            )
            .await
            {
                tracing::warn!(
                    %run_id,
                    node_id,
                    %error,
                    "journey waiter release after transient error failed"
                );
            }
        }
        Err(error) => {
            tracing::warn!(%run_id, node_id, %error, "journey waiter release failed");
        }
    }
}

async fn finish_claimed_signal(
    pool: &PgPool,
    signal_id: Uuid,
    lease_id: Uuid,
    status: &str,
    error: Option<&str>,
    result: Option<&str>,
    report: &mut JourneyWorkflowTickReport,
) {
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(%signal_id, %error, "journey signal settlement begin failed");
            return;
        }
    };
    match store::finish_signal_tx(&mut tx, signal_id, lease_id, status, error, result).await {
        Ok(true) => match tx.commit().await {
            Ok(()) => {
                if status == "processed" {
                    report.signals_processed += 1;
                }
            }
            Err(error) => {
                tracing::warn!(%signal_id, %error, "journey signal settlement commit failed");
            }
        },
        Ok(false) => {
            let _ = tx.rollback().await;
            tracing::warn!(%signal_id, "journey signal settlement fenced");
        }
        Err(error) => {
            let _ = tx.rollback().await;
            tracing::warn!(%signal_id, %error, "journey signal settlement failed");
        }
    }
}

async fn defer_claimed_signal(pool: &PgPool, signal_id: Uuid, lease_id: Uuid, reason: &str) {
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(%signal_id, %error, reason, "journey signal deferral begin failed");
            return;
        }
    };
    match store::defer_signal_tx(&mut tx, signal_id, lease_id, reason).await {
        Ok(true) => {
            if let Err(error) = tx.commit().await {
                tracing::warn!(%signal_id, %error, "journey signal deferral commit failed");
            }
        }
        Ok(false) => {
            let _ = tx.rollback().await;
            tracing::warn!(%signal_id, reason, "journey signal deferral fenced");
        }
        Err(error) => {
            let _ = tx.rollback().await;
            tracing::warn!(%signal_id, %error, reason, "journey signal deferral failed");
        }
    }
}

// ---------------------------------------------------------------------------
// Reconciling legacy terminal transitions (API cancel/pause/erasure)
// ---------------------------------------------------------------------------

async fn reconcile_candidate(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    cand: &ReconcileCandidate,
    report: &mut JourneyWorkflowTickReport,
) {
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(run_id = %cand.run_id, %error, "journey reconcile begin failed");
            return;
        }
    };
    let mut local = JourneyWorkflowTickReport::default();
    let outcome = reconcile_candidate_inner(&mut *tx, cfg, cand, &mut local).await;
    match outcome {
        Ok(()) => match tx.commit().await {
            Ok(()) => merge_report(report, &local),
            Err(error) => {
                tracing::warn!(run_id = %cand.run_id, %error, "journey reconcile commit failed");
            }
        },
        Err(RunError::Transient(error)) => {
            let _ = tx.rollback().await;
            tracing::warn!(run_id = %cand.run_id, ?error, "journey reconcile deferred");
        }
        Err(RunError::Permanent(reason)) => {
            let _ = tx.rollback().await;
            report.errors += 1;
            tracing::error!(run_id = %cand.run_id, reason, "journey reconcile quarantined");
            if let Err(error) = store::quarantine_workflow_run(pool, cand.run_id, &reason).await {
                tracing::error!(run_id = %cand.run_id, %error, "journey quarantine failed");
            }
        }
    }
}

async fn reconcile_candidate_inner(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    cand: &ReconcileCandidate,
    local: &mut JourneyWorkflowTickReport,
) -> std::result::Result<(), RunError> {
    let lease_id = Uuid::now_v7();
    let Some(claimed) = wf::steal_run_lease(conn, cand.run_id, lease_id, cfg.lease_ttl)
        .await
        .map_err(wf_error)?
    else {
        return Ok(());
    };
    let legacy = store::lock_legacy_run_status_reason(conn, cand.run_id).await?;
    let Some((status, reason)) = legacy else {
        return Ok(());
    };
    if !is_terminal_status(&status) {
        wf::release_run_lease_fenced(conn, &claimed.lease)
            .await
            .map_err(wf_error)?;
        return Ok(());
    }
    let appended = reconcile_terminal_in_tx(
        conn,
        cfg,
        &claimed.lease,
        &claimed.run,
        &status,
        reason.as_deref(),
    )
    .await?;
    if appended {
        local.transitions += 1;
    }
    local.runs_reconciled += 1;
    Ok(())
}

// ---------------------------------------------------------------------------
// Due waiter bridge
// ---------------------------------------------------------------------------

async fn process_due_waiter(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedWaiter,
    report: &mut JourneyWorkflowTickReport,
) {
    let waiter = &claimed.waiter;
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(run_id = %waiter.run_id, %error, "journey waiter begin failed");
            release_waiter_transient(pool, waiter.run_id, &waiter.node_id, claimed.lease_id).await;
            return;
        }
    };
    let mut local = JourneyWorkflowTickReport::default();
    let outcome = due_waiter_inner(&mut *tx, cfg, claimed, &mut local).await;
    match outcome {
        Ok(()) => match tx.commit().await {
            Ok(()) => merge_report(report, &local),
            Err(error) => {
                tracing::warn!(run_id = %waiter.run_id, %error, "journey waiter commit failed");
                release_waiter_transient(pool, waiter.run_id, &waiter.node_id, claimed.lease_id)
                    .await;
            }
        },
        Err(RunError::Transient(error)) => {
            let _ = tx.rollback().await;
            tracing::warn!(
                run_id = %waiter.run_id,
                node_id = %waiter.node_id,
                ?error,
                "journey waiter processing deferred"
            );
            release_waiter_transient(pool, waiter.run_id, &waiter.node_id, claimed.lease_id).await;
        }
        Err(RunError::Permanent(reason)) => {
            let _ = tx.rollback().await;
            report.waiters_quarantined += 1;
            report.errors += 1;
            tracing::error!(
                run_id = %waiter.run_id,
                node_id = %waiter.node_id,
                reason,
                "journey waiter quarantined"
            );
            match store::quarantine_workflow_run(pool, waiter.run_id, &reason).await {
                Ok(true) => {}
                Ok(false) => {
                    if let Ok(mut conn) = pool.acquire().await {
                        if let Err(error) = store::fail_waiter_bridge_tx(
                            &mut conn,
                            waiter.run_id,
                            &waiter.node_id,
                            claimed.lease_id,
                            &reason,
                        )
                        .await
                        {
                            tracing::error!(
                                run_id = %waiter.run_id,
                                node_id = %waiter.node_id,
                                %error,
                                "journey waiter bridge failure write failed"
                            );
                        }
                    }
                }
                Err(error) => {
                    tracing::error!(
                        run_id = %waiter.run_id,
                        node_id = %waiter.node_id,
                        %error,
                        "journey waiter quarantine failed"
                    );
                }
            }
        }
    }
}

async fn due_waiter_inner(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedWaiter,
    local: &mut JourneyWorkflowTickReport,
) -> std::result::Result<(), RunError> {
    let waiter = &claimed.waiter;
    let waiter_lease = claimed.lease_id;
    let run_lease_id = Uuid::now_v7();
    let Some(claimed_run) =
        store::claim_run_for_event(conn, waiter.run_id, run_lease_id, cfg.lease_ttl).await?
    else {
        let legacy = store::lock_legacy_run_status_reason(conn, waiter.run_id).await?;
        match legacy {
            Some((status, reason)) if is_terminal_status(&status) => {
                let cancel_reason = legacy_waiter_reason(&status, reason.as_deref());
                store::cancel_claimed_waiter_tx(
                    conn,
                    waiter.run_id,
                    &waiter.node_id,
                    waiter_lease,
                    cancel_reason,
                    "run_terminal",
                )
                .await?;
            }
            _ => {
                store::release_claimed_waiter_tx(
                    conn,
                    waiter.run_id,
                    &waiter.node_id,
                    waiter_lease,
                    "busy",
                )
                .await?;
            }
        }
        return Ok(());
    };
    let legacy = store::lock_legacy_run_status_reason(conn, waiter.run_id).await?;
    let Some((legacy_status, legacy_reason)) = legacy else {
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "cancel",
            "missing",
        )
        .await?;
        return Ok(());
    };
    if is_terminal_status(&legacy_status) {
        let appended = reconcile_terminal_in_tx(
            conn,
            cfg,
            &claimed_run.lease,
            &claimed_run.run,
            &legacy_status,
            legacy_reason.as_deref(),
        )
        .await?;
        if appended {
            local.transitions += 1;
        }
        local.runs_reconciled += 1;
        let cancel_reason = legacy_waiter_reason(&legacy_status, legacy_reason.as_deref());
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            cancel_reason,
            "run_terminal",
        )
        .await?;
        return Ok(());
    }
    let (def, expectation) = load_def_and_expectation(conn, &claimed_run.run).await?;
    let (mut state, mut seq) = replay_history(conn, cfg, &expectation, &def).await?;
    let lease = &claimed_run.lease;
    if is_terminal_status(&state.status) {
        let reason = state_waiter_reason(&state.status, state.end_reason.as_deref());
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            reason,
            "run_terminal",
        )
        .await?;
        persist_run_tx(conn, lease, &state, true).await?;
        local.runs_advanced += 1;
        return Ok(());
    }
    if state.status != "waiting" {
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "cancel",
            "stale",
        )
        .await?;
        if state.status == "running" {
            drive_run_tx(conn, cfg, lease, &def, &expectation, &mut state, &mut seq, local).await?;
        }
        persist_run_tx(conn, lease, &state, true).await?;
        local.runs_advanced += 1;
        return Ok(());
    }
    let matches = state.wait.as_ref().is_some_and(|wait| {
        wait.node_id == waiter.node_id && wait.wait_type == waiter.wait_type
    });
    if !matches {
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "cancel",
            "stale",
        )
        .await?;
        persist_run_tx(conn, lease, &state, true).await?;
        return Ok(());
    }
    let now = wf::database_now(conn).await.map_err(wf_error)?;
    if let Some(due_at) = waiter.due_at {
        if due_at > now {
            store::release_claimed_waiter_tx(
                conn,
                waiter.run_id,
                &waiter.node_id,
                waiter_lease,
                "not_due",
            )
            .await?;
            wf::release_run_lease_fenced(conn, lease)
                .await
                .map_err(wf_error)?;
            return Ok(());
        }
    }
    if exit_condition_met_tx(conn, &def, &expectation.input.user_id).await? {
        record_event(
            conn,
            lease,
            &def,
            &expectation,
            &mut state,
            &mut seq,
            "run_exited",
            json!({ "reason": "exit_condition" }),
        )
        .await?;
        local.transitions += 1;
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "exit",
            "exited",
        )
        .await?;
        persist_run_tx(conn, lease, &state, true).await?;
        local.waiters_processed += 1;
        local.runs_advanced += 1;
        return Ok(());
    }
    if open_engage_storage::identity::profile_is_erased(&mut *conn, &expectation.input.user_id).await?
    {
        record_event(
            conn,
            lease,
            &def,
            &expectation,
            &mut state,
            &mut seq,
            "run_exited",
            json!({ "reason": "user_erased" }),
        )
        .await?;
        local.transitions += 1;
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "erasure",
            "erased",
        )
        .await?;
        persist_run_tx(conn, lease, &state, true).await?;
        local.waiters_processed += 1;
        local.runs_advanced += 1;
        return Ok(());
    }
    let node = node_by_id(&def, &waiter.node_id);
    let adjusted = quiet_adjusted_due_conn(
        conn,
        &def,
        node,
        &expectation.input.user_id,
        now,
    )
    .await?;
    if adjusted > now + chrono::Duration::seconds(30) {
        record_event(
            conn,
            lease,
            &def,
            &expectation,
            &mut state,
            &mut seq,
            "wait_rescheduled",
            json!({ "node_id": waiter.node_id, "due_at": adjusted }),
        )
        .await?;
        local.transitions += 1;
        persist_run_tx(conn, lease, &state, true).await?;
        store::settle_waiter_bridge_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "processed",
            Some("rescheduled"),
            None,
        )
        .await?;
        local.waiters_processed += 1;
        local.waiters_rescheduled += 1;
        return Ok(());
    }
    let (reason, label) = if waiter.wait_type == "event" {
        ("timeout", "timeout")
    } else {
        ("timer", "next")
    };
    record_event(
        conn,
        lease,
        &def,
        &expectation,
        &mut state,
        &mut seq,
        "wait_fired",
        json!({
            "node_id": waiter.node_id,
            "reason": reason,
            "label": label,
            "event_id": Value::Null,
        }),
    )
    .await?;
    local.transitions += 1;
    drive_run_tx(conn, cfg, lease, &def, &expectation, &mut state, &mut seq, local).await?;
    store::fire_claimed_waiter_tx(
        conn,
        waiter.run_id,
        &waiter.node_id,
        waiter_lease,
        reason,
        None,
    )
    .await?;
    store::settle_waiter_bridge_tx(
        conn,
        waiter.run_id,
        &waiter.node_id,
        waiter_lease,
        "processed",
        Some("fired"),
        None,
    )
    .await?;
    persist_run_tx(conn, lease, &state, true).await?;
    local.waiters_processed += 1;
    local.runs_advanced += 1;
    Ok(())
}

// ---------------------------------------------------------------------------
// Event waiter bridge
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterOutcome {
    Handled,
    Busy,
    Transient,
}

async fn process_event_waiter_match(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedWaiter,
    event_id: Option<Uuid>,
    report: &mut JourneyWorkflowTickReport,
) -> WaiterOutcome {
    let waiter = &claimed.waiter;
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(run_id = %waiter.run_id, %error, "journey event waiter begin failed");
            release_waiter_transient(pool, waiter.run_id, &waiter.node_id, claimed.lease_id).await;
            return WaiterOutcome::Transient;
        }
    };
    let mut local = JourneyWorkflowTickReport::default();
    let outcome = event_waiter_inner(&mut *tx, cfg, claimed, event_id, &mut local).await;
    match outcome {
        Ok(handled) => match tx.commit().await {
            Ok(()) => {
                merge_report(report, &local);
                if handled {
                    WaiterOutcome::Handled
                } else {
                    WaiterOutcome::Busy
                }
            }
            Err(error) => {
                tracing::warn!(run_id = %waiter.run_id, %error, "journey event waiter commit failed");
                release_waiter_transient(pool, waiter.run_id, &waiter.node_id, claimed.lease_id)
                    .await;
                WaiterOutcome::Transient
            }
        },
        Err(RunError::Transient(error)) => {
            let _ = tx.rollback().await;
            tracing::warn!(
                run_id = %waiter.run_id,
                node_id = %waiter.node_id,
                ?error,
                "journey event waiter processing deferred"
            );
            release_waiter_transient(pool, waiter.run_id, &waiter.node_id, claimed.lease_id).await;
            WaiterOutcome::Transient
        }
        Err(RunError::Permanent(reason)) => {
            let _ = tx.rollback().await;
            report.waiters_quarantined += 1;
            report.errors += 1;
            tracing::error!(
                run_id = %waiter.run_id,
                node_id = %waiter.node_id,
                reason,
                "journey event waiter quarantined"
            );
            match store::quarantine_workflow_run(pool, waiter.run_id, &reason).await {
                Ok(true) => {}
                Ok(false) => {
                    if let Ok(mut conn) = pool.acquire().await {
                        if let Err(error) = store::fail_waiter_bridge_tx(
                            &mut conn,
                            waiter.run_id,
                            &waiter.node_id,
                            claimed.lease_id,
                            &reason,
                        )
                        .await
                        {
                            tracing::error!(
                                run_id = %waiter.run_id,
                                node_id = %waiter.node_id,
                                %error,
                                "journey event waiter bridge failure write failed"
                            );
                        }
                    }
                }
                Err(error) => {
                    tracing::error!(
                        run_id = %waiter.run_id,
                        node_id = %waiter.node_id,
                        %error,
                        "journey event waiter quarantine failed"
                    );
                }
            }
            WaiterOutcome::Handled
        }
    }
}

async fn event_waiter_inner(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedWaiter,
    event_id: Option<Uuid>,
    local: &mut JourneyWorkflowTickReport,
) -> std::result::Result<bool, RunError> {
    let waiter = &claimed.waiter;
    let waiter_lease = claimed.lease_id;
    let run_lease_id = Uuid::now_v7();
    let Some(claimed_run) =
        store::claim_run_for_event(conn, waiter.run_id, run_lease_id, cfg.lease_ttl).await?
    else {
        let wf_run = wf::lock_run(conn, waiter.run_id).await.map_err(wf_error)?;
        let legacy = store::lock_legacy_run_status_reason(conn, waiter.run_id).await?;
        if let Some((status, reason)) = &legacy {
            if is_terminal_status(status) {
                let cancel_reason = legacy_waiter_reason(status, reason.as_deref());
                store::cancel_claimed_waiter_tx(
                    conn,
                    waiter.run_id,
                    &waiter.node_id,
                    waiter_lease,
                    cancel_reason,
                    "run_terminal",
                )
                .await?;
                return Ok(true);
            }
        }
        if wf_run.is_some_and(|run| is_terminal_status(&run.status)) {
            store::cancel_claimed_waiter_tx(
                conn,
                waiter.run_id,
                &waiter.node_id,
                waiter_lease,
                "cancel",
                "run_terminal",
            )
            .await?;
            return Ok(true);
        }
        store::release_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "busy",
        )
        .await?;
        return Ok(false);
    };
    let legacy = store::lock_legacy_run_status_reason(conn, waiter.run_id).await?;
    let Some((legacy_status, legacy_reason)) = legacy else {
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "cancel",
            "missing",
        )
        .await?;
        return Ok(true);
    };
    if is_terminal_status(&legacy_status) {
        let appended = reconcile_terminal_in_tx(
            conn,
            cfg,
            &claimed_run.lease,
            &claimed_run.run,
            &legacy_status,
            legacy_reason.as_deref(),
        )
        .await?;
        if appended {
            local.transitions += 1;
        }
        local.runs_reconciled += 1;
        let cancel_reason = legacy_waiter_reason(&legacy_status, legacy_reason.as_deref());
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            cancel_reason,
            "run_terminal",
        )
        .await?;
        return Ok(true);
    }
    let (def, expectation) = load_def_and_expectation(conn, &claimed_run.run).await?;
    let (mut state, mut seq) = replay_history(conn, cfg, &expectation, &def).await?;
    let lease = &claimed_run.lease;
    if is_terminal_status(&state.status) {
        let reason = state_waiter_reason(&state.status, state.end_reason.as_deref());
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            reason,
            "run_terminal",
        )
        .await?;
        persist_run_tx(conn, lease, &state, true).await?;
        local.runs_advanced += 1;
        return Ok(true);
    }
    let matches = state.status == "waiting"
        && state.wait.as_ref().is_some_and(|wait| {
            wait.node_id == waiter.node_id && wait.wait_type == "event"
        });
    if !matches {
        store::cancel_claimed_waiter_tx(
            conn,
            waiter.run_id,
            &waiter.node_id,
            waiter_lease,
            "cancel",
            "stale",
        )
        .await?;
        if state.status == "running" {
            drive_run_tx(conn, cfg, lease, &def, &expectation, &mut state, &mut seq, local).await?;
        }
        persist_run_tx(conn, lease, &state, true).await?;
        local.runs_advanced += 1;
        return Ok(true);
    }
    record_event(
        conn,
        lease,
        &def,
        &expectation,
        &mut state,
        &mut seq,
        "wait_fired",
        json!({
            "node_id": waiter.node_id,
            "reason": "event",
            "label": "matched",
            "event_id": event_id,
        }),
    )
    .await?;
    local.transitions += 1;
    drive_run_tx(conn, cfg, lease, &def, &expectation, &mut state, &mut seq, local).await?;
    store::fire_claimed_waiter_tx(
        conn,
        waiter.run_id,
        &waiter.node_id,
        waiter_lease,
        "event",
        event_id,
    )
    .await?;
    store::settle_waiter_bridge_tx(
        conn,
        waiter.run_id,
        &waiter.node_id,
        waiter_lease,
        "processed",
        Some("fired"),
        None,
    )
    .await?;
    persist_run_tx(conn, lease, &state, true).await?;
    local.waiters_processed += 1;
    local.runs_advanced += 1;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Exit-while-waiting sweep
// ---------------------------------------------------------------------------

async fn exit_waiting_run_workflow(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    run_id: Uuid,
    report: &mut JourneyWorkflowTickReport,
) {
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(%run_id, %error, "journey exit sweep begin failed");
            return;
        }
    };
    let mut local = JourneyWorkflowTickReport::default();
    let outcome = exit_waiting_run_inner(&mut *tx, cfg, run_id, &mut local).await;
    match outcome {
        Ok(()) => match tx.commit().await {
            Ok(()) => merge_report(report, &local),
            Err(error) => {
                tracing::warn!(%run_id, %error, "journey exit sweep commit failed");
            }
        },
        Err(RunError::Transient(error)) => {
            let _ = tx.rollback().await;
            tracing::warn!(%run_id, ?error, "journey exit sweep deferred");
        }
        Err(RunError::Permanent(reason)) => {
            let _ = tx.rollback().await;
            report.errors += 1;
            tracing::error!(%run_id, reason, "journey exit sweep quarantined");
            if let Err(error) = store::quarantine_workflow_run(pool, run_id, &reason).await {
                tracing::error!(%run_id, %error, "journey quarantine failed");
            }
        }
    }
}

async fn exit_waiting_run_inner(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    run_id: Uuid,
    local: &mut JourneyWorkflowTickReport,
) -> std::result::Result<(), RunError> {
    let lease_id = Uuid::now_v7();
    let Some(claimed) = store::claim_run_for_event(conn, run_id, lease_id, cfg.lease_ttl)
        .await?
    else {
        return Ok(());
    };
    let legacy = store::lock_legacy_run_status_reason(conn, run_id).await?;
    if let Some((status, reason)) = legacy {
        if is_terminal_status(&status) {
            let appended = reconcile_terminal_in_tx(
                conn,
                cfg,
                &claimed.lease,
                &claimed.run,
                &status,
                reason.as_deref(),
            )
            .await?;
            if appended {
                local.transitions += 1;
            }
            local.runs_reconciled += 1;
            return Ok(());
        }
    }
    let (def, expectation) = load_def_and_expectation(conn, &claimed.run).await?;
    let (mut state, mut seq) = replay_history(conn, cfg, &expectation, &def).await?;
    if state.status == "waiting"
        && exit_condition_met_tx(conn, &def, &expectation.input.user_id).await?
    {
        record_event(
            conn,
            &claimed.lease,
            &def,
            &expectation,
            &mut state,
            &mut seq,
            "run_exited",
            json!({ "reason": "exit_condition" }),
        )
        .await?;
        local.transitions += 1;
        persist_run_tx(conn, &claimed.lease, &state, true).await?;
        local.runs_advanced += 1;
        return Ok(());
    }
    wf::release_run_lease_fenced(conn, &claimed.lease)
        .await
        .map_err(wf_error)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Claimed running workflow runs
// ---------------------------------------------------------------------------

async fn advance_claimed_run(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    claimed: ClaimedRun,
    report: &mut JourneyWorkflowTickReport,
) {
    let run_id = claimed.run.run_id;
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(%run_id, %error, "journey advance begin failed");
            release_lease(pool, &claimed.lease).await;
            return;
        }
    };
    let mut local = JourneyWorkflowTickReport::default();
    let outcome = advance_run_inner(&mut *tx, cfg, &claimed, &mut local).await;
    match outcome {
        Ok(()) => match tx.commit().await {
            Ok(()) => merge_report(report, &local),
            Err(error) => {
                tracing::warn!(%run_id, %error, "journey advance commit failed");
                release_lease(pool, &claimed.lease).await;
            }
        },
        Err(RunError::Transient(error)) => {
            let _ = tx.rollback().await;
            tracing::warn!(%run_id, ?error, "journey advance deferred");
            release_lease(pool, &claimed.lease).await;
        }
        Err(RunError::Permanent(reason)) => {
            let _ = tx.rollback().await;
            report.errors += 1;
            tracing::error!(%run_id, reason, "journey run quarantined");
            if let Err(error) = store::quarantine_workflow_run(pool, run_id, &reason).await {
                tracing::error!(%run_id, %error, "journey quarantine failed");
            }
        }
    }
}

async fn advance_run_inner(
    conn: &mut PgConnection,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedRun,
    local: &mut JourneyWorkflowTickReport,
) -> std::result::Result<(), RunError> {
    let Some(run) = wf::lock_run(conn, claimed.run.run_id)
        .await
        .map_err(wf_error)?
    else {
        return Ok(());
    };
    if is_terminal_status(&run.status) {
        return Ok(());
    }
    let legacy = store::lock_legacy_run_status_reason(conn, run.run_id).await?;
    if let Some((status, reason)) = legacy {
        if is_terminal_status(&status) {
            let appended = reconcile_terminal_in_tx(
                conn,
                cfg,
                &claimed.lease,
                &run,
                &status,
                reason.as_deref(),
            )
            .await?;
            if appended {
                local.transitions += 1;
            }
            local.runs_reconciled += 1;
            return Ok(());
        }
    }
    let (def, expectation) = load_def_and_expectation(conn, &run).await?;
    let (mut state, mut seq) = replay_history(conn, cfg, &expectation, &def).await?;
    if state.status == "running" {
        drive_run_tx(
            conn,
            cfg,
            &claimed.lease,
            &def,
            &expectation,
            &mut state,
            &mut seq,
            local,
        )
        .await?;
    }
    persist_run_tx(conn, &claimed.lease, &state, true).await?;
    local.runs_advanced += 1;
    Ok(())
}

// ---------------------------------------------------------------------------
// Signal bridge: goals, waiters, exits, triggers, scheduled fan-out
// ---------------------------------------------------------------------------

enum SignalResult {
    Processed { result: &'static str },
    Failed { error: String },
    Deferred { reason: String },
}

struct TriggerScan {
    blocked: bool,
    failed: Option<String>,
}

async fn process_signal(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    claimed: ClaimedSignal,
    report: &mut JourneyWorkflowTickReport,
) {
    let signal_id = claimed.signal.signal_id;
    let lease_id = claimed.lease_id;
    let parsed = match parse_signal_workflow(&claimed.signal) {
        Ok(parsed) => parsed,
        Err(reason) => {
            report.signals_quarantined += 1;
            report.signals_failed += 1;
            report.errors += 1;
            tracing::error!(%signal_id, reason, "journey signal quarantined");
            finish_claimed_signal(
                pool,
                signal_id,
                lease_id,
                "failed",
                Some(reason),
                Some("quarantined"),
                report,
            )
            .await;
            return;
        }
    };
    match process_signal_normalized(pool, cfg, &claimed, parsed, report).await {
        Ok(SignalResult::Processed { result }) => {
            finish_claimed_signal(
                pool,
                signal_id,
                lease_id,
                "processed",
                None,
                Some(result),
                report,
            )
            .await;
        }
        Ok(SignalResult::Failed { error }) => {
            report.signals_failed += 1;
            tracing::error!(%signal_id, error, "journey signal failed");
            finish_claimed_signal(
                pool,
                signal_id,
                lease_id,
                "failed",
                Some(&error),
                Some("failed"),
                report,
            )
            .await;
        }
        Ok(SignalResult::Deferred { reason }) => {
            report.signals_deferred += 1;
            defer_claimed_signal(pool, signal_id, lease_id, &reason).await;
        }
        Err(RunError::Permanent(reason)) => {
            report.signals_failed += 1;
            report.errors += 1;
            tracing::error!(%signal_id, reason, "journey signal quarantined");
            finish_claimed_signal(
                pool,
                signal_id,
                lease_id,
                "failed",
                Some(&reason),
                Some("quarantined"),
                report,
            )
            .await;
        }
        Err(RunError::Transient(error)) => {
            report.signals_deferred += 1;
            tracing::warn!(%signal_id, ?error, "journey signal processing deferred");
            defer_claimed_signal(pool, signal_id, lease_id, "transient_error").await;
        }
    }
}

async fn process_signal_normalized(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedSignal,
    parsed: SignalWorkflow,
    report: &mut JourneyWorkflowTickReport,
) -> std::result::Result<SignalResult, RunError> {
    let signal_id = claimed.signal.signal_id;
    match parsed {
        SignalWorkflow::Event {
            event_id,
            event_type,
            user_id,
            ..
        } => {
            if let Err(error) = record_goals_for_event(pool, &claimed.signal).await {
                tracing::warn!(%signal_id, %error, "journey event goal recording failed");
            }
            if let Some(ev) = event_type.as_deref() {
                let waiter_lease = Uuid::now_v7();
                let waiters = store::claim_event_waiters_for_workflow(
                    pool,
                    ev,
                    &user_id,
                    waiter_lease,
                    cfg.waiter_batch,
                )
                .await?;
                let mut defer = false;
                for waiter in &waiters {
                    match process_event_waiter_match(pool, cfg, waiter, event_id, report).await {
                        WaiterOutcome::Handled => {}
                        WaiterOutcome::Busy | WaiterOutcome::Transient => defer = true,
                    }
                }
                if defer {
                    return Ok(SignalResult::Deferred {
                        reason: "waiter_busy".to_string(),
                    });
                }
            }
            let waiting = store::list_waiting_runs_for_user(pool, &user_id, cfg.sweep_batch)
                .await?;
            for run in &waiting {
                exit_waiting_run_workflow(pool, cfg, run.run_id, report).await;
            }
            let scan = fan_out_triggers(
                pool,
                cfg,
                signal_id,
                &user_id,
                event_type.as_deref(),
                None,
                "event",
                json!({ "trigger_event_id": event_id }),
                report,
            )
            .await?;
            if let Some(error) = scan.failed {
                return Ok(SignalResult::Failed { error });
            }
            if scan.blocked {
                return Ok(SignalResult::Failed {
                    error: "reentry_blocked".to_string(),
                });
            }
            Ok(SignalResult::Processed {
                result: "processed",
            })
        }
        SignalWorkflow::SegmentEnter {
            segment_id,
            user_id,
            ..
        } => {
            let scan = fan_out_triggers(
                pool,
                cfg,
                signal_id,
                &user_id,
                None,
                Some(&segment_id),
                "segment_enter",
                json!({}),
                report,
            )
            .await?;
            if let Some(error) = scan.failed {
                return Ok(SignalResult::Failed { error });
            }
            if scan.blocked {
                return Ok(SignalResult::Failed {
                    error: "reentry_blocked".to_string(),
                });
            }
            Ok(SignalResult::Processed {
                result: "processed",
            })
        }
        SignalWorkflow::SegmentExit { .. } | SignalWorkflow::ApiTrigger { .. } => {
            Ok(SignalResult::Processed {
                result: "processed",
            })
        }
        SignalWorkflow::Scheduled {
            journey_id,
            segment_id,
            ..
        } => {
            process_scheduled_signal_workflow(
                pool, cfg, claimed, journey_id, segment_id, report,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn fan_out_triggers(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    signal_id: Uuid,
    user_id: &str,
    event_type: Option<&str>,
    segment_id: Option<&str>,
    trigger_type: &str,
    extra_context: Value,
    report: &mut JourneyWorkflowTickReport,
) -> std::result::Result<TriggerScan, RunError> {
    let page_size = cfg.trigger_page_size.max(1);
    let mut after: Option<Uuid> = None;
    let mut blocked = false;
    loop {
        let batch = store::list_active_journeys_after(pool, after, page_size).await?;
        let batch_len = batch.len();
        if batch_len == 0 {
            break;
        }
        for journey in &batch {
            if let Some(last) = batch.last() {
                after = Some(last.journey_id);
            }
            let trigger = journey
                .definition
                .get("trigger")
                .cloned()
                .unwrap_or(Value::Null);
            if trigger.get("type").and_then(Value::as_str) != Some(trigger_type) {
                continue;
            }
            match trigger_type {
                "event" => {
                    if trigger.get("event").and_then(Value::as_str) != event_type {
                        continue;
                    }
                }
                "segment_enter" => {
                    if trigger.get("segment_id").and_then(Value::as_str) != segment_id {
                        continue;
                    }
                }
                _ => continue,
            }
            if let Some(rule) = journey
                .definition
                .get("entry_conditions")
                .filter(|value| !value.is_null())
            {
                match evaluate_profile(pool, user_id, rule).await {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(EngineError::NotFound(_)) => {
                        return Ok(TriggerScan {
                            blocked: false,
                            failed: Some("profile_missing".to_string()),
                        });
                    }
                    Err(error) => return Err(RunError::Transient(error)),
                }
            }
            if !reentry_allowed(pool, journey, user_id).await? {
                blocked = true;
                continue;
            }
            match store::create_trigger_run(
                pool,
                signal_id,
                journey,
                user_id,
                trigger_type,
                extra_context.clone(),
                frequency_cap(&journey.definition),
            )
            .await?
            {
                TriggerRunOutcome::Created(_) => report.triggers += 1,
                TriggerRunOutcome::AlreadyCreated => {}
                TriggerRunOutcome::Blocked => blocked = true,
            }
        }
        if (batch_len as i64) < page_size {
            break;
        }
    }
    Ok(TriggerScan {
        blocked,
        failed: None,
    })
}

async fn process_scheduled_signal_workflow(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    claimed: &ClaimedSignal,
    journey_id: Uuid,
    segment_id: Uuid,
    report: &mut JourneyWorkflowTickReport,
) -> std::result::Result<SignalResult, RunError> {
    let signal_id = claimed.signal.signal_id;
    let Some(journey) = store::get_active_journey(pool, journey_id).await? else {
        return Ok(SignalResult::Processed {
            result: "journey_inactive",
        });
    };
    match store::ensure_scheduled_snapshot(pool, signal_id, segment_id).await {
        Ok(()) => {}
        Err(StorageError::Conflict(message)) if message.starts_with("segment_pending") => {
            return Ok(SignalResult::Deferred {
                reason: "audience_pending".to_string(),
            });
        }
        Err(StorageError::Conflict(message))
            if message.starts_with("segment_failed") || message.starts_with("segment_missing") =>
        {
            return Ok(SignalResult::Failed { error: message });
        }
        Err(error) => return Err(error.into()),
    }
    let (mut cursor, completed) = store::load_fanout_progress(pool, signal_id)
        .await?
        .unwrap_or((0, false));
    if completed {
        return Ok(SignalResult::Processed {
            result: "completed",
        });
    }
    let entry = journey
        .definition
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let max_entries = frequency_cap(&journey.definition);
    let page_size = cfg.fanout_page_size.clamp(1, MAX_FANOUT_PAGE_SIZE);
    let page_budget = cfg.fanout_page_budget.max(1);
    let mut pages = 0_usize;
    loop {
        if pages >= page_budget {
            return Ok(SignalResult::Deferred {
                reason: "fanout_budget".to_string(),
            });
        }
        let page = store::page_members(
            pool,
            &FanoutCursor {
                signal_id,
                after_ordinal: cursor,
            },
            page_size,
        )
        .await?;
        if page.members.is_empty() {
            store::save_fanout_progress(pool, signal_id, cursor, true).await?;
            return Ok(SignalResult::Processed {
                result: "completed",
            });
        }
        let page_last = page.members.last().map(|m| m.ordinal).unwrap_or(cursor);
        for member in &page.members {
            if member.processed {
                continue;
            }
            let context = json!({
                "trigger_type": "scheduled",
                "signal_id": signal_id.to_string(),
            });
            match store::create_scheduled_run_limited(
                pool,
                signal_id,
                journey.journey_id,
                journey.version,
                &member.user_id,
                0,
                &entry,
                context,
                &journey.reentry_policy,
                max_entries,
            )
            .await
            {
                Ok(Some(_)) => report.triggers += 1,
                Ok(None) => {}
                Err(error) => return Err(error.into()),
            }
        }
        report.fanout_pages += 1;
        report.fanout_members += page.members.len() as u64;
        cursor = page_last;
        let done = page.done;
        store::save_fanout_progress(pool, signal_id, cursor, done).await?;
        pages += 1;
        if done {
            return Ok(SignalResult::Processed {
                result: "completed",
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Worker tick
// ---------------------------------------------------------------------------

async fn sync_definitions(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let ids = match store::list_journey_ids(pool, cfg.definition_batch).await {
        Ok(ids) => ids,
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey definition sync scan failed");
            return;
        }
    };
    for journey_id in ids {
        match store::sync_journey_definition(pool, journey_id).await {
            Ok(_) => report.definitions_synced += 1,
            Err(error) => {
                report.definition_errors += 1;
                report.errors += 1;
                tracing::warn!(%journey_id, %error, "journey definition sync failed");
            }
        }
    }
}

async fn adopt_runs(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let runs = match store::list_unmapped_nonterminal_runs(pool, cfg.adoption_batch).await {
        Ok(runs) => runs,
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey run adoption scan failed");
            return;
        }
    };
    for run in runs {
        match store::adopt_run(pool, &run).await {
            Ok(true) => report.runs_adopted += 1,
            Ok(false) => {}
            Err(error) => {
                report.errors += 1;
                tracing::warn!(run_id = %run.run_id, %error, "journey run adoption failed");
            }
        }
    }
}

async fn reconcile_mapped_runs(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let candidates = match store::list_runs_to_reconcile(pool, cfg.reconcile_batch).await {
        Ok(candidates) => candidates,
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey reconcile scan failed");
            return;
        }
    };
    for candidate in candidates {
        reconcile_candidate(pool, cfg, &candidate, report).await;
    }
}

async fn process_due_waiters(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let lease = Uuid::now_v7();
    let due = match store::claim_due_waiters_for_workflow(pool, lease, cfg.waiter_batch).await {
        Ok(due) => due,
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey due waiter claim failed");
            return;
        }
    };
    for claimed in due {
        process_due_waiter(pool, cfg, &claimed, report).await;
    }
}

async fn process_signals(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let lease = Uuid::now_v7();
    let signals = match store::claim_signals_for_workflow(pool, lease, cfg.signal_batch).await {
        Ok(signals) => signals,
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey signal claim failed");
            return;
        }
    };
    for claimed in signals {
        process_signal(pool, cfg, claimed, report).await;
    }
}

async fn advance_claimed_runs(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let lease = Uuid::now_v7();
    let claimed = match pool.acquire().await {
        Ok(mut conn) => match wf::claim_runs_for_kind(
            &mut conn,
            JOURNEY_WORKFLOW_KIND,
            lease,
            cfg.lease_ttl,
            cfg.run_batch,
        )
        .await
        {
            Ok(claimed) => claimed,
            Err(error) => {
                report.errors += 1;
                tracing::warn!(?error, "journey workflow run claim failed");
                return;
            }
        },
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey workflow run claim connection failed");
            return;
        }
    };
    for item in claimed {
        advance_claimed_run(pool, cfg, item, report).await;
    }
}

async fn sweep_exit_waiting(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
    report: &mut JourneyWorkflowTickReport,
) {
    let waiting = match store::next_waiting_runs_page(pool, cfg.sweep_batch).await {
        Ok(waiting) => waiting,
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey waiting sweep scan failed");
            return;
        }
    };
    for run in waiting {
        exit_waiting_run_workflow(pool, cfg, run.run_id, report).await;
    }
}

async fn observe(
    pool: &PgPool,
    report: &mut JourneyWorkflowTickReport,
) {
    if let Ok(backlog) = store::bridge_backlog(pool).await {
        report.signals_pending = backlog.signals_pending;
        report.signal_lag_seconds = backlog.signal_lag_seconds;
        report.waiters_pending = backlog.waiters_pending;
        report.waiter_lag_seconds = backlog.waiter_lag_seconds;
    } else {
        tracing::warn!("journey workflow backlog observation failed");
    }
    match store::count_parity_divergences(pool).await {
        Ok(divergences) => {
            report.parity_divergences = divergences;
            if divergences > 0 {
                tracing::error!(divergences, "journey workflow parity divergence detected");
            }
        }
        Err(error) => {
            tracing::warn!(%error, "journey workflow parity observation failed");
        }
    }
}

/// Field metrics snapshot without running a tick (worker freshness seconds
/// since the last completed tick, or -1 when the worker never ticked).
pub fn worker_freshness_seconds() -> i64 {
    let last = LAST_TICK_EPOCH.load(Ordering::Relaxed);
    if last == 0 {
        return -1;
    }
    (Utc::now().timestamp() - last as i64).max(0)
}

/// One durable workflow journey worker pass.
pub async fn tick(pool: &PgPool) -> Result<JourneyWorkflowTickReport> {
    tick_with_config(pool, &JourneyWorkflowConfig::default()).await
}

pub async fn tick_with_config(
    pool: &PgPool,
    cfg: &JourneyWorkflowConfig,
) -> Result<JourneyWorkflowTickReport> {
    let mut report = JourneyWorkflowTickReport::default();
    let now = Utc::now().timestamp();

    // 0) Drain DUR-004 journey bridge tasks still queued in ops.tasks.
    match store::drain_journey_bridge(pool, cfg.drain_batch).await {
        Ok(outcome) => {
            if outcome.tasks_deleted > 0 {
                tracing::warn!(
                    tasks = outcome.tasks_deleted,
                    signals = outcome.signals_reset,
                    waiters = outcome.waiters_reset,
                    "drained legacy durable journey tasks"
                );
            }
        }
        Err(error) => {
            tracing::warn!(%error, "journey workflow bridge drain failed");
        }
    }

    // 1) Sync journey definitions/revisions into immutable workflow specs.
    sync_definitions(pool, cfg, &mut report).await;

    // 2) Reclaim expired workflow leases for journey runs only.
    match pool.acquire().await {
        Ok(mut conn) => {
            if let Err(error) =
                wf::reclaim_expired_runs_for_kind(&mut conn, JOURNEY_WORKFLOW_KIND, cfg.run_batch)
                    .await
            {
                report.errors += 1;
                tracing::warn!(?error, "journey workflow lease reclaim failed");
            }
        }
        Err(error) => {
            report.errors += 1;
            tracing::warn!(%error, "journey workflow lease reclaim connection failed");
        }
    }

    // 3) Mirror concurrent legacy terminal transitions (cancel/pause/erase).
    reconcile_mapped_runs(pool, cfg, &mut report).await;

    // 4) Adopt nonterminal legacy runs into the workflow runtime.
    adopt_runs(pool, cfg, &mut report).await;

    // 5) Drain due waiter timers through the fenced bridge.
    process_due_waiters(pool, cfg, &mut report).await;

    // 6) Drain legacy signals: goals, event waiters, exits, triggers, fan-out.
    process_signals(pool, cfg, &mut report).await;

    // 7) Adopt runs created by triggers/fan-out in this tick.
    adopt_runs(pool, cfg, &mut report).await;

    // 8) Advance claimed running journey workflow runs.
    advance_claimed_runs(pool, cfg, &mut report).await;

    // 9) Exit-while-waiting scan.
    sweep_exit_waiting(pool, cfg, &mut report).await;

    // 10) Observability and failed-work alerts.
    observe(pool, &mut report).await;
    if report.errors > 0
        || report.signals_quarantined > 0
        || report.waiters_quarantined > 0
        || report.parity_divergences > 0
    {
        tracing::error!(
            errors = report.errors,
            signals_quarantined = report.signals_quarantined,
            waiters_quarantined = report.waiters_quarantined,
            parity_divergences = report.parity_divergences,
            "journey workflow tick reported failed work"
        );
    }
    if report.definitions_synced > 0
        || report.runs_adopted > 0
        || report.runs_reconciled > 0
        || report.runs_advanced > 0
        || report.triggers > 0
        || report.signals_processed > 0
        || report.waiters_processed > 0
        || report.fanout_pages > 0
    {
        tracing::info!(
            definitions_synced = report.definitions_synced,
            runs_adopted = report.runs_adopted,
            runs_reconciled = report.runs_reconciled,
            runs_advanced = report.runs_advanced,
            triggers = report.triggers,
            transitions = report.transitions,
            signals_processed = report.signals_processed,
            signals_deferred = report.signals_deferred,
            waiters_processed = report.waiters_processed,
            fanout_pages = report.fanout_pages,
            fanout_members = report.fanout_members,
            "journey workflow tick complete"
        );
    }

    let previous = LAST_TICK_EPOCH.load(Ordering::Relaxed);
    if previous > 0 {
        report.worker_freshness_seconds = now.saturating_sub(previous as i64).max(0);
    }
    LAST_TICK_EPOCH.store(now as u64, Ordering::Relaxed);
    Ok(report)
}

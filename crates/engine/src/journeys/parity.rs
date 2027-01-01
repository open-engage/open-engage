//! Pure parity oracle: legacy journey traversal vs the WF-002 workflow model.
//!
//! Both simulators are deterministic and side-effect free; observations
//! (entry decision, condition results, scripted wait outcomes and effect
//! failures) replace profile/database IO so divergences can be tested in
//! microseconds and diagnosed from the normalized trace.

use std::collections::{HashMap, VecDeque};

use chrono::{Duration as ChronoDuration, Utc};
use open_engage_storage::journeys::{journey_workflow_spec, journey_workflow_spec_checksum};
use serde_json::{json, Value};
use uuid::Uuid;

use super::decisions::{ab_variant, node_by_id, next_node};
use super::workflow_model::{
    apply_event, decide, JourneyCommand, JourneyRunInput, ReplayExpectation, MAX_NODE_STEPS,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitOutcome {
    Fire {
        reason: String,
        label: String,
        event_id: Option<Uuid>,
    },
    Exit {
        reason: String,
    },
}

#[derive(Debug, Clone, Default)]
pub struct ParityObservations {
    pub entry_allowed: bool,
    pub conditions: HashMap<String, bool>,
    pub wait_outcomes: VecDeque<WaitOutcome>,
    pub effect_failures: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TraceStep {
    Entered(String),
    Condition {
        node_id: String,
        label: String,
    },
    Split {
        node_id: String,
        choice: String,
    },
    Wait {
        node_id: String,
        wait_type: String,
        event_type: Option<String>,
    },
    WaitFired {
        node_id: String,
        reason: String,
        label: String,
    },
    Effect {
        node_id: String,
        kind: String,
    },
    Terminal {
        status: String,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParityDivergence {
    pub index: usize,
    pub legacy: String,
    pub workflow: String,
}

fn terminal(trace: &mut Vec<TraceStep>, status: &str, reason: &str) {
    trace.push(TraceStep::Terminal {
        status: status.to_string(),
        reason: reason.to_string(),
    });
}

fn effect_kind(ty: &str) -> &'static str {
    match ty {
        "send_email" | "send_sms" | "send_push" | "send_in_app" => "send",
        "webhook" => "webhook",
        "partner_sync" => "partner_sync",
        "update_attribute" => "update_attribute",
        "goal" => "goal",
        _ => "unknown",
    }
}

fn split_variants(node: &Value) -> Vec<(String, i64)> {
    node.get("variants")
        .and_then(Value::as_array)
        .map(|variants| {
            variants
                .iter()
                .map(|variant| {
                    (
                        variant
                            .get("key")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        variant.get("weight").and_then(Value::as_i64).unwrap_or(0),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Reference port of `journeys/transitions.rs::execute_run` (bounded 64 node
/// iterations) normalized to `TraceStep`.
fn simulate_legacy(
    def: &Value,
    journey_id: Uuid,
    run_id: Uuid,
    obs: &mut ParityObservations,
) -> Result<Vec<TraceStep>, String> {
    let mut trace = Vec::new();
    if let Some(_rule) = def.get("entry_conditions").filter(|v| !v.is_null()) {
        if !obs.entry_allowed {
            terminal(&mut trace, "exited", "entry_condition");
            return Ok(trace);
        }
    }
    let mut current = def
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    for _ in 0..MAX_NODE_STEPS {
        let Some(node) = node_by_id(def, &current) else {
            terminal(&mut trace, "failed", "error");
            return Ok(trace);
        };
        trace.push(TraceStep::Entered(current.clone()));
        let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
        match ty {
            "wait_duration" | "wait_until_event" => {
                let wait_type = if ty == "wait_duration" {
                    "duration"
                } else {
                    "event"
                };
                let event_type = if ty == "wait_duration" {
                    None
                } else {
                    Some(
                        node.get("event")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    )
                };
                trace.push(TraceStep::Wait {
                    node_id: current.clone(),
                    wait_type: wait_type.to_string(),
                    event_type,
                });
                match obs.wait_outcomes.pop_front() {
                    None => return Ok(trace),
                    Some(WaitOutcome::Exit { reason }) => {
                        terminal(&mut trace, "exited", &reason);
                        return Ok(trace);
                    }
                    Some(WaitOutcome::Fire { reason, label, .. }) => {
                        trace.push(TraceStep::WaitFired {
                            node_id: current.clone(),
                            reason,
                            label: label.clone(),
                        });
                        current = match next_node(def, &current, &label) {
                            Some(next) => next,
                            None => {
                                terminal(&mut trace, "failed", "error");
                                return Ok(trace);
                            }
                        };
                    }
                }
            }
            "condition" => {
                let matched = if node.get("rule").is_some() {
                    obs.conditions.get(&current).copied().unwrap_or(false)
                } else {
                    false
                };
                let label = if matched { "true" } else { "false" };
                trace.push(TraceStep::Condition {
                    node_id: current.clone(),
                    label: label.to_string(),
                });
                current = match next_node(def, &current, label) {
                    Some(next) => next,
                    None => {
                        terminal(&mut trace, "failed", "error");
                        return Ok(trace);
                    }
                };
            }
            "ab_split" => {
                let choice = ab_variant(journey_id, run_id, &current, &split_variants(node));
                trace.push(TraceStep::Split {
                    node_id: current.clone(),
                    choice: choice.clone(),
                });
                current = match next_node(def, &current, &choice) {
                    Some(next) => next,
                    None => {
                        terminal(&mut trace, "failed", "error");
                        return Ok(trace);
                    }
                };
            }
            "send_email" | "send_sms" | "send_push" | "send_in_app" | "webhook"
            | "partner_sync" | "update_attribute" | "goal" => {
                trace.push(TraceStep::Effect {
                    node_id: current.clone(),
                    kind: effect_kind(ty).to_string(),
                });
                if let Some(reason) = obs.effect_failures.get(&current) {
                    terminal(&mut trace, "failed", reason);
                    return Ok(trace);
                }
                current = match next_node(def, &current, "next") {
                    Some(next) => next,
                    None => {
                        terminal(&mut trace, "failed", "error");
                        return Ok(trace);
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
                terminal(&mut trace, status, reason);
                return Ok(trace);
            }
            _ => {
                terminal(&mut trace, "failed", "error");
                return Ok(trace);
            }
        }
    }
    terminal(&mut trace, "failed", "error");
    Ok(trace)
}

fn append(
    def: &Value,
    state: super::workflow_model::ReplayState,
    expectation: &ReplayExpectation,
    seq: i64,
    kind: &str,
    payload: Value,
) -> Result<super::workflow_model::ReplayState, String> {
    apply_event(def, Some(state), expectation, seq, kind, &payload).map_err(|e| e.to_string())
}

/// Same graph executed through the pure workflow model (`apply_event`/`decide`).
fn simulate_workflow(
    def: &Value,
    journey_id: Uuid,
    run_id: Uuid,
    obs: &mut ParityObservations,
) -> Result<Vec<TraceStep>, String> {
    let spec = journey_workflow_spec(journey_id, 1, def);
    let checksum = journey_workflow_spec_checksum(&spec).map_err(|e| e.to_string())?;
    let checksum_hex = hex::encode(checksum);
    let started_at = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .map(|value| value.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    let input = JourneyRunInput {
        journey_id,
        user_id: "usr_parity".to_string(),
        entry_epoch: 1,
        trigger_type: "api".to_string(),
        started_at,
        context: json!({}),
    };
    let expectation = ReplayExpectation {
        run_id,
        definition_id: journey_id,
        revision: 1,
        checksum_hex: checksum_hex.clone(),
        started_at,
        input: input.clone(),
    };
    let started = json!({
        "definition_id": journey_id.to_string(),
        "revision": 1,
        "checksum": checksum_hex,
        "input": input,
    });
    let mut state = apply_event(def, None, &expectation, 1, "run_started", &started)
        .map_err(|e| e.to_string())?;
    let mut seq = 1_i64;
    let mut trace = Vec::new();
    for _ in 0..4096 {
        let Some(command) = decide(def, &state) else {
            break;
        };
        match command {
            JourneyCommand::EvaluateEntry { rule } => {
                let allowed = if rule.is_some() {
                    obs.entry_allowed
                } else {
                    true
                };
                seq += 1;
                state = append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "entry_evaluated",
                    json!({ "allowed": allowed }),
                )?;
                if state.status == "exited" {
                    terminal(
                        &mut trace,
                        "exited",
                        state.end_reason.as_deref().unwrap_or("entry_condition"),
                    );
                    break;
                }
            }
            JourneyCommand::EnterNode { node_id } => {
                let exists = node_by_id(def, &node_id).is_some();
                seq += 1;
                state = append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "node_entered",
                    json!({ "node_id": node_id }),
                )?;
                if exists {
                    trace.push(TraceStep::Entered(node_id));
                }
            }
            JourneyCommand::EvaluateCondition { node_id, rule } => {
                let matched = if rule.is_some() {
                    obs.conditions.get(&node_id).copied().unwrap_or(false)
                } else {
                    false
                };
                let label = if matched { "true" } else { "false" };
                seq += 1;
                state = append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "condition_evaluated",
                    json!({ "node_id": node_id, "label": label }),
                )?;
                trace.push(TraceStep::Condition {
                    node_id,
                    label: label.to_string(),
                });
            }
            JourneyCommand::SelectSplit { node_id, variants } => {
                let choice = ab_variant(journey_id, run_id, &node_id, &variants);
                seq += 1;
                state = append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "split_selected",
                    json!({ "node_id": node_id, "choice": choice }),
                )?;
                trace.push(TraceStep::Split { node_id, choice });
            }
            JourneyCommand::ScheduleWait {
                node_id,
                wait_type,
                event_type,
                delay_secs,
            } => {
                let due_at = if wait_type == "duration" {
                    Some(started_at + ChronoDuration::seconds(delay_secs.unwrap_or(0)))
                } else {
                    delay_secs.map(|secs| started_at + ChronoDuration::seconds(secs))
                };
                seq += 1;
                state = append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "wait_scheduled",
                    json!({
                        "node_id": node_id,
                        "wait_type": wait_type,
                        "event_type": event_type,
                        "due_at": due_at,
                    }),
                )?;
                trace.push(TraceStep::Wait {
                    node_id: node_id.clone(),
                    wait_type,
                    event_type,
                });
                match obs.wait_outcomes.pop_front() {
                    None => break,
                    Some(WaitOutcome::Exit { reason }) => {
                        seq += 1;
                        append(
                            def,
                            state,
                            &expectation,
                            seq,
                            "run_exited",
                            json!({ "reason": reason }),
                        )?;
                        terminal(&mut trace, "exited", &reason);
                        break;
                    }
                    Some(WaitOutcome::Fire {
                        reason,
                        label,
                        event_id,
                    }) => {
                        let resolved_event_id = if reason == "event" {
                            Some(event_id.unwrap_or_else(Uuid::nil))
                        } else {
                            event_id
                        };
                        seq += 1;
                        state = append(
                            def,
                            state,
                            &expectation,
                            seq,
                            "wait_fired",
                            json!({
                                "node_id": node_id,
                                "reason": reason,
                                "label": label,
                                "event_id": resolved_event_id,
                            }),
                        )?;
                        trace.push(TraceStep::WaitFired {
                            node_id,
                            reason,
                            label,
                        });
                    }
                }
            }
            JourneyCommand::ExecuteEffect { node_id, effect } => {
                let kind = effect.kind().to_string();
                match obs.effect_failures.get(&node_id) {
                    Some(reason) => {
                        seq += 1;
                        state = append(
                            def,
                            state,
                            &expectation,
                            seq,
                            "activity_failed",
                            json!({
                                "node_id": node_id,
                                "activity_kind": kind,
                                "reason": reason,
                            }),
                        )?;
                        trace.push(TraceStep::Effect { node_id, kind });
                    }
                    None => {
                        seq += 1;
                        state = append(
                            def,
                            state,
                            &expectation,
                            seq,
                            "activity_completed",
                            json!({ "node_id": node_id, "activity_kind": kind }),
                        )?;
                        trace.push(TraceStep::Effect { node_id, kind });
                    }
                }
            }
            JourneyCommand::CompleteRun { node_id, outcome } => {
                let _ = node_id;
                let (status, reason) = if outcome == "exited" {
                    ("exited", "exited")
                } else {
                    ("completed", "completed")
                };
                seq += 1;
                append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "run_completed",
                    json!({ "status": status, "reason": reason }),
                )?;
                terminal(&mut trace, status, reason);
                break;
            }
            JourneyCommand::FailRun { reason, .. } => {
                seq += 1;
                append(
                    def,
                    state,
                    &expectation,
                    seq,
                    "run_failed",
                    json!({ "reason": reason }),
                )?;
                terminal(&mut trace, "failed", &reason);
                break;
            }
        }
    }
    Ok(trace)
}

/// Compare the legacy reference trace with the workflow model trace for the
/// same definition and scripted observations.
pub fn compare_legacy_and_workflow(
    def: &Value,
    journey_id: Uuid,
    run_id: Uuid,
    observations: &ParityObservations,
) -> Vec<ParityDivergence> {
    let mut legacy_obs = observations.clone();
    let mut workflow_obs = observations.clone();
    let legacy = simulate_legacy(def, journey_id, run_id, &mut legacy_obs);
    let workflow = simulate_workflow(def, journey_id, run_id, &mut workflow_obs);
    let (legacy_trace, workflow_trace) = match (legacy, workflow) {
        (Ok(l), Ok(w)) => (l, w),
        (l, w) => {
            return vec![ParityDivergence {
                index: 0,
                legacy: match l {
                    Ok(trace) => format!("{trace:?}"),
                    Err(error) => format!("error: {error}"),
                },
                workflow: match w {
                    Ok(trace) => format!("{trace:?}"),
                    Err(error) => format!("error: {error}"),
                },
            }]
        }
    };
    let mut divergences = Vec::new();
    let max = legacy_trace.len().max(workflow_trace.len());
    for index in 0..max {
        let l = legacy_trace.get(index);
        let w = workflow_trace.get(index);
        if l != w {
            divergences.push(ParityDivergence {
                index,
                legacy: format!("{l:?}"),
                workflow: format!("{w:?}"),
            });
        }
    }
    divergences
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn sample_definition() -> Value {
        json!({
            "name": "parity",
            "trigger": {"type": "api"},
            "entry_conditions": {"all": []},
            "exit_conditions": [],
            "entry_node_id": "cond_1",
            "nodes": [
                {"id": "cond_1", "type": "condition", "rule": {"all": []}},
                {"id": "split_1", "type": "ab_split", "variants": [
                    {"key": "control", "weight": 50},
                    {"key": "test", "weight": 50}
                ]},
                {"id": "wait_1", "type": "wait_duration", "duration": "P1D"},
                {"id": "send_1", "type": "send_email"},
                {"id": "goal_1", "type": "goal", "goal": "purchase"},
                {"id": "end_ok", "type": "end", "outcome": "completed"},
                {"id": "end_no", "type": "end", "outcome": "exited"}
            ],
            "edges": [
                {"from": "cond_1", "to": "split_1", "label": "true"},
                {"from": "cond_1", "to": "end_no", "label": "false"},
                {"from": "split_1", "to": "wait_1", "label": "control"},
                {"from": "split_1", "to": "wait_1", "label": "test"},
                {"from": "wait_1", "to": "send_1", "label": "next"},
                {"from": "send_1", "to": "goal_1", "label": "next"},
                {"from": "goal_1", "to": "end_ok", "label": "next"}
            ]
        })
    }

    #[test]
    fn legacy_and_workflow_traces_match_for_conditions_splits_waits_and_effects() {
        let def = sample_definition();
        let journey_id = Uuid::from_u128(1);
        let run_id = Uuid::from_u128(2);
        let mut observations = ParityObservations {
            entry_allowed: true,
            ..ParityObservations::default()
        };
        observations.conditions.insert("cond_1".to_string(), true);
        observations.wait_outcomes.push_back(WaitOutcome::Fire {
            reason: "timer".to_string(),
            label: "next".to_string(),
            event_id: None,
        });
        let divergences = compare_legacy_and_workflow(&def, journey_id, run_id, &observations);
        assert!(divergences.is_empty(), "{divergences:?}");
    }

    #[test]
    fn oracle_reports_model_rejections_as_divergences() {
        let def = json!({
            "name": "invalid wait reason",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "entry_node_id": "wait_1",
            "nodes": [
                {"id": "wait_1", "type": "wait_duration", "duration": "P1D"},
                {"id": "end_ok", "type": "end", "outcome": "completed"}
            ],
            "edges": [
                {"from": "wait_1", "to": "end_ok", "label": "matched"}
            ]
        });
        let mut observations = ParityObservations::default();
        observations.wait_outcomes.push_back(WaitOutcome::Fire {
            reason: "event".to_string(),
            label: "matched".to_string(),
            event_id: Some(Uuid::from_u128(9)),
        });
        let divergences = compare_legacy_and_workflow(
            &def,
            Uuid::from_u128(1),
            Uuid::from_u128(2),
            &observations,
        );
        assert!(!divergences.is_empty());
    }
}

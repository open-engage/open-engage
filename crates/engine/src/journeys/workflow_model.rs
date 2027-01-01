//! Pure journey graph model over the WF-001 durable workflow protocol.
//!
//! No IO, clocks or randomness live here: replay reconstructs journey state
//! from immutable revisions + append-only history events, and `decide`
//! returns the next single deterministic command. All persistence and side
//! effects are executed by the runtime inside the fenced workflow transaction.

use chrono::{DateTime, Utc};
use open_engage_storage::journeys::journey_workflow_spec_checksum;
use open_engage_storage::workflow::DefinitionRevisionRecord;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::segments::parse_duration_secs;

/// Legacy execution loop bound: at most this many node iterations per pass.
pub const MAX_NODE_STEPS: u32 = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelError(pub String);

impl ModelError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for ModelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ModelError {}

/// Deterministic run input recorded in `run_started` and proven on replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JourneyRunInput {
    pub journey_id: Uuid,
    pub user_id: String,
    pub entry_epoch: i32,
    pub trigger_type: String,
    pub started_at: DateTime<Utc>,
    pub context: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JourneyWait {
    pub node_id: String,
    pub wait_type: String,
    pub event_type: Option<String>,
    pub due_at: Option<DateTime<Utc>>,
}

/// Expected identity of a run when replaying its history.
#[derive(Debug, Clone)]
pub struct ReplayExpectation {
    pub run_id: Uuid,
    pub definition_id: Uuid,
    pub revision: i32,
    pub checksum_hex: String,
    pub started_at: DateTime<Utc>,
    pub input: JourneyRunInput,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayState {
    pub run_id: Uuid,
    pub journey_id: Uuid,
    pub revision: i32,
    pub input: JourneyRunInput,
    pub context: Value,
    pub current_node_id: Option<String>,
    pub entered: bool,
    pub entry_checked: bool,
    pub migrated: bool,
    pub status: String,
    pub end_reason: Option<String>,
    pub wait: Option<JourneyWait>,
    pub steps: u32,
    pub pending_failure: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JourneyEffect {
    Send { channel: String },
    Webhook,
    PartnerSync,
    UpdateAttribute,
    Goal,
}

impl JourneyEffect {
    pub fn kind(&self) -> &'static str {
        match self {
            JourneyEffect::Send { .. } => "send",
            JourneyEffect::Webhook => "webhook",
            JourneyEffect::PartnerSync => "partner_sync",
            JourneyEffect::UpdateAttribute => "update_attribute",
            JourneyEffect::Goal => "goal",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum JourneyCommand {
    EvaluateEntry {
        rule: Option<Value>,
    },
    EnterNode {
        node_id: String,
    },
    EvaluateCondition {
        node_id: String,
        rule: Option<Value>,
    },
    SelectSplit {
        node_id: String,
        variants: Vec<(String, i64)>,
    },
    ScheduleWait {
        node_id: String,
        wait_type: String,
        event_type: Option<String>,
        delay_secs: Option<i64>,
    },
    ExecuteEffect {
        node_id: String,
        effect: JourneyEffect,
    },
    CompleteRun {
        node_id: String,
        outcome: String,
    },
    FailRun {
        node_id: Option<String>,
        reason: String,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunStartedPayload {
    definition_id: Uuid,
    revision: i32,
    checksum: String,
    input: JourneyRunInput,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunMigratedPayload {
    context: Value,
    current_node_id: Option<String>,
    status: String,
    waiting_on: Option<JourneyWait>,
    started_at: DateTime<Utc>,
    entry_checked: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryEvaluatedPayload {
    allowed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeEnteredPayload {
    node_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConditionEvaluatedPayload {
    node_id: String,
    label: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SplitSelectedPayload {
    node_id: String,
    choice: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitScheduledPayload {
    node_id: String,
    wait_type: String,
    event_type: Option<String>,
    due_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitRescheduledPayload {
    node_id: String,
    due_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitFiredPayload {
    node_id: String,
    reason: String,
    label: String,
    event_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivityCompletedPayload {
    node_id: String,
    activity_kind: String,
    context_patch: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivityFailedPayload {
    node_id: String,
    reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunCompletedPayload {
    status: String,
    reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunReasonPayload {
    reason: String,
}

fn parse_payload<T: for<'de> Deserialize<'de>>(
    event: &str,
    payload: &Value,
) -> Result<T, ModelError> {
    serde_json::from_value(payload.clone())
        .map_err(|error| ModelError::new(format!("invalid {event} payload: {error}")))
}

fn require_object(value: &Value, what: &str) -> Result<(), ModelError> {
    if value.is_object() {
        Ok(())
    } else {
        Err(ModelError::new(format!("{what} must be a JSON object")))
    }
}

fn require_status(state: &ReplayState, allowed: &[&str], event: &str) -> Result<(), ModelError> {
    if allowed.contains(&state.status.as_str()) {
        Ok(())
    } else {
        Err(ModelError::new(format!(
            "event {event} not allowed while status is {}",
            state.status
        )))
    }
}

fn require_node_type(
    def: &Value,
    node_id: &str,
    expected: &[&str],
    event: &str,
) -> Result<(), ModelError> {
    let Some(node) = super::decisions::node_by_id(def, node_id) else {
        return Err(ModelError::new(format!(
            "event {event} references missing node {node_id}"
        )));
    };
    let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
    if expected.contains(&ty) {
        Ok(())
    } else {
        Err(ModelError::new(format!(
            "event {event} node {node_id} has unexpected type {ty}"
        )))
    }
}

fn is_activity_type(ty: &str) -> bool {
    matches!(
        ty,
        "send_email"
            | "send_sms"
            | "send_push"
            | "send_in_app"
            | "webhook"
            | "partner_sync"
            | "update_attribute"
            | "goal"
    )
}

fn require_current(state: &ReplayState, node_id: &str, event: &str) -> Result<(), ModelError> {
    if state.current_node_id.as_deref() == Some(node_id) {
        Ok(())
    } else {
        Err(ModelError::new(format!(
            "event {event} node {node_id} does not match current node {:?}",
            state.current_node_id
        )))
    }
}

fn require_nonempty(value: &str, what: &str) -> Result<(), ModelError> {
    if value.trim().is_empty() {
        Err(ModelError::new(format!("{what} must be non-empty")))
    } else {
        Ok(())
    }
}

fn resolve_edge(state: &mut ReplayState, def: &Value, node_id: &str, label: &str) {
    match super::decisions::next_node(def, node_id, label) {
        Some(next) => {
            state.current_node_id = Some(next);
            state.entered = false;
        }
        None => {
            state.pending_failure = Some("error".to_string());
        }
    }
}

/// Validate the immutable WF-001 revision against the journey workflow spec.
/// Returns the pinned legacy journey definition.
pub fn validate_journey_revision(
    definition_id: Uuid,
    revision: i32,
    record: &DefinitionRevisionRecord,
) -> Result<Value, ModelError> {
    if record.kind != "journey" {
        return Err(ModelError::new(format!(
            "workflow revision kind {} is not journey",
            record.kind
        )));
    }
    if record.definition_id != definition_id || record.revision != revision {
        return Err(ModelError::new(
            "workflow revision identity does not match run".to_string(),
        ));
    }
    let spec = &record.spec;
    let schema_version = spec.get("schema_version").and_then(Value::as_u64);
    let kind = spec.get("kind").and_then(Value::as_str);
    let spec_journey = spec.get("journey_id").and_then(Value::as_str);
    let spec_revision = spec.get("revision").and_then(Value::as_i64);
    if schema_version != Some(1)
        || kind != Some("journey")
        || spec_journey != Some(definition_id.to_string().as_str())
        || spec_revision != Some(i64::from(revision))
    {
        return Err(ModelError::new(
            "journey workflow spec identity mismatch".to_string(),
        ));
    }
    let computed = journey_workflow_spec_checksum(spec)
        .map_err(|error| ModelError::new(format!("spec checksum failed: {error}")))?;
    if computed != record.checksum {
        return Err(ModelError::new(
            "journey workflow spec checksum mismatch".to_string(),
        ));
    }
    let definition = spec
        .get("definition")
        .filter(|value| value.is_object())
        .cloned()
        .ok_or_else(|| ModelError::new("journey workflow spec definition missing".to_string()))?;
    Ok(definition)
}

/// Replay one history event, strictly validating sequence-sensitive state.
/// `state == None` is only valid for the first `run_started` event.
pub fn apply_event(
    def: &Value,
    state: Option<ReplayState>,
    expectation: &ReplayExpectation,
    seq: i64,
    kind: &str,
    payload: &Value,
) -> Result<ReplayState, ModelError> {
    let Some(mut state) = state else {
        if seq != 1 {
            return Err(ModelError::new(
                "history must start at seq 1".to_string(),
            ));
        }
        if kind != "run_started" {
            return Err(ModelError::new(format!(
                "history seq 1 must be run_started, got {kind}"
            )));
        }
        let started: RunStartedPayload = parse_payload("run_started", payload)?;
        if started.definition_id != expectation.definition_id
            || started.revision != expectation.revision
        {
            return Err(ModelError::new(
                "run_started definition/revision does not match run".to_string(),
            ));
        }
        if started.checksum != expectation.checksum_hex {
            return Err(ModelError::new(
                "run_started checksum does not match revision".to_string(),
            ));
        }
        if started.input != expectation.input {
            return Err(ModelError::new(
                "run_started input does not match run input".to_string(),
            ));
        }
        if started.input.journey_id != expectation.definition_id {
            return Err(ModelError::new(
                "run input journey_id does not match definition".to_string(),
            ));
        }
        if started.input.started_at != expectation.started_at {
            return Err(ModelError::new(
                "run input started_at does not match run".to_string(),
            ));
        }
        require_object(&started.input.context, "run input context")?;
        let entry_node = def
            .get("entry_node_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let entry_checked = started.input.context.get("entry_checked").is_some();
        return Ok(ReplayState {
            run_id: expectation.run_id,
            journey_id: expectation.definition_id,
            revision: expectation.revision,
            context: started.input.context.clone(),
            input: started.input,
            current_node_id: Some(entry_node),
            entered: false,
            entry_checked,
            migrated: false,
            status: "running".to_string(),
            end_reason: None,
            wait: None,
            steps: 0,
            pending_failure: None,
        });
    };

    if kind == "run_started" {
        return Err(ModelError::new(
            "duplicate run_started history event".to_string(),
        ));
    }
    if kind == "run_migrated" && seq != 2 {
        return Err(ModelError::new(
            "run_migrated is only valid at seq 2".to_string(),
        ));
    }
    match kind {
        "run_migrated" => apply_run_migrated(def, &mut state, payload)?,
        "entry_evaluated" => {
            let p: EntryEvaluatedPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if state.entry_checked || state.entered || state.steps != 0 {
                return Err(ModelError::new(
                    "entry_evaluated out of order".to_string(),
                ));
            }
            if state.pending_failure.is_some() {
                return Err(ModelError::new(
                    "entry_evaluated after pending failure".to_string(),
                ));
            }
            require_object(&state.context, "run context")?;
            state.entry_checked = true;
            state.context["entry_checked"] = Value::Bool(true);
            if !p.allowed {
                state.status = "exited".to_string();
                state.end_reason = Some("entry_condition".to_string());
                state.entered = true;
            }
        }
        "node_entered" => {
            let p: NodeEnteredPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if state.entered || !state.entry_checked || state.pending_failure.is_some() {
                return Err(ModelError::new("node_entered out of order".to_string()));
            }
            require_current(&state, &p.node_id, kind)?;
            state.entered = true;
            state.steps = state.steps.saturating_add(1);
            if super::decisions::node_by_id(def, &p.node_id).is_none() {
                state.pending_failure = Some("error".to_string());
            }
        }
        "condition_evaluated" => {
            let p: ConditionEvaluatedPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if !state.entered || state.pending_failure.is_some() {
                return Err(ModelError::new(
                    "condition_evaluated out of order".to_string(),
                ));
            }
            require_current(&state, &p.node_id, kind)?;
            require_node_type(def, &p.node_id, &["condition"], kind)?;
            if p.label != "true" && p.label != "false" {
                return Err(ModelError::new(
                    "condition_evaluated label must be true or false".to_string(),
                ));
            }
            require_object(&state.context, "run context")?;
            state.context[p.node_id.as_str()] = Value::String(p.label.clone());
            resolve_edge(&mut state, def, &p.node_id, &p.label);
        }
        "split_selected" => {
            let p: SplitSelectedPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if !state.entered || state.pending_failure.is_some() {
                return Err(ModelError::new("split_selected out of order".to_string()));
            }
            require_current(&state, &p.node_id, kind)?;
            require_node_type(def, &p.node_id, &["ab_split"], kind)?;
            require_nonempty(&p.choice, "split choice")?;
            require_object(&state.context, "run context")?;
            state.context[p.node_id.as_str()] = Value::String(p.choice.clone());
            resolve_edge(&mut state, def, &p.node_id, &p.choice);
        }
        "wait_scheduled" => {
            let p: WaitScheduledPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if !state.entered || state.pending_failure.is_some() {
                return Err(ModelError::new("wait_scheduled out of order".to_string()));
            }
            require_current(&state, &p.node_id, kind)?;
            match p.wait_type.as_str() {
                "duration" => {
                    require_node_type(def, &p.node_id, &["wait_duration"], kind)?;
                    if p.due_at.is_none() || p.event_type.is_some() {
                        return Err(ModelError::new(
                            "duration wait requires due_at and no event_type".to_string(),
                        ));
                    }
                }
                "event" => {
                    require_node_type(def, &p.node_id, &["wait_until_event"], kind)?;
                    let event_type = p.event_type.as_deref().unwrap_or("");
                    require_nonempty(event_type, "event wait type")?;
                }
                other => {
                    return Err(ModelError::new(format!(
                        "unknown wait_type {other} in wait_scheduled"
                    )))
                }
            }
            state.status = "waiting".to_string();
            state.wait = Some(JourneyWait {
                node_id: p.node_id,
                wait_type: p.wait_type,
                event_type: p.event_type,
                due_at: p.due_at,
            });
            state.steps = 0;
            state.entered = true;
        }
        "wait_rescheduled" => {
            let p: WaitRescheduledPayload = parse_payload(kind, payload)?;
            require_status(&state, &["waiting"], kind)?;
            let Some(wait) = state.wait.as_mut() else {
                return Err(ModelError::new(
                    "wait_rescheduled without active wait".to_string(),
                ));
            };
            if wait.node_id != p.node_id {
                return Err(ModelError::new(
                    "wait_rescheduled node does not match wait".to_string(),
                ));
            }
            wait.due_at = Some(p.due_at);
        }
        "wait_fired" => {
            let p: WaitFiredPayload = parse_payload(kind, payload)?;
            require_status(&state, &["waiting"], kind)?;
            let Some(wait) = state.wait.take() else {
                return Err(ModelError::new("wait_fired without active wait".to_string()));
            };
            if wait.node_id != p.node_id {
                return Err(ModelError::new(
                    "wait_fired node does not match active wait".to_string(),
                ));
            }
            require_nonempty(&p.label, "wait_fired label")?;
            match wait.wait_type.as_str() {
                "duration" => {
                    if p.reason != "timer" {
                        return Err(ModelError::new(format!(
                            "duration wait cannot fire with reason {}",
                            p.reason
                        )));
                    }
                }
                "event" => {
                    if p.reason != "event" && p.reason != "timeout" {
                        return Err(ModelError::new(format!(
                            "event wait cannot fire with reason {}",
                            p.reason
                        )));
                    }
                }
                other => {
                    return Err(ModelError::new(format!(
                        "unknown active wait_type {other}"
                    )))
                }
            }
            if p.reason == "event" && p.event_id.is_none() {
                return Err(ModelError::new(
                    "event wait_fired requires event_id".to_string(),
                ));
            }
            state.status = "running".to_string();
            state.steps = 0;
            state.entered = true;
            state.current_node_id = Some(p.node_id.clone());
            resolve_edge(&mut state, def, &p.node_id, &p.label);
        }
        "activity_completed" => {
            let p: ActivityCompletedPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if !state.entered || state.pending_failure.is_some() {
                return Err(ModelError::new(
                    "activity_completed out of order".to_string(),
                ));
            }
            require_current(&state, &p.node_id, kind)?;
            let node = super::decisions::node_by_id(def, &p.node_id)
                .ok_or_else(|| ModelError::new("activity node missing".to_string()))?;
            let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
            if !is_activity_type(ty) {
                return Err(ModelError::new(format!(
                    "activity_completed on non-activity node {ty}"
                )));
            }
            require_nonempty(&p.activity_kind, "activity_kind")?;
            if let Some(patch) = &p.context_patch {
                require_object(patch, "activity context_patch")?;
                require_object(&state.context, "run context")?;
                if let (Some(target), Some(patch)) =
                    (state.context.as_object_mut(), patch.as_object())
                {
                    for (key, value) in patch {
                        target.insert(key.clone(), value.clone());
                    }
                }
            }
            state.entered = true;
            resolve_edge(&mut state, def, &p.node_id, "next");
            if state.pending_failure.is_none() {
                state.entered = false;
            }
        }
        "activity_failed" => {
            let p: ActivityFailedPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running"], kind)?;
            if !state.entered || state.pending_failure.is_some() {
                return Err(ModelError::new("activity_failed out of order".to_string()));
            }
            require_current(&state, &p.node_id, kind)?;
            let node = super::decisions::node_by_id(def, &p.node_id)
                .ok_or_else(|| ModelError::new("activity node missing".to_string()))?;
            let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
            if !is_activity_type(ty) {
                return Err(ModelError::new(format!(
                    "activity_failed on non-activity node {ty}"
                )));
            }
            require_nonempty(&p.reason, "activity failure reason")?;
            state.pending_failure = Some(p.reason);
        }
        "run_completed" => {
            let p: RunCompletedPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running", "waiting"], kind)?;
            if p.status != "completed" && p.status != "exited" {
                return Err(ModelError::new(format!(
                    "run_completed status must be completed or exited, got {}",
                    p.status
                )));
            }
            require_nonempty(&p.reason, "run completion reason")?;
            state.status = p.status;
            state.end_reason = Some(p.reason);
            state.wait = None;
            state.entered = true;
        }
        "run_exited" => {
            let p: RunReasonPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running", "waiting"], kind)?;
            require_nonempty(&p.reason, "run exit reason")?;
            state.status = "exited".to_string();
            state.end_reason = Some(p.reason);
            state.wait = None;
            state.entered = true;
        }
        "run_failed" => {
            let p: RunReasonPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running", "waiting"], kind)?;
            require_nonempty(&p.reason, "run failure reason")?;
            state.status = "failed".to_string();
            state.end_reason = Some(p.reason);
            state.wait = None;
            state.entered = true;
        }
        "run_cancelled" => {
            let p: RunReasonPayload = parse_payload(kind, payload)?;
            require_status(&state, &["running", "waiting"], kind)?;
            require_nonempty(&p.reason, "run cancel reason")?;
            state.status = "cancelled".to_string();
            state.end_reason = Some(p.reason);
            state.wait = None;
            state.entered = true;
        }
        other => {
            return Err(ModelError::new(format!("unknown journey event {other}")));
        }
    }
    Ok(state)
}

fn apply_run_migrated(
    def: &Value,
    state: &mut ReplayState,
    payload: &Value,
) -> Result<(), ModelError> {
    require_status(state, &["running"], "run_migrated")?;
    if state.migrated || state.entered || state.steps != 0 {
        return Err(ModelError::new("run_migrated out of order".to_string()));
    }
    let p: RunMigratedPayload = parse_payload("run_migrated", payload)?;
    if p.started_at != state.input.started_at {
        return Err(ModelError::new(
            "run_migrated started_at does not match run".to_string(),
        ));
    }
    require_object(&p.context, "run_migrated context")?;
    match p.status.as_str() {
        "running" => {
            let node = p.current_node_id.ok_or_else(|| {
                ModelError::new("run_migrated running run missing current_node_id".to_string())
            })?;
            require_nonempty(&node, "run_migrated current_node_id")?;
            state.current_node_id = Some(node);
            state.wait = None;
            state.entered = false;
        }
        "waiting" => {
            let current = p
                .current_node_id
                .or_else(|| p.waiting_on.as_ref().map(|w| w.node_id.clone()))
                .ok_or_else(|| {
                    ModelError::new("run_migrated waiting run missing current node".to_string())
                })?;
            if let Some(wait) = &p.waiting_on {
                if wait.node_id != current {
                    return Err(ModelError::new(
                        "run_migrated wait node does not match current node".to_string(),
                    ));
                }
                match wait.wait_type.as_str() {
                    "duration" => {
                        if wait.due_at.is_none() || wait.event_type.is_some() {
                            return Err(ModelError::new(
                                "run_migrated duration wait invalid".to_string(),
                            ));
                        }
                    }
                    "event" => {
                        let event_type = wait.event_type.as_deref().unwrap_or("");
                        require_nonempty(event_type, "run_migrated wait event_type")?;
                    }
                    other => {
                        return Err(ModelError::new(format!(
                            "run_migrated unknown wait_type {other}"
                        )))
                    }
                }
            }
            state.current_node_id = Some(current);
            state.wait = p.waiting_on;
            state.entered = true;
        }
        other => {
            return Err(ModelError::new(format!(
                "run_migrated status must be running or waiting, got {other}"
            )))
        }
    }
    state.context = p.context;
    state.entry_checked = p.entry_checked;
    state.migrated = true;
    state.steps = 0;
    state.pending_failure = None;
    state.end_reason = None;
    state.status = p.status;
    let _ = def;
    Ok(())
}

/// Pure next decision for the current replay state.
pub fn decide(def: &Value, state: &ReplayState) -> Option<JourneyCommand> {
    if state.status != "running" {
        return None;
    }
    if !state.entry_checked {
        if state.entered || state.steps != 0 || state.pending_failure.is_some() {
            return None;
        }
        let rule = def
            .get("entry_conditions")
            .filter(|value| !value.is_null())
            .cloned();
        return Some(JourneyCommand::EvaluateEntry { rule });
    }
    if let Some(reason) = &state.pending_failure {
        return Some(JourneyCommand::FailRun {
            node_id: state.current_node_id.clone(),
            reason: reason.clone(),
        });
    }
    if !state.entered {
        if state.steps >= MAX_NODE_STEPS {
            return Some(JourneyCommand::FailRun {
                node_id: state.current_node_id.clone(),
                reason: "error".to_string(),
            });
        }
        return Some(JourneyCommand::EnterNode {
            node_id: state.current_node_id.clone().unwrap_or_default(),
        });
    }
    let node_id = state.current_node_id.clone().unwrap_or_default();
    let Some(node) = super::decisions::node_by_id(def, &node_id) else {
        return Some(JourneyCommand::FailRun {
            node_id: Some(node_id),
            reason: "error".to_string(),
        });
    };
    let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
    match ty {
        "wait_duration" => {
            let secs = node
                .get("duration")
                .and_then(Value::as_str)
                .and_then(parse_duration_secs)
                .unwrap_or(0);
            Some(JourneyCommand::ScheduleWait {
                node_id,
                wait_type: "duration".to_string(),
                event_type: None,
                delay_secs: Some(secs),
            })
        }
        "wait_until_event" => {
            let event_type = node
                .get("event")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let delay_secs = node
                .get("timeout")
                .and_then(Value::as_str)
                .and_then(parse_duration_secs);
            Some(JourneyCommand::ScheduleWait {
                node_id,
                wait_type: "event".to_string(),
                event_type: Some(event_type),
                delay_secs,
            })
        }
        "condition" => Some(JourneyCommand::EvaluateCondition {
            node_id,
            rule: node.get("rule").cloned(),
        }),
        "ab_split" => {
            let variants = node
                .get("variants")
                .and_then(Value::as_array)
                .map(|list| {
                    list.iter()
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
                .unwrap_or_default();
            Some(JourneyCommand::SelectSplit {
                node_id,
                variants,
            })
        }
        "send_email" | "send_sms" | "send_push" | "send_in_app" => {
            let channel = match ty {
                "send_email" => "email",
                "send_sms" => "sms",
                "send_push" => "push",
                _ => "in_app",
            };
            Some(JourneyCommand::ExecuteEffect {
                node_id,
                effect: JourneyEffect::Send {
                    channel: channel.to_string(),
                },
            })
        }
        "webhook" => Some(JourneyCommand::ExecuteEffect {
            node_id,
            effect: JourneyEffect::Webhook,
        }),
        "partner_sync" => Some(JourneyCommand::ExecuteEffect {
            node_id,
            effect: JourneyEffect::PartnerSync,
        }),
        "update_attribute" => Some(JourneyCommand::ExecuteEffect {
            node_id,
            effect: JourneyEffect::UpdateAttribute,
        }),
        "goal" => Some(JourneyCommand::ExecuteEffect {
            node_id,
            effect: JourneyEffect::Goal,
        }),
        "end" => Some(JourneyCommand::CompleteRun {
            node_id,
            outcome: node
                .get("outcome")
                .and_then(Value::as_str)
                .unwrap_or("completed")
                .to_string(),
        }),
        _ => Some(JourneyCommand::FailRun {
            node_id: Some(node_id),
            reason: "error".to_string(),
        }),
    }
}

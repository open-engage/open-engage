//! Pure workflow definition, history, retry and deterministic replay core.
//!
//! No IO, clocks or randomness live here: `decide` is a pure function of the
//! pinned definition revision, input, history and an injected decision time.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use open_engage_domain::canonical::canonicalize;
use open_engage_storage::durable::{backoff_delay, BackoffPolicy};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::ingestion::{is_classified_key, strip_classified_value};

pub const MAX_DEFINITION_BYTES: usize = 262_144;
pub const MAX_HISTORY_PAYLOAD_BYTES: usize = 65_536;
pub const MAX_ACTIVITY_INPUT_BYTES: usize = 32_768;
pub const MAX_STEPS: usize = 128;
pub const MAX_TIMER_DELAY_SECS: u64 = 31_536_000;
pub const MAX_REASON_CHARS: usize = 256;
const MAX_RETRY_ATTEMPTS: i32 = 50;
const MAX_RETRY_BASE_MS: u64 = 3_600_000;
const MAX_RETRY_CAP_MS: u64 = 86_400_000;
const ENTRY_EPOCH: i32 = 1;

const SENSITIVE_KEY_FRAGMENTS: [&str; 15] = [
    "password",
    "passwd",
    "token",
    "secret",
    "authorization",
    "cookie",
    "api_key",
    "apikey",
    "master_key",
    "pii_hash_key",
    "credit_card",
    "card_number",
    "private_key",
    "cvv",
    "cvc",
];

/// Typed, sanitized workflow error with stable codes and explicit retryability.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowError {
    #[error("invalid input: {detail} ({code})")]
    InvalidInput { code: &'static str, detail: String },
    #[error("not found: {detail} ({code})")]
    NotFound { code: &'static str, detail: String },
    #[error("conflict: {detail} ({code})")]
    Conflict { code: &'static str, detail: String },
    #[error("stale lease for {resource} {id}")]
    StaleLease { resource: &'static str, id: String },
    #[error("replay mismatch for run {run_id} at seq {seq}: expected {expected}, got {actual}")]
    ReplayMismatch {
        run_id: Uuid,
        seq: i64,
        expected: String,
        actual: String,
    },
    #[error("database error")]
    Db { retryable: bool },
    #[error("history limit exceeded for run {run_id} (limit {limit})")]
    HistoryLimit { run_id: Uuid, limit: usize },
}

impl WorkflowError {
    pub fn code(&self) -> &'static str {
        match self {
            WorkflowError::InvalidInput { code, .. }
            | WorkflowError::NotFound { code, .. }
            | WorkflowError::Conflict { code, .. } => code,
            WorkflowError::StaleLease { .. } => "workflow.stale_lease",
            WorkflowError::ReplayMismatch { .. } => "workflow.replay_mismatch",
            WorkflowError::Db { .. } => "workflow.db_error",
            WorkflowError::HistoryLimit { .. } => "workflow.history_limit_exceeded",
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            WorkflowError::Db { retryable } => *retryable,
            WorkflowError::StaleLease { .. } => true,
            WorkflowError::InvalidInput { .. }
            | WorkflowError::NotFound { .. }
            | WorkflowError::Conflict { .. }
            | WorkflowError::ReplayMismatch { .. }
            | WorkflowError::HistoryLimit { .. } => false,
        }
    }

    /// Short safe run-failure reason recorded in `RunFailed` history.
    pub fn failure_reason(&self) -> &'static str {
        match self {
            WorkflowError::ReplayMismatch { .. } => "replay_mismatch",
            WorkflowError::HistoryLimit { .. } => "history_limit_exceeded",
            WorkflowError::StaleLease { .. } => "stale_lease",
            WorkflowError::Db { .. } => "storage_error",
            WorkflowError::InvalidInput { code, .. }
            | WorkflowError::NotFound { code, .. }
            | WorkflowError::Conflict { code, .. } => match *code {
                "workflow.payload_too_large" | "runtime.invalid_payload_size" => {
                    "payload_too_large"
                }
                "workflow.invalid_correlation_id" => "invalid_correlation_id",
                "workflow.invalid_run_status" => "invalid_run_status",
                "workflow.revision_not_found" => "missing_revision",
                "workflow.run_not_found" => "missing_run",
                "workflow.revision_checksum_mismatch" => "checksum_mismatch",
                "workflow.constraint_violation" => "constraint_violation",
                "workflow.unknown_history_kind" => "unknown_history_kind",
                "workflow.conflict" => "conflict",
                "workflow.not_found" => "not_found",
                _ => "runtime_error",
            },
        }
    }

    pub(crate) fn invalid(code: &'static str, detail: impl Into<String>) -> Self {
        WorkflowError::InvalidInput {
            code,
            detail: detail.into(),
        }
    }

    pub(crate) fn not_found(code: &'static str, detail: impl Into<String>) -> Self {
        WorkflowError::NotFound {
            code,
            detail: detail.into(),
        }
    }

    pub(crate) fn conflict(code: &'static str, detail: impl Into<String>) -> Self {
        WorkflowError::Conflict {
            code,
            detail: detail.into(),
        }
    }

    fn mismatch(
        run_id: Uuid,
        seq: i64,
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> Self {
        WorkflowError::ReplayMismatch {
            run_id,
            seq,
            expected: expected.into(),
            actual: actual.into(),
        }
    }
}

/// Forward-compatible history event kind vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HistoryKind {
    RunStarted,
    NodeEntered,
    TimerScheduled,
    TimerFired,
    WaitScheduled,
    SignalReceived,
    ActivityScheduled,
    ActivityCompleted,
    ActivityFailed,
    RunCompleted,
    RunFailed,
    RunCancelled,
    ReplayMismatch,
}

impl HistoryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            HistoryKind::RunStarted => "run_started",
            HistoryKind::NodeEntered => "node_entered",
            HistoryKind::TimerScheduled => "timer_scheduled",
            HistoryKind::TimerFired => "timer_fired",
            HistoryKind::WaitScheduled => "wait_scheduled",
            HistoryKind::SignalReceived => "signal_received",
            HistoryKind::ActivityScheduled => "activity_scheduled",
            HistoryKind::ActivityCompleted => "activity_completed",
            HistoryKind::ActivityFailed => "activity_failed",
            HistoryKind::RunCompleted => "run_completed",
            HistoryKind::RunFailed => "run_failed",
            HistoryKind::RunCancelled => "run_cancelled",
            HistoryKind::ReplayMismatch => "replay_mismatch",
        }
    }

    pub fn parse(value: &str) -> Result<Self, WorkflowError> {
        match value {
            "run_started" => Ok(HistoryKind::RunStarted),
            "node_entered" => Ok(HistoryKind::NodeEntered),
            "timer_scheduled" => Ok(HistoryKind::TimerScheduled),
            "timer_fired" => Ok(HistoryKind::TimerFired),
            "wait_scheduled" => Ok(HistoryKind::WaitScheduled),
            "signal_received" => Ok(HistoryKind::SignalReceived),
            "activity_scheduled" => Ok(HistoryKind::ActivityScheduled),
            "activity_completed" => Ok(HistoryKind::ActivityCompleted),
            "activity_failed" => Ok(HistoryKind::ActivityFailed),
            "run_completed" => Ok(HistoryKind::RunCompleted),
            "run_failed" => Ok(HistoryKind::RunFailed),
            "run_cancelled" => Ok(HistoryKind::RunCancelled),
            "replay_mismatch" => Ok(HistoryKind::ReplayMismatch),
            _ => Err(WorkflowError::invalid(
                "workflow.unknown_history_kind",
                "unknown history event kind",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEvent {
    pub seq: i64,
    pub kind: HistoryKind,
    pub command_id: Option<Uuid>,
    pub payload: Value,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    Running,
    Waiting,
    Completed,
    Exited,
    Cancelled,
    Failed,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            RunStatus::Running => "running",
            RunStatus::Waiting => "waiting",
            RunStatus::Completed => "completed",
            RunStatus::Exited => "exited",
            RunStatus::Cancelled => "cancelled",
            RunStatus::Failed => "failed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "running" => Some(RunStatus::Running),
            "waiting" => Some(RunStatus::Waiting),
            "completed" => Some(RunStatus::Completed),
            "exited" => Some(RunStatus::Exited),
            "cancelled" => Some(RunStatus::Cancelled),
            "failed" => Some(RunStatus::Failed),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RunStatus::Completed | RunStatus::Exited | RunStatus::Cancelled | RunStatus::Failed
        )
    }
}

/// Retry policy recorded in the definition revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    pub max_attempts: i32,
    pub base_ms: u64,
    pub cap_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_ms: 1_000,
            cap_ms: 60_000,
        }
    }
}

impl RetryPolicy {
    pub fn validate(&self) -> Result<(), WorkflowError> {
        if !(1..=MAX_RETRY_ATTEMPTS).contains(&self.max_attempts)
            || !(1..=MAX_RETRY_BASE_MS).contains(&self.base_ms)
            || self.cap_ms < self.base_ms
            || self.cap_ms > MAX_RETRY_CAP_MS
        {
            return Err(WorkflowError::invalid(
                "workflow.invalid_retry_policy",
                "retry policy is outside allowed bounds",
            ));
        }
        Ok(())
    }
}

/// Deterministic exponential backoff delegated to DUR-001's shared policy.
pub fn retry_delay_ms(attempt: i32, policy: &RetryPolicy) -> u64 {
    let delay = backoff_delay(
        attempt,
        BackoffPolicy {
            base: std::time::Duration::from_millis(policy.base_ms),
            cap: std::time::Duration::from_millis(policy.cap_ms),
        },
    );
    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)
}

fn is_secret_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    if SENSITIVE_KEY_FRAGMENTS
        .iter()
        .any(|fragment| lower.contains(fragment))
    {
        return true;
    }
    lower
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .any(|segment| segment == "card")
}

fn is_sensitive_key(key: &str) -> bool {
    is_classified_key(key) || is_secret_key(key)
}

fn contains_sensitive_key(value: &Value) -> bool {
    let mut pending = vec![value];
    while let Some(node) = pending.pop() {
        match node {
            Value::Object(map) => {
                for (key, child) in map {
                    if is_sensitive_key(key) {
                        return true;
                    }
                    pending.push(child);
                }
            }
            Value::Array(items) => pending.extend(items),
            _ => {}
        }
    }
    false
}

fn strip_sensitive_recursive(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut result = serde_json::Map::new();
            for (key, child) in map {
                if !is_sensitive_key(key) {
                    result.insert(key.clone(), strip_sensitive_recursive(child));
                }
            }
            Value::Object(result)
        }
        Value::Array(items) => Value::Array(items.iter().map(strip_sensitive_recursive).collect()),
        other => other.clone(),
    }
}

/// Remove PII-classified and secret-style keys recursively before persistence.
pub fn strip_sensitive_value(value: &Value) -> Value {
    let classified = strip_classified_value(value);
    strip_sensitive_recursive(&classified)
}

/// Correlation identifiers must be safe bounded labels for logs and indexes.
pub fn valid_correlation_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

/// Extract a validated correlation id from `correlation_id` or `trace_id`.
pub fn extract_correlation_id(payload: &Value) -> Option<String> {
    for key in ["correlation_id", "trace_id"] {
        if let Some(raw) = payload.get(key).and_then(Value::as_str) {
            if valid_correlation_id(raw) {
                return Some(raw.to_string());
            }
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum StepSpec {
    Timer {
        id: String,
        delay_secs: u64,
        next: String,
    },
    Signal {
        id: String,
        signal_name: String,
        next: String,
    },
    Activity {
        id: String,
        activity_kind: String,
        #[serde(default = "empty_object")]
        input: Value,
        next: String,
    },
    Complete {
        id: String,
        #[serde(default = "default_complete_reason")]
        reason: String,
    },
    Fail {
        id: String,
        reason: String,
    },
}

fn empty_object() -> Value {
    Value::Object(Default::default())
}

fn default_complete_reason() -> String {
    "completed".to_string()
}

impl StepSpec {
    pub fn id(&self) -> &str {
        match self {
            StepSpec::Timer { id, .. }
            | StepSpec::Signal { id, .. }
            | StepSpec::Activity { id, .. }
            | StepSpec::Complete { id, .. }
            | StepSpec::Fail { id, .. } => id,
        }
    }

    pub fn next(&self) -> Option<&str> {
        match self {
            StepSpec::Timer { next, .. }
            | StepSpec::Signal { next, .. }
            | StepSpec::Activity { next, .. } => Some(next),
            StepSpec::Complete { .. } | StepSpec::Fail { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowSpec {
    pub schema_version: u32,
    pub kind: String,
    pub start: String,
    pub steps: Vec<StepSpec>,
    #[serde(default)]
    pub retry: RetryPolicy,
}

impl WorkflowSpec {
    pub fn step(&self, id: &str) -> Option<&StepSpec> {
        self.steps.iter().find(|step| step.id() == id)
    }

    pub fn validate(&self) -> Result<(), WorkflowError> {
        if self.schema_version != 1 {
            return Err(WorkflowError::invalid(
                "workflow.unsupported_schema_version",
                "only schema_version 1 is supported",
            ));
        }
        if !valid_identifier(&self.kind, 64) {
            return Err(WorkflowError::invalid(
                "workflow.invalid_spec",
                "kind must be a lowercase identifier",
            ));
        }
        self.retry.validate()?;
        if self.steps.is_empty() || self.steps.len() > MAX_STEPS {
            return Err(WorkflowError::invalid(
                "workflow.invalid_spec",
                "steps must be between 1 and 128 entries",
            ));
        }

        let mut by_id: HashMap<&str, &StepSpec> = HashMap::with_capacity(self.steps.len());
        for step in &self.steps {
            let id = step.id();
            if !valid_node_id(id) {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "step id must be a non-empty bounded identifier",
                ));
            }
            if by_id.insert(id, step).is_some() {
                return Err(WorkflowError::invalid(
                    "workflow.duplicate_step_id",
                    format!("duplicate step id {id}"),
                ));
            }
            validate_step(step)?;
        }

        if !by_id.contains_key(self.start.as_str()) {
            return Err(WorkflowError::invalid(
                "workflow.unknown_step",
                "start step is not defined",
            ));
        }
        for step in &self.steps {
            if let Some(next) = step.next() {
                if !by_id.contains_key(next) {
                    return Err(WorkflowError::invalid(
                        "workflow.unknown_step",
                        format!("step {} points to unknown next step", step.id()),
                    ));
                }
                if next == step.id() {
                    return Err(WorkflowError::invalid(
                        "workflow.invalid_step_graph",
                        "step cannot point to itself",
                    ));
                }
            }
        }

        let mut visited: HashSet<&str> = HashSet::new();
        let mut current = self.start.as_str();
        loop {
            if !visited.insert(current) {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_step_graph",
                    "step graph contains a cycle",
                ));
            }
            let Some(step) = by_id.get(current) else {
                return Err(WorkflowError::invalid(
                    "workflow.unknown_step",
                    "step graph references an unknown step",
                ));
            };
            match step.next() {
                Some(next) => current = next,
                None => break,
            }
        }
        if visited.len() != self.steps.len() {
            return Err(WorkflowError::invalid(
                "workflow.unreachable_step",
                "all steps must be reachable from start",
            ));
        }
        Ok(())
    }
}

fn validate_step(step: &StepSpec) -> Result<(), WorkflowError> {
    match step {
        StepSpec::Timer { delay_secs, .. } => {
            if *delay_secs > MAX_TIMER_DELAY_SECS {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "timer delay_secs exceeds one year",
                ));
            }
        }
        StepSpec::Signal { signal_name, .. } => {
            if signal_name.trim().is_empty() || signal_name.chars().count() > 128 {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "signal_name must be 1..=128 characters",
                ));
            }
        }
        StepSpec::Activity {
            activity_kind,
            input,
            ..
        } => {
            if !valid_identifier(activity_kind, 64) {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "activity_kind must be a lowercase identifier",
                ));
            }
            let canonical = canonicalize(input).map_err(|_| {
                WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "activity input is not canonical JSON",
                )
            })?;
            if canonical.as_bytes().len() > MAX_ACTIVITY_INPUT_BYTES {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "activity input exceeds 32 KiB",
                ));
            }
        }
        StepSpec::Complete { reason, .. } | StepSpec::Fail { reason, .. } => {
            if !valid_reason(reason) {
                return Err(WorkflowError::invalid(
                    "workflow.invalid_spec",
                    "reason must be 1..=256 characters",
                ));
            }
        }
    }
    Ok(())
}

fn valid_identifier(value: &str, max_len: usize) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && value.len() <= max_len
        && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
}

fn valid_node_id(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= 128
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | ':'))
}

fn valid_reason(value: &str) -> bool {
    !value.trim().is_empty() && value.chars().count() <= MAX_REASON_CHARS
}

fn normalized_checksum(spec: &WorkflowSpec) -> Result<[u8; 32], WorkflowError> {
    let value = serde_json::to_value(spec)
        .map_err(|_| WorkflowError::invalid("workflow.invalid_spec", "spec is not serializable"))?;
    let canonical = canonicalize(&value).map_err(|_| {
        WorkflowError::invalid("workflow.invalid_spec", "spec is not canonical JSON")
    })?;
    Ok(Sha256::digest(canonical.as_bytes()).into())
}

#[derive(Debug, Clone)]
pub struct ParsedDefinition {
    pub spec: WorkflowSpec,
    pub checksum: [u8; 32],
}

/// Validate a definition spec against a definition kind and compute its checksum.
pub fn parse_definition(
    spec: &Value,
    expected_kind: &str,
) -> Result<ParsedDefinition, WorkflowError> {
    let raw = canonicalize(spec).map_err(|_| {
        WorkflowError::invalid("workflow.invalid_spec", "spec is not canonical JSON")
    })?;
    if raw.as_bytes().len() > MAX_DEFINITION_BYTES {
        return Err(WorkflowError::invalid(
            "workflow.definition_too_large",
            "definition exceeds 256 KiB",
        ));
    }
    if contains_sensitive_key(spec) {
        return Err(WorkflowError::invalid(
            "workflow.classified_pii_not_allowed",
            "definition must not contain classified or sensitive keys",
        ));
    }
    let parsed: WorkflowSpec = serde_json::from_value(spec.clone())
        .map_err(|_| WorkflowError::invalid("workflow.invalid_spec", "spec shape is invalid"))?;
    if parsed.schema_version != 1 {
        return Err(WorkflowError::invalid(
            "workflow.unsupported_schema_version",
            "only schema_version 1 is supported",
        ));
    }
    parsed.validate()?;
    if parsed.kind != expected_kind {
        return Err(WorkflowError::invalid(
            "workflow.kind_mismatch",
            "definition revision kind must match its definition kind",
        ));
    }
    let checksum = normalized_checksum(&parsed)?;
    Ok(ParsedDefinition {
        spec: parsed,
        checksum,
    })
}

/// Checksum over normalized canonical definition JSON.
pub fn definition_checksum(spec: &Value) -> Result<[u8; 32], WorkflowError> {
    let parsed: WorkflowSpec = serde_json::from_value(spec.clone())
        .map_err(|_| WorkflowError::invalid("workflow.invalid_spec", "spec shape is invalid"))?;
    normalized_checksum(&parsed)
}

/// New revisions must keep the definition kind and schema version.
pub fn validate_revision_compatibility(
    previous: &WorkflowSpec,
    next: &WorkflowSpec,
) -> Result<(), WorkflowError> {
    if previous.schema_version != 1 || next.schema_version != 1 {
        return Err(WorkflowError::invalid(
            "workflow.unsupported_schema_version",
            "revision schema version is incompatible",
        ));
    }
    if previous.kind != next.kind {
        return Err(WorkflowError::invalid(
            "workflow.kind_mismatch",
            "revision kind must match the previous revision",
        ));
    }
    next.validate()
}

/// Deterministic UUID for a workflow command/event.
pub fn command_id(run_id: Uuid, node_id: &str, kind: &str, epoch: i32) -> Uuid {
    let input = format!("openengage:wf:v1:{run_id}:{node_id}:{epoch}:{kind}");
    let digest = Sha256::digest(input.as_bytes());
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Deterministic activity idempotency key from run, node, epoch and kind.
pub fn activity_idempotency_key(
    run_id: Uuid,
    node_id: &str,
    epoch: i32,
    activity_kind: &str,
) -> String {
    let input = format!("{run_id}|{node_id}|{epoch}|{activity_kind}");
    hex::encode(Sha256::digest(input.as_bytes()))
}

pub fn run_started_payload(
    definition_id: Uuid,
    revision: i32,
    checksum: &[u8; 32],
    input: &Value,
) -> Value {
    json!({
        "definition_id": definition_id.to_string(),
        "revision": revision,
        "checksum": hex::encode(checksum),
        "input": input,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum RunCommand {
    RecordNode {
        node_id: String,
    },
    ScheduleTimer {
        node_id: String,
        due_at: DateTime<Utc>,
    },
    AwaitSignal {
        node_id: String,
        signal_name: String,
    },
    ScheduleActivity {
        node_id: String,
        activity_kind: String,
        idempotency_key: String,
        input: Value,
    },
    Complete {
        node_id: String,
        reason: String,
    },
    Fail {
        node_id: String,
        reason: String,
    },
}

/// Map a decision command to its history event shape.
pub fn event_for_command(run_id: Uuid, command: &RunCommand) -> (HistoryKind, Value, Option<Uuid>) {
    match command {
        RunCommand::RecordNode { node_id } => (
            HistoryKind::NodeEntered,
            json!({"node_id": node_id}),
            Some(command_id(run_id, node_id, "node_entered", ENTRY_EPOCH)),
        ),
        RunCommand::ScheduleTimer { node_id, due_at } => (
            HistoryKind::TimerScheduled,
            json!({"node_id": node_id, "due_at": due_at.to_rfc3339()}),
            Some(command_id(run_id, node_id, "timer_scheduled", ENTRY_EPOCH)),
        ),
        RunCommand::AwaitSignal {
            node_id,
            signal_name,
        } => (
            HistoryKind::WaitScheduled,
            json!({"node_id": node_id, "signal_name": signal_name}),
            Some(command_id(run_id, node_id, "wait_scheduled", ENTRY_EPOCH)),
        ),
        RunCommand::ScheduleActivity {
            node_id,
            activity_kind,
            idempotency_key,
            input,
        } => (
            HistoryKind::ActivityScheduled,
            json!({
                "node_id": node_id,
                "activity_kind": activity_kind,
                "idempotency_key": idempotency_key,
                "input": input,
            }),
            Some(command_id(
                run_id,
                node_id,
                "activity_scheduled",
                ENTRY_EPOCH,
            )),
        ),
        RunCommand::Complete { node_id, reason } => (
            HistoryKind::RunCompleted,
            json!({"node_id": node_id, "reason": reason}),
            Some(command_id(run_id, node_id, "run_completed", ENTRY_EPOCH)),
        ),
        RunCommand::Fail { node_id, reason } => (
            HistoryKind::RunFailed,
            json!({"node_id": node_id, "reason": reason}),
            Some(command_id(run_id, node_id, "run_failed", ENTRY_EPOCH)),
        ),
    }
}

#[derive(Debug, Clone)]
pub struct ReplayContext {
    run_id: Uuid,
    definition_id: Uuid,
    revision: i32,
    spec: WorkflowSpec,
    checksum: [u8; 32],
    input: Value,
    now: DateTime<Utc>,
    correlation_id: Option<String>,
}

impl ReplayContext {
    pub fn new(
        run_id: Uuid,
        definition_id: Uuid,
        revision: i32,
        spec: WorkflowSpec,
        input: Value,
        now: DateTime<Utc>,
    ) -> Result<Self, WorkflowError> {
        if revision < 1 {
            return Err(WorkflowError::invalid(
                "workflow.invalid_input",
                "revision must be positive",
            ));
        }
        spec.validate()?;
        if !input.is_object() {
            return Err(WorkflowError::invalid(
                "workflow.invalid_input",
                "run input must be a JSON object",
            ));
        }
        let input_canonical = canonicalize(&input)
            .map_err(|_| WorkflowError::invalid("workflow.invalid_input", "input is not JSON"))?;
        if input_canonical.as_bytes().len() > MAX_HISTORY_PAYLOAD_BYTES {
            return Err(WorkflowError::invalid(
                "workflow.invalid_input",
                "run input exceeds 64 KiB",
            ));
        }
        let checksum = normalized_checksum(&spec)?;
        Ok(Self {
            run_id,
            definition_id,
            revision,
            spec,
            checksum,
            input,
            now,
            correlation_id: None,
        })
    }

    pub fn with_correlation_id(mut self, correlation_id: Option<String>) -> Self {
        self.correlation_id = correlation_id.filter(|value| valid_correlation_id(value));
        self
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }

    pub fn run_id(&self) -> Uuid {
        self.run_id
    }

    pub fn definition_id(&self) -> Uuid {
        self.definition_id
    }

    pub fn revision(&self) -> i32 {
        self.revision
    }

    pub fn spec(&self) -> WorkflowSpec {
        self.spec.clone()
    }

    pub fn checksum(&self) -> [u8; 32] {
        self.checksum
    }

    pub fn input(&self) -> &Value {
        &self.input
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.now
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    pub commands: Vec<RunCommand>,
    pub status: RunStatus,
    pub current_node_id: Option<String>,
    pub state: Value,
    pub end_reason: Option<String>,
}

#[derive(Debug)]
enum Phase {
    NeedNode {
        node: String,
    },
    NeedStep {
        node: String,
    },
    WaitTimer {
        node: String,
        next: String,
    },
    WaitSignal {
        node: String,
        signal_name: String,
        next: String,
    },
    WaitActivity {
        node: String,
        activity_kind: String,
        next: String,
        attempt: i32,
    },
    NeedFailAfterActivity {
        node: String,
    },
    Terminal {
        status: RunStatus,
        node: Option<String>,
        end_reason: Option<String>,
    },
}

fn phase_node(phase: &Phase) -> Option<String> {
    match phase {
        Phase::NeedNode { node }
        | Phase::NeedStep { node }
        | Phase::WaitTimer { node, .. }
        | Phase::WaitSignal { node, .. }
        | Phase::WaitActivity { node, .. }
        | Phase::NeedFailAfterActivity { node } => Some(node.clone()),
        Phase::Terminal { node, .. } => node.clone(),
    }
}

fn decision_state(status: RunStatus, node: Option<&str>, waiting_on: Option<&str>) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("status".to_string(), json!(status.as_str()));
    if let Some(node) = node {
        map.insert("current_node_id".to_string(), json!(node));
    }
    if let Some(waiting_on) = waiting_on {
        map.insert("waiting_on".to_string(), json!(waiting_on));
    }
    Value::Object(map)
}

fn payload_string<'a>(payload: &'a Value, key: &str) -> Option<&'a str> {
    payload.get(key).and_then(Value::as_str)
}

fn canonical_eq(a: &Value, b: &Value) -> bool {
    match (canonicalize(a), canonicalize(b)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

fn check_node_event(
    ctx: &ReplayContext,
    event: &HistoryEvent,
    kind: HistoryKind,
    node: &str,
    expected_command: Option<Uuid>,
) -> Result<(), WorkflowError> {
    let seq = event.seq;
    if event.kind != kind {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            kind.as_str(),
            event.kind.as_str(),
        ));
    }
    if payload_string(&event.payload, "node_id") != Some(node) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            format!("{} for node {node}", kind.as_str()),
            "node_id_mismatch",
        ));
    }
    if let Some(expected) = expected_command {
        if event.command_id != Some(expected) {
            return Err(WorkflowError::mismatch(
                ctx.run_id,
                seq,
                format!("{} command_id", kind.as_str()),
                "command_id_mismatch",
            ));
        }
    }
    Ok(())
}

fn verify_run_started(ctx: &ReplayContext, event: &HistoryEvent) -> Result<(), WorkflowError> {
    if event.kind != HistoryKind::RunStarted {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            event.seq,
            "run_started",
            event.kind.as_str(),
        ));
    }
    let seq = event.seq;
    let Some(payload) = event.payload.as_object() else {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started_object",
            "invalid_payload",
        ));
    };
    let expected_uuid = ctx.definition_id.to_string();
    if payload.get("definition_id").and_then(Value::as_str) != Some(expected_uuid.as_str()) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started.definition_id",
            "definition_id_mismatch",
        ));
    }
    if payload.get("revision").and_then(Value::as_i64) != Some(i64::from(ctx.revision)) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started.revision",
            "revision_mismatch",
        ));
    }
    let expected_checksum = hex::encode(ctx.checksum);
    if payload.get("checksum").and_then(Value::as_str) != Some(expected_checksum.as_str()) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started.checksum",
            "definition_checksum_mismatch",
        ));
    }
    let Some(input) = payload.get("input") else {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started.input",
            "input_missing",
        ));
    };
    if !canonical_eq(input, &ctx.input) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started.input",
            "input_mismatch",
        ));
    }
    let expected_command = command_id(ctx.run_id, "start", "run_started", ENTRY_EPOCH);
    if event.command_id != Some(expected_command) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            seq,
            "run_started command_id",
            "command_id_mismatch",
        ));
    }
    Ok(())
}

fn action_for_step(
    ctx: &ReplayContext,
    node: &str,
    include_record: bool,
) -> Result<Decision, WorkflowError> {
    let spec = &ctx.spec;
    let Some(step) = spec.step(node) else {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            1,
            "known_step",
            "unknown_step",
        ));
    };
    let mut commands = Vec::new();
    if include_record {
        commands.push(RunCommand::RecordNode {
            node_id: node.to_string(),
        });
    }
    let (status, waiting_on, end_reason) = match step {
        StepSpec::Timer { delay_secs, .. } => {
            let due_at =
                ctx.now + ChronoDuration::seconds(i64::try_from(*delay_secs).unwrap_or(i64::MAX));
            commands.push(RunCommand::ScheduleTimer {
                node_id: node.to_string(),
                due_at,
            });
            (RunStatus::Waiting, Some("timer"), None)
        }
        StepSpec::Signal { signal_name, .. } => {
            commands.push(RunCommand::AwaitSignal {
                node_id: node.to_string(),
                signal_name: signal_name.clone(),
            });
            (RunStatus::Waiting, Some("signal"), None)
        }
        StepSpec::Activity {
            activity_kind,
            input,
            ..
        } => {
            commands.push(RunCommand::ScheduleActivity {
                node_id: node.to_string(),
                activity_kind: activity_kind.clone(),
                idempotency_key: activity_idempotency_key(
                    ctx.run_id,
                    node,
                    ENTRY_EPOCH,
                    activity_kind,
                ),
                input: input.clone(),
            });
            (RunStatus::Waiting, Some("activity"), None)
        }
        StepSpec::Complete { reason, .. } => {
            commands.push(RunCommand::Complete {
                node_id: node.to_string(),
                reason: reason.clone(),
            });
            (RunStatus::Completed, None, Some(reason.clone()))
        }
        StepSpec::Fail { reason, .. } => {
            commands.push(RunCommand::Fail {
                node_id: node.to_string(),
                reason: reason.clone(),
            });
            (RunStatus::Failed, None, Some(reason.clone()))
        }
    };
    Ok(Decision {
        commands,
        status,
        current_node_id: Some(node.to_string()),
        state: decision_state(status, Some(node), waiting_on),
        end_reason,
    })
}

fn waiting_decision(node: String, waiting_on: &str) -> Decision {
    Decision {
        commands: Vec::new(),
        status: RunStatus::Waiting,
        current_node_id: Some(node.clone()),
        state: decision_state(RunStatus::Waiting, Some(&node), Some(waiting_on)),
        end_reason: None,
    }
}

/// Runtime-recorded terminal failure (payload carries `error`) is final even
/// when the prefix is poisoned; normal replay validates step failures.
fn runtime_failed_terminal_decision(
    ctx: &ReplayContext,
    history: &[HistoryEvent],
) -> Result<Option<Decision>, WorkflowError> {
    let Some(last) = history.last() else {
        return Ok(None);
    };
    if last.kind != HistoryKind::RunFailed {
        return Ok(None);
    }
    let Some(payload) = last.payload.as_object() else {
        return Ok(None);
    };
    let Some(error) = payload.get("error").and_then(Value::as_str) else {
        return Ok(None);
    };
    if error.is_empty() {
        return Ok(None);
    }
    let Some(reason) = payload.get("reason").and_then(Value::as_str) else {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            last.seq,
            "run_failed.reason",
            "invalid_payload",
        ));
    };
    if !valid_reason(reason) {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            last.seq,
            "run_failed.reason",
            "invalid_payload",
        ));
    }
    for event in &history[..history.len() - 1] {
        let terminal = match event.kind {
            HistoryKind::RunCompleted | HistoryKind::RunCancelled | HistoryKind::RunFailed => true,
            HistoryKind::ActivityFailed => {
                event.payload.get("terminal").and_then(Value::as_bool) == Some(true)
            }
            _ => false,
        };
        if terminal {
            return Err(WorkflowError::mismatch(
                ctx.run_id,
                event.seq,
                "no_earlier_terminal_event",
                event.kind.as_str(),
            ));
        }
    }
    let node = payload
        .get("node_id")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(Some(Decision {
        commands: Vec::new(),
        status: RunStatus::Failed,
        current_node_id: node.clone(),
        state: decision_state(RunStatus::Failed, node.as_deref(), None),
        end_reason: Some(reason.to_string()),
    }))
}

/// Deterministic replay/decision function.
pub fn decide(ctx: &ReplayContext, history: &[HistoryEvent]) -> Result<Decision, WorkflowError> {
    if history.is_empty() {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            1,
            "run_started",
            "empty_history",
        ));
    }
    for (index, event) in history.iter().enumerate() {
        let expected_seq = index as i64 + 1;
        if event.seq != expected_seq {
            return Err(WorkflowError::mismatch(
                ctx.run_id,
                expected_seq,
                "contiguous_history_seq",
                format!("seq_{}", event.seq),
            ));
        }
    }
    if history[0].kind != HistoryKind::RunStarted {
        return Err(WorkflowError::mismatch(
            ctx.run_id,
            1,
            "run_started",
            history[0].kind.as_str(),
        ));
    }
    if let Some(terminal) = runtime_failed_terminal_decision(ctx, history)? {
        return Ok(terminal);
    }
    verify_run_started(ctx, &history[0])?;

    let mut phase = Phase::NeedNode {
        node: ctx.spec.start.clone(),
    };
    let mut index = 1_usize;
    loop {
        if index >= history.len() {
            return match phase {
                Phase::NeedNode { node } => action_for_step(ctx, &node, true),
                Phase::NeedStep { node } => action_for_step(ctx, &node, false),
                Phase::WaitTimer { node, .. } => Ok(waiting_decision(node, "timer")),
                Phase::WaitSignal { node, .. } => Ok(waiting_decision(node, "signal")),
                Phase::WaitActivity { node, .. } => Ok(waiting_decision(node, "activity")),
                Phase::NeedFailAfterActivity { node } => {
                    let reason = format!("activity_failed:{node}");
                    Ok(Decision {
                        commands: vec![RunCommand::Fail {
                            node_id: node.clone(),
                            reason: reason.clone(),
                        }],
                        status: RunStatus::Failed,
                        current_node_id: Some(node.clone()),
                        state: decision_state(RunStatus::Failed, Some(&node), None),
                        end_reason: Some(reason),
                    })
                }
                Phase::Terminal {
                    status,
                    node,
                    end_reason,
                } => Ok(Decision {
                    commands: Vec::new(),
                    status,
                    current_node_id: node.clone(),
                    state: decision_state(status, node.as_deref(), None),
                    end_reason,
                }),
            };
        }

        let event = &history[index];
        if event.kind == HistoryKind::RunCancelled && !matches!(phase, Phase::Terminal { .. }) {
            let seq = event.seq;
            if index + 1 != history.len() {
                return Err(WorkflowError::mismatch(
                    ctx.run_id,
                    seq + 1,
                    "end_of_history",
                    "history_after_run_cancelled",
                ));
            }
            let Some(reason) = payload_string(&event.payload, "reason") else {
                return Err(WorkflowError::mismatch(
                    ctx.run_id,
                    seq,
                    "run_cancelled.reason",
                    "invalid_payload",
                ));
            };
            if !valid_reason(reason) {
                return Err(WorkflowError::mismatch(
                    ctx.run_id,
                    seq,
                    "run_cancelled.reason",
                    "invalid_payload",
                ));
            }
            let node = phase_node(&phase);
            return Ok(Decision {
                commands: Vec::new(),
                status: RunStatus::Cancelled,
                current_node_id: node.clone(),
                state: decision_state(RunStatus::Cancelled, node.as_deref(), None),
                end_reason: Some(reason.to_string()),
            });
        }

        phase = match phase {
            Phase::NeedNode { node } => {
                let expected = command_id(ctx.run_id, &node, "node_entered", ENTRY_EPOCH);
                check_node_event(ctx, event, HistoryKind::NodeEntered, &node, Some(expected))?;
                Phase::NeedStep { node }
            }
            Phase::NeedStep { node } => {
                let Some(step) = ctx.spec.step(&node) else {
                    return Err(WorkflowError::mismatch(
                        ctx.run_id,
                        event.seq,
                        "known_step",
                        "unknown_step",
                    ));
                };
                match step {
                    StepSpec::Timer { next, .. } => {
                        let expected =
                            command_id(ctx.run_id, &node, "timer_scheduled", ENTRY_EPOCH);
                        check_node_event(
                            ctx,
                            event,
                            HistoryKind::TimerScheduled,
                            &node,
                            Some(expected),
                        )?;
                        let Some(due_at) = payload_string(&event.payload, "due_at") else {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "timer_scheduled.due_at",
                                "invalid_payload",
                            ));
                        };
                        if DateTime::parse_from_rfc3339(due_at).is_err() {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "timer_scheduled.due_at",
                                "invalid_timestamp",
                            ));
                        }
                        Phase::WaitTimer {
                            node,
                            next: next.clone(),
                        }
                    }
                    StepSpec::Signal {
                        signal_name, next, ..
                    } => {
                        let expected = command_id(ctx.run_id, &node, "wait_scheduled", ENTRY_EPOCH);
                        check_node_event(
                            ctx,
                            event,
                            HistoryKind::WaitScheduled,
                            &node,
                            Some(expected),
                        )?;
                        if payload_string(&event.payload, "signal_name")
                            != Some(signal_name.as_str())
                        {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "wait_scheduled.signal_name",
                                "signal_name_mismatch",
                            ));
                        }
                        Phase::WaitSignal {
                            node,
                            signal_name: signal_name.clone(),
                            next: next.clone(),
                        }
                    }
                    StepSpec::Activity {
                        activity_kind,
                        input,
                        next,
                        ..
                    } => {
                        let expected =
                            command_id(ctx.run_id, &node, "activity_scheduled", ENTRY_EPOCH);
                        check_node_event(
                            ctx,
                            event,
                            HistoryKind::ActivityScheduled,
                            &node,
                            Some(expected),
                        )?;
                        if payload_string(&event.payload, "activity_kind")
                            != Some(activity_kind.as_str())
                        {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "activity_scheduled.activity_kind",
                                "activity_kind_mismatch",
                            ));
                        }
                        let expected_key =
                            activity_idempotency_key(ctx.run_id, &node, ENTRY_EPOCH, activity_kind);
                        if payload_string(&event.payload, "idempotency_key")
                            != Some(expected_key.as_str())
                        {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "activity_scheduled.idempotency_key",
                                "idempotency_key_mismatch",
                            ));
                        }
                        let recorded_input = event.payload.get("input").unwrap_or(&Value::Null);
                        if !canonical_eq(recorded_input, input) {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "activity_scheduled.input",
                                "input_mismatch",
                            ));
                        }
                        Phase::WaitActivity {
                            node,
                            activity_kind: activity_kind.clone(),
                            next: next.clone(),
                            attempt: 1,
                        }
                    }
                    StepSpec::Complete { reason, .. } => {
                        let expected = command_id(ctx.run_id, &node, "run_completed", ENTRY_EPOCH);
                        check_node_event(
                            ctx,
                            event,
                            HistoryKind::RunCompleted,
                            &node,
                            Some(expected),
                        )?;
                        if payload_string(&event.payload, "reason") != Some(reason.as_str()) {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "run_completed.reason",
                                "reason_mismatch",
                            ));
                        }
                        Phase::Terminal {
                            status: RunStatus::Completed,
                            node: Some(node),
                            end_reason: Some(reason.clone()),
                        }
                    }
                    StepSpec::Fail { reason, .. } => {
                        let expected = command_id(ctx.run_id, &node, "run_failed", ENTRY_EPOCH);
                        check_node_event(
                            ctx,
                            event,
                            HistoryKind::RunFailed,
                            &node,
                            Some(expected),
                        )?;
                        if payload_string(&event.payload, "reason") != Some(reason.as_str()) {
                            return Err(WorkflowError::mismatch(
                                ctx.run_id,
                                event.seq,
                                "run_failed.reason",
                                "reason_mismatch",
                            ));
                        }
                        Phase::Terminal {
                            status: RunStatus::Failed,
                            node: Some(node),
                            end_reason: Some(reason.clone()),
                        }
                    }
                }
            }
            Phase::WaitTimer { node, next } => {
                check_node_event(ctx, event, HistoryKind::TimerFired, &node, None)?;
                Phase::NeedNode { node: next }
            }
            Phase::WaitSignal {
                node,
                signal_name,
                next,
            } => {
                check_node_event(ctx, event, HistoryKind::SignalReceived, &node, None)?;
                if payload_string(&event.payload, "signal_name") != Some(signal_name.as_str()) {
                    return Err(WorkflowError::mismatch(
                        ctx.run_id,
                        event.seq,
                        "signal_received.signal_name",
                        "signal_name_mismatch",
                    ));
                }
                Phase::NeedNode { node: next }
            }
            Phase::WaitActivity {
                node,
                activity_kind,
                next,
                attempt,
            } => match event.kind {
                HistoryKind::ActivityCompleted => {
                    check_node_event(ctx, event, HistoryKind::ActivityCompleted, &node, None)?;
                    if payload_string(&event.payload, "activity_kind")
                        != Some(activity_kind.as_str())
                    {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_completed.activity_kind",
                            "activity_kind_mismatch",
                        ));
                    }
                    Phase::NeedNode { node: next }
                }
                HistoryKind::ActivityFailed => {
                    check_node_event(ctx, event, HistoryKind::ActivityFailed, &node, None)?;
                    if payload_string(&event.payload, "activity_kind")
                        != Some(activity_kind.as_str())
                    {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.activity_kind",
                            "activity_kind_mismatch",
                        ));
                    }
                    let Some(recorded_attempt) =
                        event.payload.get("attempt").and_then(Value::as_i64)
                    else {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.attempt",
                            "invalid_payload",
                        ));
                    };
                    let Some(terminal) = event.payload.get("terminal").and_then(Value::as_bool)
                    else {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.terminal",
                            "invalid_payload",
                        ));
                    };
                    let Some(permanent) = event.payload.get("permanent").and_then(Value::as_bool)
                    else {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.permanent",
                            "invalid_payload",
                        ));
                    };
                    if payload_string(&event.payload, "error")
                        .is_none_or(|error| error.trim().is_empty())
                    {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.error",
                            "invalid_payload",
                        ));
                    }
                    let max_attempts = i64::from(ctx.spec.retry.max_attempts);
                    if recorded_attempt != i64::from(attempt)
                        || recorded_attempt < 1
                        || recorded_attempt > max_attempts
                    {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.attempt",
                            "attempt_mismatch",
                        ));
                    }
                    if terminal != (permanent || recorded_attempt >= max_attempts) {
                        return Err(WorkflowError::mismatch(
                            ctx.run_id,
                            event.seq,
                            "activity_failed.terminal_policy",
                            "policy_mismatch",
                        ));
                    }
                    if terminal {
                        Phase::NeedFailAfterActivity { node }
                    } else {
                        Phase::WaitActivity {
                            node,
                            activity_kind,
                            next,
                            attempt: attempt + 1,
                        }
                    }
                }
                other => {
                    return Err(WorkflowError::mismatch(
                        ctx.run_id,
                        event.seq,
                        "activity_completed_or_failed",
                        other.as_str(),
                    ));
                }
            },
            Phase::NeedFailAfterActivity { node } => {
                let reason = format!("activity_failed:{node}");
                let expected = command_id(ctx.run_id, &node, "run_failed", ENTRY_EPOCH);
                check_node_event(ctx, event, HistoryKind::RunFailed, &node, Some(expected))?;
                if payload_string(&event.payload, "reason") != Some(reason.as_str()) {
                    return Err(WorkflowError::mismatch(
                        ctx.run_id,
                        event.seq,
                        "run_failed.reason",
                        "reason_mismatch",
                    ));
                }
                Phase::Terminal {
                    status: RunStatus::Failed,
                    node: Some(node),
                    end_reason: Some(reason),
                }
            }
            Phase::Terminal { status, .. } => {
                return Err(WorkflowError::mismatch(
                    ctx.run_id,
                    event.seq,
                    "end_of_history",
                    format!("extra_event_after_{}", status.as_str()),
                ));
            }
        };
        index += 1;
    }
}

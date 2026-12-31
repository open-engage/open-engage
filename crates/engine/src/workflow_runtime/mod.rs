//! WF-001 durable workflow runtime: pure deterministic core and PostgreSQL
//! execution loop.

mod model;
mod runtime;

pub use model::{
    activity_idempotency_key, command_id, decide, definition_checksum, event_for_command,
    parse_definition, retry_delay_ms, run_started_payload, validate_revision_compatibility,
    Decision, HistoryEvent, HistoryKind, ParsedDefinition, ReplayContext, RetryPolicy, RunCommand,
    RunStatus, StepSpec, WorkflowError, WorkflowSpec, MAX_ACTIVITY_INPUT_BYTES,
    MAX_DEFINITION_BYTES, MAX_HISTORY_PAYLOAD_BYTES, MAX_STEPS, MAX_TIMER_DELAY_SECS,
};
pub use open_engage_storage::workflow::{
    ClaimedRun, DefinitionRecord, DefinitionRevisionRecord, RunLease, RunRecord, SignalRecord,
    StoredHistoryEvent,
};
pub use runtime::{
    fn_activity, ActivityFailure, ActivityHandler, ActivityInput, AdvanceOutcome, SignalReceipt,
    TickReport, WorkflowMetrics, WorkflowRuntime, WorkflowRuntimeConfig,
};

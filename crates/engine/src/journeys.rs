//! Journey engine: definition validation (14 codes §8.6), deterministic
//! A/B (§8.7), re-entry policy, and the runtime state machine
//! (timer/event waits, condition, sends, webhook, update_attribute,
//! goal, end, exit-while-waiting). Worker entry: `tick`.

mod decisions;
mod definitions;
mod scheduling;
mod signals;
mod transitions;
mod views;
pub mod parity;
pub mod workflow_model;
pub mod workflow_runtime;

pub use decisions::{ab_variant, journey_message_id, reentry_allowed, try_create_run};
pub use definitions::validate_journey;
pub use scheduling::{tick, tick_with_mode, tick_with_mode_batch, JourneyRuntime};
pub use parity::{
    compare_legacy_and_workflow, ParityDivergence, ParityObservations, TraceStep, WaitOutcome,
};
pub use views::{journey_to_json, run_to_json};
pub use workflow_runtime::{
    parse_signal_workflow, tick_with_config as tick_workflow_with_config,
    JourneyWorkflowConfig, JourneyWorkflowTickReport, SignalWorkflow,
};

#[cfg(test)]
#[allow(clippy::assertions_on_constants, clippy::expect_used)]
mod tests;

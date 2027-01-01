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

pub use decisions::{ab_variant, journey_message_id, reentry_allowed, try_create_run};
pub use definitions::validate_journey;
pub use scheduling::{tick, tick_with_mode, tick_with_mode_batch, JourneyRuntime};
pub use views::{journey_to_json, run_to_json};

#[cfg(test)]
#[allow(clippy::assertions_on_constants, clippy::expect_used)]
mod tests;

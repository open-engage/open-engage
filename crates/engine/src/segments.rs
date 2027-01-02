//! Segment engine: Rule IR v1 validation + pure evaluation, dirty-user
//! incremental evaluation (one FILTER pass per user), absence sweep,
//! reconcile, and export-job processing. Worker entry: `tick`.

mod capture;
mod evaluation;
mod expiry;
mod exports;
mod planned;
mod reconcile;
mod rules;
mod snapshot_service;
mod static_csv;
mod views;

pub use capture::capture_rule_snapshot;
pub use evaluation::*;
pub use expiry::{expiry_scheduler, run_expiry_scheduler};
pub use planned::{explain_rule, explain_rule_with_stats, plan_strategy_counts};
pub use reconcile::{
    dirty_evaluator_task, reconcile_fenced, reconcile_segment, tick, tick_with_batch, Reconcile,
    ReconcileOutcome,
};
pub use rules::*;
pub use snapshot_service::SnapshotService;
pub use static_csv::*;
pub use views::*;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;

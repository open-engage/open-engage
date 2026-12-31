//! Segment engine: Rule IR v1 validation + pure evaluation, dirty-user
//! incremental evaluation (one FILTER pass per user), absence sweep,
//! reconcile, and export-job processing. Worker entry: `tick`.

mod capture;
mod evaluation;
mod exports;
mod planned;
mod reconcile;
mod rules;
mod static_csv;
mod views;

pub use capture::{capture_rule_snapshot, capture_rule_snapshot_with_mode};
pub use evaluation::*;
pub use planned::{evaluator_mode, evaluator_mode_from, EvaluatorMode};
pub use reconcile::{reconcile_segment, reconcile_segment_with_mode, tick, tick_with_mode};
pub use rules::*;
pub use static_csv::*;
pub use views::*;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;

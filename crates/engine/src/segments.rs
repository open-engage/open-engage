//! Segment engine: Rule IR v1 validation + pure evaluation, dirty-user
//! incremental evaluation (one FILTER pass per user), absence sweep,
//! reconcile, and export-job processing. Worker entry: `tick`.

mod capture;
mod evaluation;
mod exports;
mod reconcile;
mod rules;
mod static_csv;
mod views;

pub use capture::capture_rule_snapshot;
pub use evaluation::*;
pub use reconcile::{reconcile_segment, tick};
pub use rules::*;
pub use static_csv::*;
pub use views::*;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;

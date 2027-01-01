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

mod bitmap;
mod facade;

pub use capture::{capture_rule_snapshot, capture_rule_snapshot_with_mode};
pub use bitmap::{
    bitmap_for_equals, bitmap_strategy_enabled, bitmap_strategy_enabled_from, combine,
    evaluate_candidates, BitmapOp, RoaringBitmap,
};
pub use evaluation::*;
pub use facade::{
    cutover_mode, cutover_mode_from, shadow_stats, SegmentsCutoverMode, SegmentsFacade,
};
pub use expiry::{
    expiry_mode, expiry_mode_for_segment, expiry_mode_from, expiry_scheduler, resolve_expiry_mode,
    run_expiry_scheduler, ExpiryMode,
};
pub use planned::{
    evaluator_mode, evaluator_mode_for_segment, evaluator_mode_from, explain_rule,
    explain_rule_with_stats, plan_strategy_counts, resolve_evaluator_mode, EvaluatorMode,
};
pub use open_engage_storage::segments::SegmentRuntime;
pub use reconcile::{
    dirty_evaluator_task, reconcile_fenced, reconcile_segment, reconcile_segment_with_mode,
    tick, tick_with_batch, tick_with_mode, tick_with_mode_batch, tick_with_runtime,
    tick_with_runtime_batch, Reconcile, ReconcileOutcome,
};
pub use rules::*;
pub use snapshot_service::SnapshotService;
pub use static_csv::*;
pub use views::*;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;

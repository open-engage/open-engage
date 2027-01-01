//! SEG-006 segmentation cutover facade: selects legacy vs planned/columnar
//! evaluation per deployment, supports shadow comparison and documents the
//! one-way legacy dirty-queue drain.

use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::PgPool;
use serde_json::Value;

use crate::{EngineError, Result};

use super::evaluation::{preview_rule_with_mode, evaluate_profile_with_mode};
use super::{EvaluatorMode, planned};

static SHADOW_COMPARISONS: AtomicU64 = AtomicU64::new(0);
static SHADOW_DIVERGENCES: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentsCutoverMode {
    /// Existing per-segment planner_mode / global planner flags.
    Inherit,
    /// Force the legacy evaluator (rollback).
    Legacy,
    /// Force the planned/columnar evaluator (cutover).
    Planner,
    /// Run both and log divergences, serve legacy result until parity holds.
    Shadow,
}

impl SegmentsCutoverMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "legacy" | "off" => Self::Legacy,
            "planner" | "planned" | "on" => Self::Planner,
            "shadow" => Self::Shadow,
            _ => Self::Inherit,
        }
    }
}

pub fn cutover_mode_from(get: impl Fn(&str) -> Option<String>) -> SegmentsCutoverMode {
    get("OPENENGAGE_SEGMENTS_CUTOVER")
        .map(|value| SegmentsCutoverMode::parse(&value))
        .unwrap_or(SegmentsCutoverMode::Inherit)
}

pub fn cutover_mode() -> SegmentsCutoverMode {
    cutover_mode_from(|name| std::env::var(name).ok())
}

pub fn shadow_stats() -> (u64, u64) {
    (
        SHADOW_COMPARISONS.load(Ordering::Relaxed),
        SHADOW_DIVERGENCES.load(Ordering::Relaxed),
    )
}

/// Facade used by API/dashboard adapters. Response shapes are unchanged; the
/// facade selects the evaluator and returns the same DTOs.
pub struct SegmentsFacade;

impl SegmentsFacade {
    fn effective_mode(configured: EvaluatorMode, override_mode: SegmentsCutoverMode) -> EvaluatorMode {
        match override_mode {
            SegmentsCutoverMode::Inherit | SegmentsCutoverMode::Shadow => configured,
            SegmentsCutoverMode::Legacy => EvaluatorMode::Legacy,
            SegmentsCutoverMode::Planner => EvaluatorMode::Planned,
        }
    }

    pub async fn evaluate_profile(
        pool: &PgPool,
        user: &str,
        rule: &Value,
    ) -> Result<bool> {
        let configured = planned::evaluator_mode();
        Self::evaluate_with_cutover(pool, user, rule, configured, cutover_mode()).await
    }

    pub async fn evaluate_profile_for_segment(
        pool: &PgPool,
        segment: &open_engage_storage::segments::Segment,
        user: &str,
        rule: &Value,
    ) -> Result<bool> {
        let configured = planned::evaluator_mode_for_segment(segment, planned::evaluator_mode())?;
        Self::evaluate_with_cutover(pool, user, rule, configured, cutover_mode()).await
    }

    async fn evaluate_with_cutover(
        pool: &PgPool,
        user: &str,
        rule: &Value,
        configured: EvaluatorMode,
        cutover: SegmentsCutoverMode,
    ) -> Result<bool> {
        let mode = Self::effective_mode(configured, cutover);
        match cutover {
            SegmentsCutoverMode::Shadow => {
                let legacy = evaluate_profile_with_mode(pool, user, rule, EvaluatorMode::Legacy).await;
                let planned =
                    evaluate_profile_with_mode(pool, user, rule, EvaluatorMode::Planned).await;
                SHADOW_COMPARISONS.fetch_add(1, Ordering::Relaxed);
                match (legacy, planned) {
                    (Ok(left), Ok(right)) => {
                        if left != right {
                            SHADOW_DIVERGENCES.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(
                                user_id = %user,
                                legacy = left,
                                planned = right,
                                "segment shadow evaluation diverged; serving legacy result"
                            );
                        }
                        Ok(left)
                    }
                    (Ok(left), Err(error)) => {
                        SHADOW_DIVERGENCES.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(%error, "segment shadow planned evaluation failed; serving legacy");
                        Ok(left)
                    }
                    (Err(error), _) => Err(error),
                }
            }
            _ => evaluate_profile_with_mode(pool, user, rule, mode).await,
        }
    }

    pub async fn preview_rule(
        pool: &PgPool,
        keys: &crate::identity::IdentityKeys,
        rule: &Value,
        limit: usize,
    ) -> Result<Value> {
        let configured = planned::evaluator_mode();
        let cutover = cutover_mode();
        let mode = Self::effective_mode(configured, cutover);
        match cutover {
            SegmentsCutoverMode::Shadow => {
                let legacy =
                    preview_rule_with_mode(pool, keys, rule, limit, EvaluatorMode::Legacy).await?;
                match preview_rule_with_mode(pool, keys, rule, limit, EvaluatorMode::Planned).await {
                    Ok(planned_result) => {
                        SHADOW_COMPARISONS.fetch_add(1, Ordering::Relaxed);
                        let same_count = legacy.get("count") == planned_result.get("count");
                        let same_users = legacy.get("sample") == planned_result.get("sample");
                        if !same_count || !same_users {
                            SHADOW_DIVERGENCES.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(
                                "segment preview shadow divergence; serving legacy result"
                            );
                        }
                    }
                    Err(error) => {
                        SHADOW_DIVERGENCES.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(%error, "segment preview shadow planned failed; serving legacy");
                    }
                }
                Ok(legacy)
            }
            _ => preview_rule_with_mode(pool, keys, rule, limit, mode).await,
        }
    }

    /// One-way drain check for the legacy dirty queue: the unified
    /// `segments.segment_dirty_users` queue is shared by legacy and durable
    /// runtimes; this reports remaining rows before flipping to planner-only
    /// (legacy writers are disabled only after this reaches zero).
    pub async fn legacy_dirty_backlog(pool: &PgPool) -> Result<i64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM segments.segment_dirty_users \
              WHERE lease_id IS NULL",
        )
        .fetch_one(pool)
        .await?;
        Ok(count)
    }

    pub async fn require_drained_for_cutover(pool: &PgPool) -> Result<()> {
        let remaining = Self::legacy_dirty_backlog(pool).await?;
        if remaining > 0 {
            return Err(EngineError::Conflict(format!(
                "segment_dirty_backlog_not_drained:{remaining}"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn cutover_mode_parses_and_defaults_to_inherit() {
        assert_eq!(
            cutover_mode_from(|_| Some(" SHADOW ".into())),
            SegmentsCutoverMode::Shadow
        );
        assert_eq!(
            cutover_mode_from(|_| Some("legacy".into())),
            SegmentsCutoverMode::Legacy
        );
        assert_eq!(
            cutover_mode_from(|_| Some("planner".into())),
            SegmentsCutoverMode::Planner
        );
        assert_eq!(
            cutover_mode_from(|_| Some("garbage".into())),
            SegmentsCutoverMode::Inherit
        );
        assert_eq!(cutover_mode_from(|_| None), SegmentsCutoverMode::Inherit);
    }

    #[test]
    fn override_modes_map_to_evaluator_modes() {
        assert_eq!(
            SegmentsFacade::effective_mode(
                EvaluatorMode::Planned,
                SegmentsCutoverMode::Legacy
            ),
            EvaluatorMode::Legacy
        );
        assert_eq!(
            SegmentsFacade::effective_mode(
                EvaluatorMode::Legacy,
                SegmentsCutoverMode::Planner
            ),
            EvaluatorMode::Planned
        );
        assert_eq!(
            SegmentsFacade::effective_mode(
                EvaluatorMode::Planned,
                SegmentsCutoverMode::Inherit
            ),
            EvaluatorMode::Planned
        );
    }
}

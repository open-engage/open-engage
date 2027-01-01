//! Rolling-window expiry mode selection and due-time scheduler wiring.
//!
//! The legacy rotating sweep remains the default. A segment can opt into the
//! indexed due-time scheduler per segment (`expiry_mode = 'due'`), or all
//! inheriting segments can switch together through
//! `OPENENGAGE_SEGMENT_EXPIRY_DUE`.

use sqlx::PgPool;
use uuid::Uuid;

use open_engage_storage::segments as store;

use crate::{EngineError, Result};

/// Expiry scheduler selected for a segment. Default is the legacy sweep; the
/// due-time scheduler is opt-in and never silently changes defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryMode {
    Legacy,
    Due,
}

pub fn expiry_mode() -> ExpiryMode {
    expiry_mode_from(|key| std::env::var(key).ok())
}

pub fn expiry_mode_from(get: impl Fn(&str) -> Option<String>) -> ExpiryMode {
    let due = get("OPENENGAGE_SEGMENT_EXPIRY_DUE").is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    });
    if due {
        ExpiryMode::Due
    } else {
        ExpiryMode::Legacy
    }
}

pub fn resolve_expiry_mode(expiry_mode: &str, default: ExpiryMode) -> Result<ExpiryMode> {
    match expiry_mode {
        "inherit" => Ok(default),
        "legacy" => Ok(ExpiryMode::Legacy),
        "due" => Ok(ExpiryMode::Due),
        _ => Err(EngineError::InvalidInput(
            "segment_expiry_mode.invalid: expiry_mode must be inherit, legacy or due".into(),
        )),
    }
}

pub fn expiry_mode_for_segment(
    segment: &store::Segment,
    default: ExpiryMode,
) -> Result<ExpiryMode> {
    resolve_expiry_mode(&segment.expiry_mode, default)
}

pub(crate) struct ExpiryPlan {
    pub due_segments: Vec<store::DueSegment>,
    pub legacy_sweep: bool,
    pub clear_segment_ids: Vec<Uuid>,
}

/// Split dynamic segments into due-time specs and legacy-sweep demand. Any
/// event-predicate segment resolving to legacy keeps the rotating sweep;
/// segments that no longer use due rows have their stale rows cleared.
pub(crate) fn plan_expiry(
    segments: &[store::Segment],
    default: ExpiryMode,
) -> Result<ExpiryPlan> {
    let mut plan = ExpiryPlan {
        due_segments: Vec::new(),
        legacy_sweep: false,
        clear_segment_ids: Vec::new(),
    };
    for segment in segments {
        if segment.membership_origin != "dynamic" {
            continue;
        }
        let mode = expiry_mode_for_segment(segment, default)?;
        let predicates = segment
            .rule
            .as_ref()
            .map(super::collect_event_preds)
            .unwrap_or_default();
        match mode {
            ExpiryMode::Due if !predicates.is_empty() => {
                plan.due_segments.push(store::DueSegment {
                    segment_id: segment.segment_id,
                    rule_version: segment.rule_version,
                    predicates,
                });
            }
            ExpiryMode::Due => plan.clear_segment_ids.push(segment.segment_id),
            ExpiryMode::Legacy => {
                plan.clear_segment_ids.push(segment.segment_id);
                if !predicates.is_empty() {
                    plan.legacy_sweep = true;
                }
            }
        }
    }
    Ok(plan)
}

pub(crate) fn expiry_limit(batch: usize) -> i64 {
    batch.clamp(1, 500) as i64
}

pub(crate) async fn prepare_expiry(
    pool: &PgPool,
    segments: &[store::Segment],
    default: ExpiryMode,
) -> Result<ExpiryPlan> {
    let plan = plan_expiry(segments, default)?;
    store::clear_window_due_for_segments(pool, &plan.clear_segment_ids).await?;
    Ok(plan)
}

pub(crate) async fn refresh_due_for_users(
    pool: &PgPool,
    plan: &ExpiryPlan,
    users: &[String],
) -> Result<()> {
    if users.is_empty() || plan.due_segments.is_empty() {
        return Ok(());
    }
    store::refresh_window_due_for_users(pool, &plan.due_segments, users).await?;
    Ok(())
}

/// Refresh due rows for one reconciled segment's page when it uses the due
/// scheduler.
pub(crate) async fn refresh_due_for_segment_users(
    pool: &PgPool,
    segment: &store::Segment,
    default: ExpiryMode,
    users: &[String],
) -> Result<()> {
    if users.is_empty() || segment.membership_origin != "dynamic" {
        return Ok(());
    }
    if expiry_mode_for_segment(segment, default)? != ExpiryMode::Due {
        return Ok(());
    }
    let Some(rule) = segment.rule.as_ref() else {
        return Ok(());
    };
    let predicates = super::collect_event_preds(rule);
    if predicates.is_empty() {
        return Ok(());
    }
    let spec = store::DueSegment {
        segment_id: segment.segment_id,
        rule_version: segment.rule_version,
        predicates,
    };
    store::refresh_window_due_for_users(pool, &[spec], users).await?;
    Ok(())
}

/// Expiry scheduler: claims due rolling-window rows and enqueues bounded,
/// targeted absence-sweep work through the configured runtime.
pub async fn run_expiry_scheduler(
    pool: &PgPool,
    mode: ExpiryMode,
    runtime: store::SegmentRuntime,
    limit: i64,
) -> Result<store::WindowDueOutcome> {
    let segments = store::list_dynamic_segments(pool).await?;
    let plan = prepare_expiry(pool, &segments, mode).await?;
    Ok(store::sweep_window_due(pool, &plan.due_segments, runtime, limit).await?)
}

/// Expiry scheduler using the process-wide default mode.
pub async fn expiry_scheduler(
    pool: &PgPool,
    runtime: store::SegmentRuntime,
    limit: i64,
) -> Result<store::WindowDueOutcome> {
    run_expiry_scheduler(pool, expiry_mode(), runtime, limit).await
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn expiry_mode_flag_parsing_and_override_resolution() {
        assert_eq!(expiry_mode_from(|_| None), ExpiryMode::Legacy);
        for value in ["1", "true", "YES", " on "] {
            assert_eq!(
                expiry_mode_from(|_| Some(value.to_string())),
                ExpiryMode::Due,
                "{value}"
            );
        }
        assert_eq!(
            expiry_mode_from(|_| Some("false".to_string())),
            ExpiryMode::Legacy
        );
        assert_eq!(
            resolve_expiry_mode("inherit", ExpiryMode::Due).unwrap(),
            ExpiryMode::Due
        );
        assert_eq!(
            resolve_expiry_mode("legacy", ExpiryMode::Due).unwrap(),
            ExpiryMode::Legacy
        );
        assert_eq!(
            resolve_expiry_mode("due", ExpiryMode::Legacy).unwrap(),
            ExpiryMode::Due
        );
        let error = resolve_expiry_mode("bogus", ExpiryMode::Legacy).expect_err("invalid mode");
        assert!(error.to_string().contains("segment_expiry_mode.invalid"));
    }
}

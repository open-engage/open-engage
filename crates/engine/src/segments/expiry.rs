//! Rolling-window expiry: due-time planning and scheduler wiring.
//!
//! Every dynamic segment with event predicates uses the indexed due-time
//! scheduler. Evaluations refresh `segments.segment_window_due`; the scheduler
//! claims due rows, advances them to the next qualifying event expiry and
//! enqueues targeted `absence_sweep` work.

use sqlx::PgPool;

use open_engage_storage::segments as store;

use crate::Result;

pub(crate) struct ExpiryPlan {
    pub due_segments: Vec<store::DueSegment>,
}

/// Collect the due-time specs for all dynamic segments with event predicates.
pub(crate) fn plan_expiry(segments: &[store::Segment]) -> ExpiryPlan {
    let mut due_segments = Vec::new();
    for segment in segments {
        if segment.membership_origin != "dynamic" {
            continue;
        }
        let Some(rule) = segment.rule.as_ref() else {
            continue;
        };
        let predicates = super::collect_event_preds(rule);
        if !predicates.is_empty() {
            due_segments.push(store::DueSegment {
                segment_id: segment.segment_id,
                rule_version: segment.rule_version,
                predicates,
            });
        }
    }
    ExpiryPlan { due_segments }
}

pub(crate) fn expiry_limit(batch: usize) -> i64 {
    batch.clamp(1, 500) as i64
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

/// Refresh due rows for one reconciled segment's page.
pub(crate) async fn refresh_due_for_segment_users(
    pool: &PgPool,
    segment: &store::Segment,
    users: &[String],
) -> Result<()> {
    if users.is_empty() || segment.membership_origin != "dynamic" {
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
/// targeted absence-sweep work through the durable dirty-users adapter.
pub async fn run_expiry_scheduler(pool: &PgPool, limit: i64) -> Result<store::WindowDueOutcome> {
    let segments = store::list_dynamic_segments(pool).await?;
    let plan = plan_expiry(&segments);
    Ok(store::sweep_window_due(pool, &plan.due_segments, limit).await?)
}

/// Expiry scheduler entry point for the segment worker.
pub async fn expiry_scheduler(pool: &PgPool, limit: i64) -> Result<store::WindowDueOutcome> {
    run_expiry_scheduler(pool, limit).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_engage_storage::segments::Segment;
    use serde_json::json;

    fn segment(origin: &str, rule: Option<serde_json::Value>) -> Segment {
        Segment {
            segment_id: uuid::Uuid::now_v7(),
            name: "s".into(),
            description: None,
            kind: if origin == "dynamic" {
                "dynamic".into()
            } else {
                "static".into()
            },
            rule,
            rule_version: 1,
            mode: "incremental".into(),
            freshness_slo_secs: 60,
            status: "active".into(),
            membership_origin: origin.into(),
            membership_status: "ready".into(),
            captured_at: None,
            membership_error: None,
            member_count: 0,
            evaluated_at: None,
            reconciled_at: None,
            created_by: None,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
            snapshot_of: None,
            snapshot_rule_version: None,
            member_count_exact: true,
            last_run: None,
        }
    }

    #[test]
    fn plan_includes_only_dynamic_event_predicate_segments() {
        let event_rule =
            json!({"type":"event","event":"trial","window":"P1D","op":"gte","count":1});
        let attr_rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let segs = vec![
            segment("dynamic", Some(event_rule)),
            segment("dynamic", Some(attr_rule)),
            segment("list", None),
        ];
        let plan = plan_expiry(&segs);
        assert_eq!(plan.due_segments.len(), 1);
        assert_eq!(plan.due_segments[0].segment_id, segs[0].segment_id);
    }
}

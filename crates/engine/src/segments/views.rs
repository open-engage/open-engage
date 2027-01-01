use serde_json::Value;

use open_engage_storage::segments as store;

use super::*;

pub fn segment_to_json(s: &store::Segment) -> Value {
    serde_json::json!({
        "segment_id": s.segment_id,
        "name": s.name,
        "description": s.description,
        "kind": s.kind,
        "rule": s.rule,
        "rule_version": s.rule_version,
        "mode": s.mode,
        "planner_mode": s.planner_mode,
        "expiry_mode": s.expiry_mode,
        "freshness_slo": format!("{}s", s.freshness_slo_secs),
        "status": s.status,
        "membership_origin": s.membership_origin,
        "membership_status": s.membership_status,
        "captured_at": s.captured_at.map(rfc3339),
        "membership_error": s.membership_error,
        "member_count": s.member_count,
        "evaluated_at": s.evaluated_at.map(rfc3339),
        "reconciled_at": s.reconciled_at.map(rfc3339),
        "created_by": s.created_by,
        "created_at": rfc3339(s.created_at),
        "updated_at": rfc3339(s.updated_at),
        "member_count_exact": s.member_count_exact,
        "member_count_computed_at": s.evaluated_at.or(Some(s.created_at)).map(rfc3339),
        "snapshot_of": s.snapshot_of,
        "snapshot_rule_version": s.snapshot_rule_version,
        "last_run": s.last_run.as_ref().map(|r| serde_json::json!({
            "run_id": r.run_id,
            "run_type": r.run_type,
            "status": r.status,
            "rule_version": r.rule_version,
            "users_evaluated": r.users_evaluated,
            "members_added": r.members_added,
            "members_removed": r.members_removed,
            "member_count": r.member_count,
            "started_at": rfc3339(r.started_at),
            "completed_at": r.completed_at.map(rfc3339),
            "error": r.error,
        })),
    })
}

pub fn export_to_json(e: &store::ExportJob) -> Value {
    // §7 examples serialize a pending export as "queued".
    let status = if e.status == "pending" {
        "queued".to_string()
    } else {
        e.status.clone()
    };
    let download_url = if e.status == "completed" {
        Some(format!("/v1/exports/{}", e.export_id))
    } else {
        None
    };
    serde_json::json!({
        "export_id": e.export_id,
        "kind": e.kind,
        "status": status,
        "params": e.params,
        "row_count": e.row_count,
        "file_bytes": e.file_bytes,
        "content_type": e.content_type,
        "download_url": download_url,
        "created_by": e.created_by,
        "created_at": rfc3339(e.created_at),
        "started_at": e.started_at.map(rfc3339),
        "completed_at": e.completed_at.map(rfc3339),
        "expires_at": e.expires_at.map(rfc3339),
        "error": e.error,
    })
}

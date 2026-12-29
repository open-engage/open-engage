use serde_json::Value;

use crate::segments::rfc3339;
use open_engage_storage::journeys as store;

pub fn journey_to_json(j: &store::Journey) -> Value {
    let d = &j.definition;
    serde_json::json!({
        "journey_id": j.journey_id,
        "name": j.name,
        "description": d.get("description").cloned().unwrap_or(Value::Null),
        "status": j.status,
        "version": j.version,
        "active_version": j.active_version,
        "reentry_policy": j.reentry_policy,
        "created_by": j.created_by,
        "created_at": rfc3339(j.created_at),
        "updated_at": rfc3339(j.updated_at),
        "trigger": d.get("trigger").cloned().unwrap_or(Value::Null),
        "entry_conditions": d.get("entry_conditions").cloned().unwrap_or(Value::Null),
        "exit_conditions": d.get("exit_conditions").cloned().unwrap_or_else(|| Value::Array(vec![])),
        "goals": d.get("goals").cloned().unwrap_or_else(|| Value::Array(vec![])),
        "entry_node_id": d.get("entry_node_id").cloned().unwrap_or(Value::Null),
        "nodes": d.get("nodes").cloned().unwrap_or_else(|| Value::Array(vec![])),
        "edges": d.get("edges").cloned().unwrap_or_else(|| Value::Array(vec![])),
    })
}

pub fn run_to_json(r: &store::JourneyRun) -> Value {
    serde_json::json!({
        "run_id": r.run_id,
        "journey_id": r.journey_id,
        "journey_version": r.journey_version,
        "user_id": r.user_id,
        "entry_epoch": r.entry_epoch,
        "status": r.status,
        "current_node_id": r.current_node_id,
        "context": r.context,
        "started_at": rfc3339(r.started_at),
        "ended_at": r.ended_at.map(rfc3339),
        "end_reason": r.end_reason,
        "updated_at": rfc3339(r.updated_at),
        "waiting_on": r.waiting_on.as_ref().map(|w| serde_json::json!({
            "node_id": w.node_id,
            "wait_type": w.wait_type,
            "event_type": w.event_type,
            "due_at": w.due_at.map(rfc3339),
        })),
        "goal_name": r.goal_name,
    })
}

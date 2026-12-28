//! Journey engine: definition validation (14 codes §8.6), deterministic
//! A/B (§8.7), re-entry policy, and the runtime state machine
//! (timer/event waits, condition, sends, webhook, update_attribute,
//! goal, end, exit-while-waiting). Worker entry: `tick`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use open_engage_contracts::{Config, FieldError};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::segments::{
    collect_event_preds, eval_rule, load_counts, parse_duration_secs, rfc3339, validate_rule,
};
use crate::{EngineError, Result};
use open_engage_storage::journeys as store;
use open_engage_storage::segments as seg_store;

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

fn fe(field: &str, code: &str, message: &str) -> FieldError {
    FieldError {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}

const NODE_TYPES: [&str; 10] = [
    "wait_duration",
    "wait_until_event",
    "condition",
    "ab_split",
    "send_email",
    "send_sms",
    "webhook",
    "update_attribute",
    "goal",
    "end",
];

/// Required outgoing edge labels per node type (ab_split handled dynamically).
fn required_labels(node: &Value) -> Vec<String> {
    match node.get("type").and_then(Value::as_str) {
        Some("wait_duration")
        | Some("send_email")
        | Some("send_sms")
        | Some("webhook")
        | Some("update_attribute")
        | Some("goal") => vec!["next".to_string()],
        Some("wait_until_event") => vec!["matched".to_string(), "timeout".to_string()],
        Some("condition") => vec!["true".to_string(), "false".to_string()],
        Some("ab_split") => node
            .get("variants")
            .and_then(Value::as_array)
            .map(|vs| {
                vs.iter()
                    .filter_map(|v| v.get("key").and_then(Value::as_str).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn valid_node_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn valid_event_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 100
        && s.chars().enumerate().all(|(i, c)| {
            if i == 0 {
                c.is_ascii_lowercase()
            } else {
                c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'
            }
        })
}

fn valid_duration_range(s: &str) -> bool {
    matches!(parse_duration_secs(s), Some(secs) if (1..=90 * 86_400).contains(&secs))
}

/// Validates a journey definition against §8.6. `reentry_policy` comes from
/// the request body (defaulted by the caller). Returns (errors, warnings).
pub async fn validate_journey(
    pool: &PgPool,
    def: &Value,
    reentry_policy: &str,
) -> (Vec<FieldError>, Vec<FieldError>) {
    let mut errors: Vec<FieldError> = Vec::new();
    let mut warnings: Vec<FieldError> = Vec::new();
    let nodes = def.get("nodes").and_then(Value::as_array);
    let node_list: &[Value] = nodes.map(Vec::as_slice).unwrap_or(&[]);
    if node_list.is_empty() {
        errors.push(fe("nodes", "journey_empty_nodes", "journey has no nodes"));
    }
    if node_list.len() > 50 {
        errors.push(fe(
            "nodes",
            "journey_invalid_node",
            "journey exceeds the maximum of 50 nodes",
        ));
    }
    if !matches!(reentry_policy, "never" | "after_completion" | "always") {
        errors.push(fe(
            "reentry_policy",
            "journey_invalid_reentry",
            "reentry_policy must be never, after_completion or always",
        ));
    }

    // Node ids/types.
    let mut ids: HashMap<String, usize> = HashMap::new();
    for (i, node) in node_list.iter().enumerate() {
        let id = node.get("id").and_then(Value::as_str).unwrap_or("");
        let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
        if !valid_node_id(id) {
            errors.push(fe(
                &format!("nodes[{i}].id"),
                "journey_invalid_node",
                "node id must match ^[a-z0-9_]{1,64}$",
            ));
        } else if ids.insert(id.to_string(), i).is_some() {
            errors.push(fe(
                &format!("nodes[{i}].id"),
                "journey_invalid_node",
                &format!("duplicate node id '{id}'"),
            ));
        }
        if !NODE_TYPES.contains(&ty) {
            errors.push(fe(
                &format!("nodes[{i}].type"),
                "journey_invalid_node",
                &format!("unknown node type '{ty}'"),
            ));
        }
    }
    let entry = def
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    if entry.is_empty() || !ids.contains_key(entry) {
        errors.push(fe(
            "entry_node_id",
            "journey_no_entry_node",
            "entry_node_id is missing or not a node",
        ));
    }

    // Goals defined.
    let goals = def
        .get("goals")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut goal_names: HashSet<String> = HashSet::new();
    for (i, g) in goals.iter().enumerate() {
        let name = g.get("name").and_then(Value::as_str).unwrap_or("");
        let ev = g.get("event").and_then(Value::as_str).unwrap_or("");
        let win = g.get("window").and_then(Value::as_str).unwrap_or("");
        if name.is_empty() || !valid_event_name(ev) || !valid_duration_range(win) {
            errors.push(fe(
                &format!("goals[{i}]"),
                "journey_invalid_goal",
                "goal requires a name, a valid event and a valid window",
            ));
        } else {
            goal_names.insert(name.to_string());
        }
    }

    // Per-node checks.
    let mut has_goal_node = false;
    for (i, node) in node_list.iter().enumerate() {
        let ty = node.get("type").and_then(Value::as_str).unwrap_or("");
        let base = format!("nodes[{i}]");
        match ty {
            "wait_duration" => {
                let dur = node.get("duration").and_then(Value::as_str).unwrap_or("");
                if !valid_duration_range(dur) {
                    errors.push(fe(
                        &format!("{base}.duration"),
                        "journey_invalid_duration",
                        "duration must be between PT1S and P90D",
                    ));
                }
            }
            "wait_until_event" => {
                let ev = node.get("event").and_then(Value::as_str).unwrap_or("");
                if !valid_event_name(ev) {
                    errors.push(fe(
                        &format!("{base}.event"),
                        "journey_invalid_node",
                        "wait_until_event requires a valid event name",
                    ));
                }
                let timeout = node.get("timeout").and_then(Value::as_str).unwrap_or("");
                if !timeout.is_empty() && !valid_duration_range(timeout) {
                    errors.push(fe(
                        &format!("{base}.timeout"),
                        "journey_invalid_duration",
                        "timeout must be between PT1S and P90D",
                    ));
                }
            }
            "condition" => match node.get("rule") {
                Some(rule) => {
                    for e in validate_rule(rule) {
                        errors.push(fe(
                            &format!("{base}.rule"),
                            "journey_invalid_rule",
                            &format!("{}: {}", e.code, e.message),
                        ));
                    }
                }
                None => errors.push(fe(
                    &format!("{base}.rule"),
                    "journey_invalid_node",
                    "condition requires a rule",
                )),
            },
            "ab_split" => {
                let variants = node
                    .get("variants")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut keys: HashSet<String> = HashSet::new();
                let mut sum: i64 = 0;
                let mut bad = variants.len() < 2 || variants.len() > 4;
                for v in &variants {
                    let key = v.get("key").and_then(Value::as_str).unwrap_or("");
                    let w = v.get("weight").and_then(Value::as_i64).unwrap_or(0);
                    if key.is_empty()
                        || key.len() > 32
                        || !key.starts_with(|c: char| c.is_ascii_lowercase())
                        || !key
                            .chars()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                        || !keys.insert(key.to_string())
                        || !(1..=99).contains(&w)
                    {
                        bad = true;
                    }
                    sum += w;
                }
                if !keys.contains("control") || sum != 100 {
                    bad = true;
                }
                if bad {
                    errors.push(fe(&format!("{base}.variants"), "journey_invalid_ab_split", "ab_split requires 2-4 unique variants incl. control, weights 1-99 summing to 100"));
                }
            }
            "send_email" | "send_sms" => {
                let want = if ty == "send_email" { "email" } else { "sms" };
                let tid_raw = node
                    .get("template_id")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let tid = tid_raw.parse::<Uuid>().ok();
                let channel = match tid {
                    Some(id) => store::template_channel(pool, id).await.unwrap_or_default(),
                    None => None,
                };
                if channel.as_deref() != Some(want) {
                    errors.push(fe(
                        &format!("{base}.template_id"),
                        "journey_template_missing",
                        "template_id not found or channel mismatch",
                    ));
                }
            }
            "webhook" => {
                let did_raw = node
                    .get("destination_id")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let exists = match did_raw.parse::<Uuid>() {
                    Ok(id) => store::destination_exists(pool, id).await.unwrap_or(false),
                    Err(_) => false,
                };
                if !exists {
                    errors.push(fe(
                        &format!("{base}.destination_id"),
                        "journey_destination_missing",
                        "destination_id not found",
                    ));
                }
            }
            "update_attribute" => {
                let has_attrs = node
                    .get("attributes")
                    .and_then(Value::as_object)
                    .is_some_and(|o| !o.is_empty() && o.len() <= 50);
                let has_single = node
                    .get("key")
                    .and_then(Value::as_str)
                    .is_some_and(|k| !k.is_empty());
                if !has_attrs && !has_single {
                    errors.push(fe(
                        &format!("{base}.attributes"),
                        "journey_invalid_node",
                        "update_attribute requires attributes (1-50 keys) or key/value",
                    ));
                }
            }
            "goal" => {
                has_goal_node = true;
                let goal = node.get("goal").and_then(Value::as_str).unwrap_or("");
                if !goal_names.contains(goal) {
                    errors.push(fe(
                        &format!("{base}.goal"),
                        "journey_invalid_goal",
                        "goal node names a goal not in goals",
                    ));
                }
            }
            _ => {}
        }
    }

    // Entry/exit rules.
    if let Some(rule) = def.get("entry_conditions").filter(|v| !v.is_null()) {
        for e in validate_rule(rule) {
            errors.push(fe(
                "entry_conditions",
                "journey_invalid_rule",
                &format!("{}: {}", e.code, e.message),
            ));
        }
    }
    let exits = def
        .get("exit_conditions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for (i, rule) in exits.iter().enumerate() {
        for e in validate_rule(rule) {
            errors.push(fe(
                &format!("exit_conditions[{i}]"),
                "journey_invalid_rule",
                &format!("{}: {}", e.code, e.message),
            ));
        }
    }

    // Trigger.
    let trigger = def.get("trigger");
    let ttype = trigger
        .and_then(|t| t.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let trigger_bad = match ttype {
        "api" => false,
        "event" => !trigger.is_some_and(|t| {
            t.get("event")
                .and_then(Value::as_str)
                .is_some_and(valid_event_name)
        }),
        "segment_enter" => match trigger
            .and_then(|t| t.get("segment_id"))
            .and_then(Value::as_str)
        {
            Some(sid) => match sid.parse::<Uuid>() {
                Ok(id) => !store::segment_exists(pool, id).await.unwrap_or(false),
                Err(_) => true,
            },
            None => true,
        },
        "scheduled" => {
            let cron_ok = trigger
                .and_then(|t| t.get("cron"))
                .and_then(Value::as_str)
                .is_some_and(|c| c.split_whitespace().count() == 5);
            let tz_ok = trigger
                .and_then(|t| t.get("timezone"))
                .and_then(Value::as_str)
                .is_some_and(|z| !z.is_empty());
            let seg_ok = trigger
                .and_then(|t| t.get("segment_id"))
                .and_then(Value::as_str)
                .is_some();
            !(cron_ok && tz_ok && seg_ok)
        }
        _ => true,
    };
    if trigger_bad {
        errors.push(fe(
            "trigger",
            "journey_trigger_invalid",
            "trigger is invalid",
        ));
    }

    // Edges.
    let edges = def
        .get("edges")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if edges.len() > 100 {
        errors.push(fe(
            "edges",
            "journey_edge_invalid",
            "journey exceeds the maximum of 100 edges",
        ));
    }
    let node_by_id: HashMap<&str, &Value> = node_list
        .iter()
        .filter_map(|n| n.get("id").and_then(Value::as_str).map(|id| (id, n)))
        .collect();
    let mut seen_edges: HashSet<(String, String)> = HashSet::new();
    let mut labels_present: HashMap<String, HashSet<String>> = HashMap::new();
    for (i, edge) in edges.iter().enumerate() {
        let from = edge.get("from").and_then(Value::as_str).unwrap_or("");
        let to = edge.get("to").and_then(Value::as_str).unwrap_or("");
        let label = edge.get("label").and_then(Value::as_str).unwrap_or("");
        let base = format!("edges[{i}]");
        let from_node = node_by_id.get(from);
        if from_node.is_none() || !node_by_id.contains_key(to) {
            errors.push(fe(
                &base,
                "journey_edge_invalid",
                "edge references an unknown node",
            ));
            continue;
        }
        let node: &Value = match from_node {
            Some(n) => n,
            None => continue,
        };
        if node.get("type").and_then(Value::as_str) == Some("end") {
            errors.push(fe(
                &base,
                "journey_edge_invalid",
                "end nodes have no outgoing edges",
            ));
            continue;
        }
        if !required_labels(node).iter().any(|l| l == label) {
            errors.push(fe(
                &base,
                "journey_edge_invalid",
                &format!("label '{label}' is not valid for this node type"),
            ));
            continue;
        }
        if !seen_edges.insert((from.to_string(), label.to_string())) {
            errors.push(fe(
                &base,
                "journey_edge_invalid",
                "duplicate (from,label) edge",
            ));
            continue;
        }
        labels_present
            .entry(from.to_string())
            .or_default()
            .insert(label.to_string());
    }
    for node in node_list {
        let id = node.get("id").and_then(Value::as_str).unwrap_or("");
        if node.get("type").and_then(Value::as_str) == Some("end") {
            continue;
        }
        for req in required_labels(node) {
            if !labels_present.get(id).is_some_and(|s| s.contains(&req)) {
                errors.push(fe(
                    "edges",
                    "journey_edge_invalid",
                    &format!("node '{id}' is missing required edge '{req}'"),
                ));
            }
        }
    }

    // Cycle + reachability (only meaningful with a valid entry).
    if !ids.is_empty() && ids.contains_key(entry) {
        let mut adj: HashMap<String, Vec<String>> = HashMap::new();
        for e in &edges {
            if let (Some(f), Some(t)) = (
                e.get("from").and_then(Value::as_str),
                e.get("to").and_then(Value::as_str),
            ) {
                adj.entry(f.to_string()).or_default().push(t.to_string());
            }
        }
        let mut color: HashMap<String, u8> = HashMap::new();
        fn visit(
            n: &str,
            adj: &HashMap<String, Vec<String>>,
            color: &mut HashMap<String, u8>,
            cycle: &mut bool,
        ) {
            color.insert(n.to_string(), 1);
            if let Some(nexts) = adj.get(n) {
                for m in nexts {
                    match color.get(m).copied().unwrap_or(0) {
                        1 => *cycle = true,
                        0 => visit(m, adj, color, cycle),
                        _ => {}
                    }
                }
            }
            color.insert(n.to_string(), 2);
        }
        let mut cycle = false;
        visit(entry, &adj, &mut color, &mut cycle);
        if cycle {
            errors.push(fe(
                "edges",
                "journey_cycle",
                "journey graph contains a cycle",
            ));
        }
        for id in ids.keys() {
            if !color.contains_key(id) {
                errors.push(fe(
                    "nodes",
                    "journey_unreachable_node",
                    &format!("node '{id}' is not reachable from entry_node_id"),
                ));
            }
        }
    }

    if !has_goal_node && goals.is_empty() {
        warnings.push(fe(
            "goals",
            "journey_no_goal",
            "journey has no goal definition",
        ));
    }
    if exits.is_empty() {
        warnings.push(fe(
            "exit_conditions",
            "journey_no_exit_condition",
            "journey has no exit conditions",
        ));
    }
    (errors, warnings)
}

/// Deterministic A/B bucket per §8.7: SHA256(journey_id:run_id:node_id),
/// big-endian u64 from the first 8 bytes mod 100, cumulative over variants
/// sorted ascending by key.
pub fn ab_variant(
    journey_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    variants: &[(String, i64)],
) -> String {
    let input = format!("{journey_id}:{run_id}:{node_id}");
    let digest = Sha256::digest(input.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);
    let bucket = i64::from_be_bytes(first) as u64 % 100;
    let mut sorted: Vec<(String, i64)> = variants.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut cum: u64 = 0;
    for (key, weight) in &sorted {
        cum += (*weight).max(0) as u64;
        if bucket < cum {
            return key.clone();
        }
    }
    sorted
        .last()
        .map(|v| v.0.clone())
        .unwrap_or_else(|| "control".to_string())
}

/// Deterministic journey message_id (§0/§9.1 formula).
pub fn journey_message_id(run_id: Uuid, node_id: &str, version: i32) -> String {
    let input = format!("{run_id}:{node_id}:{version}");
    hex::encode(Sha256::digest(input.as_bytes()))
}

/// Re-entry check. Returns true when a new run may start.
pub async fn reentry_allowed(
    pool: &PgPool,
    journey: &store::Journey,
    user_id: &str,
) -> Result<bool> {
    if store::has_active_run(pool, journey.journey_id, user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
    {
        return Ok(false);
    }
    match journey.reentry_policy.as_str() {
        "never" => Ok(store::count_runs(pool, journey.journey_id, user_id)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?
            == 0),
        "after_completion" => Ok(!store::has_run_in_statuses(
            pool,
            journey.journey_id,
            user_id,
            &["cancelled", "failed"],
        )
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?),
        _ => Ok(true), // always
    }
}

/// Creates a run when re-entry allows. Returns None when blocked.
pub async fn try_create_run(
    pool: &PgPool,
    journey: &store::Journey,
    user_id: &str,
    trigger_type: &str,
    extra_context: Value,
) -> Result<Option<store::JourneyRun>> {
    if !reentry_allowed(pool, journey, user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
    {
        return Ok(None);
    }
    let entry = journey
        .definition
        .get("entry_node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let epoch = store::count_runs(pool, journey.journey_id, user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
        + 1;
    let mut ctx = serde_json::json!({"trigger_type": trigger_type});
    if let Some(obj) = extra_context.as_object() {
        for (k, v) in obj {
            ctx[k] = v.clone();
        }
    }
    match store::create_run(
        pool,
        journey.journey_id,
        journey.version,
        user_id,
        epoch as i32,
        &entry,
        ctx,
    )
    .await
    {
        Ok(run) => Ok(Some(run)),
        Err(_) => Ok(None), // partial unique index / FK race: treat as blocked
    }
}

fn node_by_id<'a>(def: &'a Value, id: &str) -> Option<&'a Value> {
    def.get("nodes")
        .and_then(Value::as_array)
        .and_then(|nodes| {
            nodes
                .iter()
                .find(|n| n.get("id").and_then(Value::as_str) == Some(id))
        })
}

fn next_node(def: &Value, from: &str, label: &str) -> Option<String> {
    def.get("edges")
        .and_then(Value::as_array)
        .and_then(|edges| {
            edges.iter().find_map(|e| {
                if e.get("from").and_then(Value::as_str) == Some(from)
                    && e.get("label").and_then(Value::as_str) == Some(label)
                {
                    e.get("to").and_then(Value::as_str).map(str::to_string)
                } else {
                    None
                }
            })
        })
}

async fn eval_journey_rule(pool: &PgPool, user_id: &str, rule: &Value) -> Result<bool> {
    let preds = collect_event_preds(rule);
    let attrs = seg_store::profile_attributes(pool, user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
        .unwrap_or_else(|| Value::Object(Default::default()));
    let counts = load_counts(pool, user_id, &preds)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    Ok(eval_rule(rule, &attrs, &counts))
}

async fn exit_condition_met(pool: &PgPool, def: &Value, user_id: &str) -> Result<bool> {
    let exits = def
        .get("exit_conditions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for rule in &exits {
        if eval_journey_rule(pool, user_id, rule)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn emit_journey_event(
    pool: &PgPool,
    event_type: &str,
    run: &store::JourneyRun,
    at: DateTime<Utc>,
) {
    let payload = serde_json::json!({
        "event_id": Uuid::now_v7(),
        "type": event_type,
        "occurred_at": rfc3339(at),
        "data": {"journey_id": run.journey_id, "version": run.journey_version,
                 "run_id": run.run_id, "user_id": run.user_id},
    });
    let _ = store::emit_outbound(
        pool,
        event_type,
        &run.user_id,
        payload,
        &run.run_id.to_string(),
    )
    .await;
}

/// Executes a run from its current node (or via `via_label` from the node it
/// was waiting on) until it waits or terminates. `lease` fences run updates.
async fn execute_run(
    pool: &PgPool,
    run: &store::JourneyRun,
    lease: Uuid,
    via_label: Option<String>,
) -> Result<()> {
    let journey = match store::get_journey_version(pool, run.journey_id, run.journey_version)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
    {
        Some(j) => j,
        None => return Ok(()),
    };
    let def = journey.definition.clone();
    let mut context = run.context.clone();
    let mut current = run.current_node_id.clone().unwrap_or_default();

    // Entry conditions evaluated once per run.
    if context.get("entry_checked").is_none() {
        context["entry_checked"] = Value::Bool(true);
        if let Some(rule) = def.get("entry_conditions").filter(|v| !v.is_null()) {
            if !eval_journey_rule(pool, &run.user_id, rule)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?
            {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "exited",
                    Some(&current),
                    Some(context),
                    Some("entry_condition"),
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                let at = store::now(pool)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
                emit_journey_event(pool, "journey.exited", run, at).await;
                return Ok(());
            }
        }
    }

    if let Some(label) = via_label {
        match next_node(&def, &current, &label) {
            Some(next) => current = next,
            None => {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "failed",
                    Some(&current),
                    Some(context),
                    Some("error"),
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                return Ok(());
            }
        }
    }

    let max_steps = 64usize;
    for _ in 0..max_steps {
        let node = match node_by_id(&def, &current) {
            Some(n) => n.clone(),
            None => {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "failed",
                    Some(&current),
                    Some(context),
                    Some("error"),
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                return Ok(());
            }
        };
        let ty = node
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        match ty.as_str() {
            "wait_duration" => {
                let secs = node
                    .get("duration")
                    .and_then(Value::as_str)
                    .and_then(parse_duration_secs)
                    .unwrap_or(0);
                let due = Utc::now() + chrono::Duration::seconds(secs);
                store::insert_waiter(
                    pool,
                    run.run_id,
                    &current,
                    run.journey_id,
                    &run.user_id,
                    "duration",
                    None,
                    Some(due),
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "waiting",
                    Some(&current),
                    Some(context),
                    None,
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                return Ok(());
            }
            "wait_until_event" => {
                let ev = node
                    .get("event")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let due = node
                    .get("timeout")
                    .and_then(Value::as_str)
                    .and_then(parse_duration_secs)
                    .map(|secs| Utc::now() + chrono::Duration::seconds(secs));
                store::insert_waiter(
                    pool,
                    run.run_id,
                    &current,
                    run.journey_id,
                    &run.user_id,
                    "event",
                    Some(&ev),
                    due,
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "waiting",
                    Some(&current),
                    Some(context),
                    None,
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                return Ok(());
            }
            "condition" => {
                let matched = match node.get("rule") {
                    Some(rule) => eval_journey_rule(pool, &run.user_id, rule)
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?,
                    None => false,
                };
                let label = if matched { "true" } else { "false" };
                current = match next_node(&def, &current, label) {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                        return Ok(());
                    }
                };
            }
            "ab_split" => {
                let variants: Vec<(String, i64)> = node
                    .get("variants")
                    .and_then(Value::as_array)
                    .map(|vs| {
                        vs.iter()
                            .map(|v| {
                                (
                                    v.get("key")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                    v.get("weight").and_then(Value::as_i64).unwrap_or(0),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let chosen = ab_variant(run.journey_id, run.run_id, &current, &variants);
                context[&current] = Value::String(chosen.clone());
                current = match next_node(&def, &current, &chosen) {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                        return Ok(());
                    }
                };
            }
            "send_email" | "send_sms" => {
                let (channel, provider) = if ty == "send_email" {
                    ("email", "ses")
                } else {
                    ("sms", "twilio")
                };
                let template_id = node
                    .get("template_id")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<Uuid>().ok());
                let message_id = journey_message_id(run.run_id, &current, run.journey_version);
                let idem = format!("journey:{}:{}:{}", run.run_id, current, run.journey_version);
                store::record_send(
                    pool,
                    &message_id,
                    &idem,
                    &run.user_id,
                    channel,
                    provider,
                    run.journey_id,
                    run.run_id,
                    &current,
                    run.journey_version,
                    template_id,
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                        return Ok(());
                    }
                };
            }
            "webhook" => {
                let payload = node
                    .get("payload")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let job_payload = serde_json::json!({
                    "destination_id": node.get("destination_id").cloned().unwrap_or(Value::Null),
                    "run_id": run.run_id,
                    "journey_id": run.journey_id,
                    "user_id": run.user_id,
                    "node_id": current,
                    "payload": payload,
                });
                let dedupe = format!(
                    "journey-webhook:{}:{}:{}",
                    run.run_id, current, run.journey_version
                );
                store::enqueue_webhook_job(pool, job_payload, &dedupe)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                        return Ok(());
                    }
                };
            }
            "update_attribute" => {
                let attrs = if let Some(obj) = node.get("attributes").and_then(Value::as_object) {
                    Value::Object(obj.clone())
                } else {
                    let key = node
                        .get("key")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let mut obj = serde_json::Map::new();
                    obj.insert(key, node.get("value").cloned().unwrap_or(Value::Null));
                    Value::Object(obj)
                };
                store::update_attribute(pool, &run.user_id, attrs)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                        return Ok(());
                    }
                };
            }
            "goal" => {
                let goal_key = node
                    .get("goal")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let ev_type = def.get("goals").and_then(Value::as_array).and_then(|gs| {
                    gs.iter().find_map(|g| {
                        if g.get("name").and_then(Value::as_str) == Some(goal_key.as_str()) {
                            g.get("event").and_then(Value::as_str).map(str::to_string)
                        } else {
                            None
                        }
                    })
                });
                let at = store::now(pool)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
                store::insert_goal(
                    pool,
                    run.run_id,
                    run.journey_id,
                    &run.user_id,
                    Some(&current),
                    &goal_key,
                    ev_type.as_deref(),
                    None,
                    at,
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                current = match next_node(&def, &current, "next") {
                    Some(n) => n,
                    None => {
                        let _ = store::set_run_state(
                            pool,
                            run.run_id,
                            Some(lease),
                            "failed",
                            Some(&current),
                            Some(context),
                            Some("error"),
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                        return Ok(());
                    }
                };
            }
            "end" => {
                let outcome = node
                    .get("outcome")
                    .and_then(Value::as_str)
                    .unwrap_or("completed");
                let (status, reason) = if outcome == "exited" {
                    ("exited", "exited")
                } else {
                    ("completed", "completed")
                };
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    status,
                    Some(&current),
                    Some(context),
                    Some(reason),
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                let at = store::now(pool)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
                let ev_type = if outcome == "exited" {
                    "journey.exited"
                } else {
                    "journey.completed"
                };
                emit_journey_event(pool, ev_type, run, at).await;
                // Goal reached via end node: keep goal_name derived from goals.
                return Ok(());
            }
            _ => {
                let _ = store::set_run_state(
                    pool,
                    run.run_id,
                    Some(lease),
                    "failed",
                    Some(&current),
                    Some(context),
                    Some("error"),
                )
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
                return Ok(());
            }
        }
    }
    let _ = store::set_run_state(
        pool,
        run.run_id,
        Some(lease),
        "failed",
        Some(&current),
        Some(context),
        Some("error"),
    )
    .await
    .map_err(|e| EngineError::Storage(e.to_string()))?;
    Ok(())
}

/// Exits a waiting run on its exit conditions (waiter cancelled, no sends).
async fn exit_waiting_run(pool: &PgPool, run: &store::JourneyRun, lease: Uuid) -> Result<bool> {
    let journey = match store::get_journey_version(pool, run.journey_id, run.journey_version)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
    {
        Some(j) => j,
        None => return Ok(false),
    };
    if !exit_condition_met(pool, &journey.definition, &run.user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
    {
        return Ok(false);
    }
    // Claim the waiting run first so the fenced terminal update lands
    // (a waiting run carries no lease to fence against).
    if store::claim_waiting_run(pool, run.run_id, lease)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
        .is_none()
    {
        return Ok(false);
    }
    if let Some(node) = &run.current_node_id {
        let _ = store::cancel_waiter(pool, run.run_id, node, "exit").await;
    }
    let _ = store::set_run_state(
        pool,
        run.run_id,
        Some(lease),
        "exited",
        run.current_node_id.as_deref(),
        None,
        Some("exit_condition"),
    )
    .await
    .map_err(|e| EngineError::Storage(e.to_string()))?;
    let at = store::now(pool)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    emit_journey_event(pool, "journey.exited", run, at).await;
    Ok(true)
}

async fn record_goals_for_event(pool: &PgPool, signal: &store::Signal) -> Result<()> {
    let ev = match &signal.event_type {
        Some(e) => e.clone(),
        None => return Ok(()),
    };
    let runs = store::list_open_runs_for_user(pool, &signal.user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for run in &runs {
        let journey = match store::get_journey_version(pool, run.journey_id, run.journey_version)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?
        {
            Some(j) => j,
            None => continue,
        };
        let goals = journey
            .definition
            .get("goals")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for g in &goals {
            if g.get("event").and_then(Value::as_str) == Some(ev.as_str()) {
                let win = g
                    .get("window")
                    .and_then(Value::as_str)
                    .and_then(parse_duration_secs)
                    .unwrap_or(0);
                let within = signal.occurred_at <= run.started_at + chrono::Duration::seconds(win)
                    && signal.occurred_at >= run.started_at - chrono::Duration::seconds(300);
                if within {
                    if let Some(name) = g.get("name").and_then(Value::as_str) {
                        store::insert_goal(
                            pool,
                            run.run_id,
                            run.journey_id,
                            &run.user_id,
                            None,
                            name,
                            Some(&ev),
                            signal.event_id,
                            signal.occurred_at,
                        )
                        .await
                        .map_err(|e| EngineError::Storage(e.to_string()))?;
                    }
                }
            }
        }
    }
    Ok(())
}

async fn process_event_signal(
    pool: &PgPool,
    signal: &store::Signal,
    lease: Uuid,
) -> Result<String> {
    // 1) Goals from the event.
    let _ = record_goals_for_event(pool, signal).await;
    // 2) Wait-until-event matches take precedence over exits.
    let mut matched_any = false;
    if let Some(ev) = &signal.event_type {
        let waiters = store::claim_waiters_for_event(pool, ev, &signal.user_id, lease, 50)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        for w in waiters {
            matched_any = true;
            let run = match store::claim_waiting_run(pool, w.run_id, lease)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?
            {
                Some(r) => r,
                None => {
                    let _ = store::release_waiter(pool, w.run_id, &w.node_id, lease).await;
                    continue;
                }
            };
            if store::fire_waiter(pool, w.run_id, &w.node_id, lease, "event", signal.event_id)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?
            {
                execute_run(pool, &run, lease, Some("matched".to_string()))
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
            }
        }
    }
    // 3) Exit conditions for runs still waiting for this user.
    let waiting = store::list_waiting_runs(pool, 200)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for run in waiting.iter().filter(|r| r.user_id == signal.user_id) {
        let _ = exit_waiting_run(pool, run, lease).await;
    }
    // 4) Event-trigger fan-out.
    let mut blocked = false;
    let active = store::list_active_journeys(pool)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for journey in &active {
        let trig = journey
            .definition
            .get("trigger")
            .cloned()
            .unwrap_or(Value::Null);
        if trig.get("type").and_then(Value::as_str) == Some("event")
            && trig.get("event").and_then(Value::as_str) == signal.event_type.as_deref()
        {
            if let Some(rule) = journey
                .definition
                .get("entry_conditions")
                .filter(|v| !v.is_null())
            {
                if !eval_journey_rule(pool, &signal.user_id, rule)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?
                {
                    continue;
                }
            }
            let extra = serde_json::json!({"trigger_event_id": signal.event_id});
            match try_create_run(pool, journey, &signal.user_id, "event", extra)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?
            {
                Some(_) => {}
                None => blocked = true,
            }
        }
    }
    let _ = matched_any;
    Ok(if blocked {
        "failed:reentry_blocked".to_string()
    } else {
        "processed".to_string()
    })
}

async fn process_segment_signal(
    pool: &PgPool,
    signal: &store::Signal,
    enter: bool,
) -> Result<String> {
    if !enter {
        return Ok("processed".to_string());
    }
    let segment_id = signal
        .payload
        .get("segment_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let active = store::list_active_journeys(pool)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let mut blocked = false;
    for journey in &active {
        let trig = journey
            .definition
            .get("trigger")
            .cloned()
            .unwrap_or(Value::Null);
        if trig.get("type").and_then(Value::as_str) == Some("segment_enter")
            && trig.get("segment_id").and_then(Value::as_str) == Some(segment_id)
        {
            if let Some(rule) = journey
                .definition
                .get("entry_conditions")
                .filter(|v| !v.is_null())
            {
                if !eval_journey_rule(pool, &signal.user_id, rule)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?
                {
                    continue;
                }
            }
            match try_create_run(
                pool,
                journey,
                &signal.user_id,
                "segment_enter",
                serde_json::json!({}),
            )
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?
            {
                Some(_) => {}
                None => blocked = true,
            }
        }
    }
    Ok(if blocked {
        "failed:reentry_blocked".to_string()
    } else {
        "processed".to_string()
    })
}

/// One worker pass: signals, due waiters, running runs, exit scan.
pub async fn tick(pool: &PgPool, _cfg: &Config) -> Result<()> {
    // 1) Signals (event waits/exits/triggers, segment enters).
    let lease = Uuid::now_v7();
    let signals = store::claim_signals(pool, lease, 100)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for signal in &signals {
        let outcome = match signal.signal_type.as_str() {
            "event" => process_event_signal(pool, signal, lease).await,
            "segment_enter" => process_segment_signal(pool, signal, true).await,
            "segment_exit" | "api_trigger" => Ok("processed".to_string()),
            "scheduled" => process_scheduled_signal(pool, signal).await,
            _ => Ok("processed".to_string()),
        };
        match outcome {
            Ok(status) if status == "processed" => {
                let _ =
                    store::complete_signal(pool, signal.signal_id, lease, "processed", None).await;
            }
            Ok(status) => {
                let err = status.strip_prefix("failed:").unwrap_or("reentry_blocked");
                let _ = store::complete_signal(pool, signal.signal_id, lease, "failed", Some(err))
                    .await;
            }
            Err(e) => {
                let _ = store::complete_signal(
                    pool,
                    signal.signal_id,
                    lease,
                    "failed",
                    Some(&e.to_string()),
                )
                .await;
            }
        }
    }

    // 2) Due waiters (duration timers + event-wait timeouts).
    let due = store::claim_due_waiters(pool, lease, 100)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for w in &due {
        let run = match store::claim_waiting_run(pool, w.run_id, lease).await {
            Ok(Some(r)) => r,
            _ => {
                let _ = store::release_waiter(pool, w.run_id, &w.node_id, lease).await;
                continue;
            }
        };
        // Exit conditions are evaluated while waiting: a due timer whose
        // exit condition now holds exits instead of advancing.
        let journey = store::get_journey_version(pool, run.journey_id, run.journey_version)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        let should_exit = match &journey {
            Some(j) => exit_condition_met(pool, &j.definition, &run.user_id).await?,
            None => false,
        };
        if should_exit {
            let _ = store::cancel_waiter(pool, w.run_id, &w.node_id, "exit").await;
            let _ = store::set_run_state(
                pool,
                run.run_id,
                Some(lease),
                "exited",
                run.current_node_id.as_deref(),
                None,
                Some("exit_condition"),
            )
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
            let at = store::now(pool)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
            emit_journey_event(pool, "journey.exited", &run, at).await;
            continue;
        }
        let reason = if w.wait_type == "event" {
            "timeout"
        } else {
            "timer"
        };
        let label = if w.wait_type == "event" {
            "timeout"
        } else {
            "next"
        };
        if store::fire_waiter(pool, w.run_id, &w.node_id, lease, reason, None)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?
        {
            execute_run(pool, &run, lease, Some(label.to_string()))
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
        }
    }

    // 3) Running runs (fresh triggers and resumed runs).
    let running = store::claim_running_runs(pool, lease, 100)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for run in &running {
        let _ = execute_run(pool, run, lease, None).await;
    }

    // 4) Exit-while-waiting scan for remaining waiting runs.
    let waiting = store::list_waiting_runs(pool, 100)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for run in &waiting {
        let _ = exit_waiting_run(pool, run, lease).await;
    }
    Ok(())
}

async fn process_scheduled_signal(pool: &PgPool, signal: &store::Signal) -> Result<String> {
    // Scheduled signals carry {journey_id, segment_id} in payload.
    let journey_id = signal
        .payload
        .get("journey_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Uuid>().ok());
    let segment_id = signal
        .payload
        .get("segment_id")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<Uuid>().ok());
    let (Some(jid), Some(sid)) = (journey_id, segment_id) else {
        return Ok("processed".into());
    };
    let journey = match store::get_active_journey(pool, jid)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
    {
        Some(j) => j,
        None => return Ok("processed".into()),
    };
    let members = seg_store::all_members_for_export(pool, sid)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for m in &members {
        let _ = try_create_run(
            pool,
            &journey,
            &m.user_id,
            "scheduled",
            serde_json::json!({}),
        )
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    }
    Ok("processed".into())
}

#[cfg(test)]
#[allow(clippy::assertions_on_constants)]
mod tests {
    use super::*;
    use open_engage_testkit::TestDb;

    fn cfg() -> Config {
        Config {
            database_url: String::new(),
            master_key: Vec::new(),
            pii_hash_key: Vec::new(),
            kdl_dsn: None,
            export_dir: String::new(),
            http_addr: String::new(),
            metrics_public: false,
            allow_insecure_webhooks: false,
        }
    }

    fn must<T>(r: std::result::Result<T, impl std::fmt::Debug>) -> T {
        match r {
            Ok(v) => v,
            Err(e) => {
                assert!(false, "expected Ok, got {e:?}");
                std::process::abort()
            }
        }
    }

    async fn seed_profile(pool: &PgPool, user: &str, attrs: Value) {
        let _ = sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
             ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
        )
        .bind(user)
        .bind(attrs)
        .execute(pool)
        .await;
    }

    async fn seed_template(pool: &PgPool, channel: &str) -> Uuid {
        must(sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO delivery.templates (name, channel, version, body) VALUES ($1, $2, 1, 'x') RETURNING template_id",
        )
        .bind(format!("tpl_{channel}_{}", Uuid::now_v7()))
        .bind(channel)
        .fetch_one(pool)
        .await)
    }

    fn simple_def(template_email: Uuid, template_sms: Uuid) -> Value {
        serde_json::json!({
            "name": "j1",
            "description": "test",
            "trigger": {"type":"api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [{"name":"purchase","event":"order_completed","window":"P7D"}],
            "entry_node_id": "wait_1",
            "nodes": [
                {"id":"wait_1","type":"wait_duration","duration":"P1D"},
                {"id":"send_1","type":"send_email","template_id": template_email},
                {"id":"goal_1","type":"goal","goal":"purchase"},
                {"id":"end_1","type":"end","outcome":"completed"}
            ],
            "edges": [
                {"from":"wait_1","to":"send_1","label":"next"},
                {"from":"send_1","to":"goal_1","label":"next"},
                {"from":"goal_1","to":"end_1","label":"next"}
            ],
            "_sms": template_sms
        })
    }

    #[test]
    fn ab_split_deterministic_and_message_id() {
        let jid = Uuid::now_v7();
        let rid = Uuid::now_v7();
        let variants = vec![("control".to_string(), 50), ("variant_a".to_string(), 50)];
        let a = ab_variant(jid, rid, "split_email", &variants);
        let b = ab_variant(jid, rid, "split_email", &variants);
        assert_eq!(a, b);
        // Recompute §8.7 formula independently.
        let input = format!("{jid}:{rid}:split_email");
        let digest = Sha256::digest(input.as_bytes());
        let mut first = [0u8; 8];
        first.copy_from_slice(&digest[..8]);
        let bucket = u64::from_be_bytes(first) % 100;
        let expect = if bucket < 50 { "control" } else { "variant_a" };
        assert_eq!(a, expect);
        let mid = journey_message_id(rid, "send_1", 2);
        assert_eq!(mid.len(), 64);
        assert_eq!(mid, journey_message_id(rid, "send_1", 2));
        assert_ne!(mid, journey_message_id(rid, "send_1", 3));
    }

    #[tokio::test]
    async fn journey_timer_wake_advances_and_sends_once() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({}),
        )
        .await;
        let te = seed_template(pool, "email").await;
        let ts = seed_template(pool, "sms").await;
        let mut def = simple_def(te, ts);
        if let Some(obj) = def.as_object_mut() {
            obj.remove("_sms");
        }
        let journey = must(store::create_journey(pool, "j1", "after_completion", def, None).await);
        assert!(must(
            store::activate_journey(pool, journey.journey_id, 1).await
        ));
        let active = must(store::get_active_journey(pool, journey.journey_id).await)
            .unwrap_or_else(|| {
                assert!(false, "active journey");
                std::process::abort()
            });
        let run = must(
            try_create_run(
                pool,
                &active,
                "usr_00000000000000000000000000000001",
                "api",
                serde_json::json!({}),
            )
            .await,
        )
        .unwrap_or_else(|| {
            assert!(false, "run created");
            std::process::abort()
        });
        // First tick: run reaches wait_duration.
        assert!(tick(pool, &cfg()).await.is_ok());
        let waiting = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert_eq!(waiting.status, "waiting");
        assert!(waiting.waiting_on.is_some());
        // Rewind due_at to the past; tick should fire timer, send, goal, end.
        let _ = sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' WHERE run_id = $1",
        )
        .bind(run.run_id)
        .execute(pool)
        .await;
        assert!(tick(pool, &cfg()).await.is_ok());
        let done = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert_eq!(done.status, "completed", "{done:?}");
        assert_eq!(done.goal_name.as_deref(), Some("purchase"));
        // Exactly one ledger row + one send job (duplicate tick is a no-op).
        let ledger: i64 = must(
            sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger WHERE run_id = $1")
                .bind(run.run_id)
                .fetch_one(pool)
                .await,
        );
        assert_eq!(ledger, 1);
        assert!(tick(pool, &cfg()).await.is_ok());
        let jobs: i64 = must(sqlx::query_scalar("SELECT count(*) FROM delivery.jobs WHERE kind = 'delivery.send' AND payload->>'message_id' IS NOT NULL")
            .fetch_one(pool).await);
        assert_eq!(jobs, 1);
        db.teardown().await;
    }

    #[tokio::test]
    async fn event_wait_exit_via_signal_no_send() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({}),
        )
        .await;
        let te = seed_template(pool, "email").await;
        let def = serde_json::json!({
            "name":"exitj",
            "trigger":{"type":"api"},
            "entry_conditions": null,
            "exit_conditions":[{"type":"event","event":"order_completed","window":"P7D","op":"gte","count":1}],
            "goals":[],
            "entry_node_id":"wait_1",
            "nodes":[
                {"id":"wait_1","type":"wait_duration","duration":"P1D"},
                {"id":"send_1","type":"send_email","template_id": te},
                {"id":"end_1","type":"end","outcome":"completed"}
            ],
            "edges":[
                {"from":"wait_1","to":"send_1","label":"next"},
                {"from":"send_1","to":"end_1","label":"next"}
            ]
        });
        let journey = must(store::create_journey(pool, "exitj", "always", def, None).await);
        assert!(must(
            store::activate_journey(pool, journey.journey_id, 1).await
        ));
        let active = must(store::get_active_journey(pool, journey.journey_id).await)
            .unwrap_or_else(|| {
                assert!(false, "active");
                std::process::abort()
            });
        let run = must(
            try_create_run(
                pool,
                &active,
                "usr_00000000000000000000000000000001",
                "api",
                serde_json::json!({}),
            )
            .await,
        )
        .unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert!(tick(pool, &cfg()).await.is_ok());
        let waiting = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert_eq!(waiting.status, "waiting");
        // Order event + signal (as ingest would write), then tick exits the run.
        let ev_id = Uuid::now_v7();
        let _ = sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES (clock_timestamp(), $1, $2, 'order_completed')",
        )
        .bind(ev_id)
        .bind("usr_00000000000000000000000000000001")
        .execute(pool)
        .await;
        let _ = sqlx::query(
            "INSERT INTO journeys.journey_signals (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at) \
             VALUES ('event', $1, $2, 'order_completed', 'usr_00000000000000000000000000000001', clock_timestamp()) \
             ON CONFLICT (dedupe_key) DO NOTHING",
        )
        .bind(format!("event:{ev_id}"))
        .bind(ev_id)
        .execute(pool)
        .await;
        assert!(tick(pool, &cfg()).await.is_ok());
        let after = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert_eq!(after.status, "exited", "{after:?}");
        assert_eq!(after.end_reason.as_deref(), Some("exit_condition"));
        let ledger: i64 = must(
            sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger WHERE run_id = $1")
                .bind(run.run_id)
                .fetch_one(pool)
                .await,
        );
        assert_eq!(ledger, 0, "no send enqueued on exit-while-waiting");
        db.teardown().await;
    }

    #[tokio::test]
    async fn reentry_blocked_while_active() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({}),
        )
        .await;
        let def = serde_json::json!({
            "name":"rej",
            "trigger":{"type":"api"},
            "entry_conditions":null,"exit_conditions":[],"goals":[],
            "entry_node_id":"wait_1",
            "nodes":[
                {"id":"wait_1","type":"wait_duration","duration":"P1D"},
                {"id":"end_1","type":"end","outcome":"completed"}
            ],
            "edges":[{"from":"wait_1","to":"end_1","label":"next"}]
        });
        let journey = must(store::create_journey(pool, "rej", "after_completion", def, None).await);
        assert!(must(
            store::activate_journey(pool, journey.journey_id, 1).await
        ));
        let active = must(store::get_active_journey(pool, journey.journey_id).await)
            .unwrap_or_else(|| {
                assert!(false, "active");
                std::process::abort()
            });
        let first = must(
            try_create_run(
                pool,
                &active,
                "usr_00000000000000000000000000000001",
                "api",
                serde_json::json!({}),
            )
            .await,
        );
        assert!(first.is_some());
        assert!(tick(pool, &cfg()).await.is_ok());
        let second = must(
            try_create_run(
                pool,
                &active,
                "usr_00000000000000000000000000000001",
                "api",
                serde_json::json!({}),
            )
            .await,
        );
        assert!(second.is_none(), "re-entry blocked while active");
        db.teardown().await;
    }

    #[tokio::test]
    async fn event_wait_matched_advances() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({}),
        )
        .await;
        let def = serde_json::json!({
            "name":"waitj",
            "trigger":{"type":"api"},
            "entry_conditions":null,"exit_conditions":[],
            "goals":[{"name":"purchase","event":"order_completed","window":"P7D"}],
            "entry_node_id":"wait_ev",
            "nodes":[
                {"id":"wait_ev","type":"wait_until_event","event":"order_completed","timeout":"P2D"},
                {"id":"goal_1","type":"goal","goal":"purchase"},
                {"id":"end_1","type":"end","outcome":"completed"},
                {"id":"end_t","type":"end","outcome":"completed"}
            ],
            "edges":[
                {"from":"wait_ev","to":"goal_1","label":"matched"},
                {"from":"wait_ev","to":"end_t","label":"timeout"},
                {"from":"goal_1","to":"end_1","label":"next"}
            ]
        });
        let journey = must(store::create_journey(pool, "waitj", "always", def, None).await);
        assert!(must(
            store::activate_journey(pool, journey.journey_id, 1).await
        ));
        let active = must(store::get_active_journey(pool, journey.journey_id).await)
            .unwrap_or_else(|| {
                assert!(false, "active");
                std::process::abort()
            });
        let run = must(
            try_create_run(
                pool,
                &active,
                "usr_00000000000000000000000000000001",
                "api",
                serde_json::json!({}),
            )
            .await,
        )
        .unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert!(tick(pool, &cfg()).await.is_ok());
        let ev_id = Uuid::now_v7();
        let _ = sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES (clock_timestamp(), $1, $2, 'order_completed')",
        )
        .bind(ev_id)
        .bind("usr_00000000000000000000000000000001")
        .execute(pool)
        .await;
        let _ = sqlx::query(
            "INSERT INTO journeys.journey_signals (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at) \
             VALUES ('event', $1, $2, 'order_completed', 'usr_00000000000000000000000000000001', clock_timestamp()) \
             ON CONFLICT (dedupe_key) DO NOTHING",
        )
        .bind(format!("event:{ev_id}"))
        .bind(ev_id)
        .execute(pool)
        .await;
        assert!(tick(pool, &cfg()).await.is_ok());
        let after = must(store::get_run(pool, run.run_id).await).unwrap_or_else(|| {
            assert!(false, "run");
            std::process::abort()
        });
        assert_eq!(after.status, "completed", "{after:?}");
        assert_eq!(after.goal_name.as_deref(), Some("purchase"));
        db.teardown().await;
    }

    #[tokio::test]
    async fn validate_reports_codes() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let bad = serde_json::json!({
            "name":"bad","trigger":{"type":"nope"},"entry_node_id":"missing",
            "nodes":[{"id":"a","type":"wait_duration","duration":"P999D"}],
            "edges":[]
        });
        let (errors, warnings) = validate_journey(pool, &bad, "bogus").await;
        let codes: Vec<&str> = errors.iter().map(|e| e.code.as_str()).collect();
        assert!(codes.contains(&"journey_invalid_reentry"), "{codes:?}");
        assert!(codes.contains(&"journey_no_entry_node"), "{codes:?}");
        assert!(codes.contains(&"journey_invalid_duration"), "{codes:?}");
        assert!(codes.contains(&"journey_trigger_invalid"), "{codes:?}");
        assert!(codes.contains(&"journey_edge_invalid"), "{codes:?}");
        assert!(warnings.iter().any(|w| w.code == "journey_no_goal"));
        db.teardown().await;
    }
}

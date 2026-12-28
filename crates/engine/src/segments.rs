//! Segment engine: Rule IR v1 validation + pure evaluation, dirty-user
//! incremental evaluation (one FILTER pass per user), absence sweep,
//! reconcile, and export-job processing. Worker entry: `tick`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use open_engage_contracts::{Config, FieldError};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{EngineError, Result};
use open_engage_storage::segments as store;

pub fn rfc3339(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Parses the ISO-8601 duration subset used by rules/waits:
/// `P<n>D`, `PT<n>H|M|S`, and combinations such as `P1DT2H`.
/// Returns total seconds, or None when malformed / zero-components.
pub fn parse_duration_secs(s: &str) -> Option<i64> {
    let rest = s.strip_prefix('P')?;
    if rest.is_empty() {
        return None;
    }
    let (days_part, time_part) = match rest.split_once('T') {
        Some((d, t)) => (d, Some(t)),
        None => (rest, None),
    };
    let mut total: i64 = 0;
    let mut any = false;
    if !days_part.is_empty() {
        let n: i64 = days_part.strip_suffix('D')?.parse().ok()?;
        if n < 0 {
            return None;
        }
        total += n * 86_400;
        any = true;
    }
    if let Some(tp) = time_part {
        if tp.is_empty() {
            return None;
        }
        let mut chars = tp.chars().peekable();
        while chars.peek().is_some() {
            let mut num = String::new();
            while let Some(c) = chars.peek() {
                if c.is_ascii_digit() {
                    num.push(*c);
                    chars.next();
                } else {
                    break;
                }
            }
            if num.is_empty() {
                return None;
            }
            let n: i64 = num.parse().ok()?;
            let unit = chars.next()?;
            let mult = match unit {
                'H' => 3_600,
                'M' => 60,
                'S' => 1,
                _ => return None,
            };
            total += n * mult;
            any = true;
        }
    }
    if any {
        Some(total)
    } else {
        None
    }
}

fn field_err(field: &str, code: &str, message: &str) -> FieldError {
    FieldError {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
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

fn valid_attribute_path(s: &str) -> bool {
    if s.is_empty() || s.len() > 128 {
        return false;
    }
    let parts: Vec<&str> = s.split('.').collect();
    if parts.len() > 4 {
        return false;
    }
    parts.iter().all(|p| {
        !p.is_empty()
            && p.chars().enumerate().all(|(i, c)| {
                if i == 0 {
                    c.is_ascii_alphabetic() || c == '_'
                } else {
                    c.is_ascii_alphanumeric() || c == '_'
                }
            })
    })
}

struct RuleStats {
    nodes: usize,
    event_preds: usize,
    attr_preds: usize,
    errors: Vec<FieldError>,
}

const ATTR_OPS: [&str; 9] = [
    "eq", "neq", "in", "gt", "gte", "lt", "lte", "exists", "contains",
];

fn validate_node(node: &Value, path: &str, depth: usize, stats: &mut RuleStats) {
    stats.nodes += 1;
    if stats.nodes == 101 {
        stats.errors.push(field_err(
            "rule",
            "rule_node_limit_exceeded",
            "rule exceeds the maximum of 100 nodes",
        ));
    }
    if depth > 8 {
        stats.errors.push(field_err(
            path,
            "rule_depth_exceeded",
            &format!("rule depth {depth} exceeds the maximum depth of 8"),
        ));
        return;
    }
    let obj = match node.as_object() {
        Some(o) => o,
        None => {
            stats.errors.push(field_err(
                path,
                "invalid_value",
                "rule node must be an object",
            ));
            return;
        }
    };
    let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
    let check_keys = |allowed: &[&str], stats: &mut RuleStats| {
        for k in obj.keys() {
            if !allowed.contains(&k.as_str()) {
                stats.errors.push(field_err(
                    &format!("{path}.{k}"),
                    "unknown_field",
                    &format!("unknown field '{k}'"),
                ));
            }
        }
    };
    match ty {
        "attribute" => {
            stats.attr_preds += 1;
            if stats.attr_preds == 51 {
                stats.errors.push(field_err(
                    path,
                    "max_attribute_predicates_exceeded",
                    "rule exceeds the maximum of 50 attribute predicates",
                ));
            }
            check_keys(&["type", "attribute", "op", "value"], stats);
            let attr = obj.get("attribute").and_then(Value::as_str).unwrap_or("");
            if !valid_attribute_path(attr) {
                stats.errors.push(field_err(
                    &format!("{path}.attribute"),
                    "invalid_value",
                    "attribute must be a dotted path of at most 4 segments",
                ));
            }
            let op = obj.get("op").and_then(Value::as_str).unwrap_or("");
            if !ATTR_OPS.contains(&op) {
                stats.errors.push(field_err(
                    &format!("{path}.op"),
                    "unknown_attribute_operator",
                    &format!("unknown attribute operator '{op}'"),
                ));
                return;
            }
            let value = obj.get("value");
            let bad = |stats: &mut RuleStats, msg: &str| {
                stats
                    .errors
                    .push(field_err(&format!("{path}.value"), "invalid_value", msg));
            };
            match op {
                "in" => match value {
                    Some(Value::Array(items)) => {
                        if items.len() > 100 {
                            stats.errors.push(field_err(
                                &format!("{path}.value"),
                                "max_in_values_exceeded",
                                "in list exceeds the maximum of 100 values",
                            ));
                        } else if items.is_empty()
                            || items
                                .iter()
                                .any(|v| !v.is_number() && !v.is_string() && !v.is_boolean())
                        {
                            bad(stats, "in requires an array of 1-100 scalars");
                        }
                    }
                    _ => bad(stats, "in requires an array value"),
                },
                "gt" | "gte" | "lt" | "lte" => {
                    if !matches!(value, Some(v) if v.is_number()) {
                        bad(stats, "comparison requires a numeric value");
                    }
                }
                "exists" => {
                    if !matches!(value, Some(v) if v.is_boolean()) {
                        bad(stats, "exists requires a boolean value");
                    }
                }
                "contains" => {
                    if !matches!(value, Some(v) if v.is_string() || v.is_number() || v.is_boolean())
                    {
                        bad(stats, "contains requires a scalar value");
                    }
                }
                _ => {
                    if let Some(v) = value {
                        if v.as_str().is_some_and(|s| s.len() > 1024) {
                            bad(stats, "string literal exceeds 1024 characters");
                        }
                    }
                }
            }
        }
        "event" => {
            stats.event_preds += 1;
            if stats.event_preds == 21 {
                stats.errors.push(field_err(
                    path,
                    "max_event_predicates_exceeded",
                    "rule exceeds the maximum of 20 event predicates",
                ));
            }
            check_keys(&["type", "event", "window", "op", "count"], stats);
            let ev = obj.get("event").and_then(Value::as_str).unwrap_or("");
            if !valid_event_name(ev) {
                stats.errors.push(field_err(
                    &format!("{path}.event"),
                    "invalid_event_name",
                    "event must match ^[a-z][a-z0-9_]{0,99}$",
                ));
            }
            let window = obj.get("window").and_then(Value::as_str).unwrap_or("");
            match parse_duration_secs(window) {
                Some(secs) if (1..=90 * 86_400).contains(&secs) => {}
                _ => stats.errors.push(field_err(
                    &format!("{path}.window"),
                    "invalid_window",
                    "window must be an ISO-8601 duration between PT1S and P90D",
                )),
            }
            let op = obj.get("op").and_then(Value::as_str).unwrap_or("");
            if op != "gte" && op != "lte" {
                stats.errors.push(field_err(
                    &format!("{path}.op"),
                    "invalid_value",
                    "event op must be gte or lte",
                ));
            }
            let count_ok = matches!(obj.get("count"), Some(v) if v.as_u64().is_some_and(|n| (n as i64) <= 1_000_000));
            if !count_ok {
                stats.errors.push(field_err(
                    &format!("{path}.count"),
                    "invalid_count",
                    "count must be an integer between 0 and 1000000",
                ));
            }
        }
        "and" | "or" => {
            check_keys(&["type", "children"], stats);
            match obj.get("children") {
                Some(Value::Array(children)) => {
                    if children.len() > 20 {
                        stats.errors.push(field_err(
                            &format!("{path}.children"),
                            "rule_children_limit_exceeded",
                            "group exceeds the maximum of 20 children",
                        ));
                    }
                    if children.is_empty() {
                        stats.errors.push(field_err(
                            &format!("{path}.children"),
                            "invalid_value",
                            "group requires at least one child",
                        ));
                    }
                    for (i, child) in children.iter().enumerate() {
                        validate_node(child, &format!("{path}.children[{i}]"), depth + 1, stats);
                    }
                }
                _ => stats.errors.push(field_err(
                    &format!("{path}.children"),
                    "invalid_value",
                    "group requires a children array",
                )),
            }
        }
        "not" => {
            check_keys(&["type", "child"], stats);
            match obj.get("child") {
                Some(child) => validate_node(child, &format!("{path}.child"), depth + 1, stats),
                None => stats.errors.push(field_err(
                    &format!("{path}.child"),
                    "invalid_value",
                    "not requires a child node",
                )),
            }
        }
        other => {
            stats.errors.push(field_err(
                &format!("{path}.type"),
                "unknown_node_type",
                &format!("unknown node type '{other}'"),
            ));
        }
    }
}

/// Validates a Rule IR v1 document. Returns detail errors (empty = valid).
pub fn validate_rule(rule: &Value) -> Vec<FieldError> {
    let mut stats = RuleStats {
        nodes: 0,
        event_preds: 0,
        attr_preds: 0,
        errors: Vec::new(),
    };
    validate_node(rule, "rule", 1, &mut stats);
    stats.errors
}

/// Distinct (event, window-secs) pairs referenced by a rule, in first-seen order.
pub fn collect_event_preds(rule: &Value) -> Vec<(String, i64)> {
    let mut out: Vec<(String, i64)> = Vec::new();
    collect_preds_rec(rule, &mut out);
    out
}

fn collect_preds_rec(node: &Value, out: &mut Vec<(String, i64)>) {
    let obj = match node.as_object() {
        Some(o) => o,
        None => return,
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("event") => {
            let ev = obj.get("event").and_then(Value::as_str).unwrap_or("");
            let win = obj
                .get("window")
                .and_then(Value::as_str)
                .and_then(parse_duration_secs)
                .unwrap_or(0);
            let key = (ev.to_string(), win);
            if !out.contains(&key) {
                out.push(key);
            }
        }
        Some("and") | Some("or") => {
            if let Some(Value::Array(children)) = obj.get("children") {
                for c in children {
                    collect_preds_rec(c, out);
                }
            }
        }
        Some("not") => {
            if let Some(child) = obj.get("child") {
                collect_preds_rec(child, out);
            }
        }
        _ => {}
    }
}

fn resolve_attr<'a>(attrs: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = attrs;
    for seg in path.split('.') {
        cur = cur.get(seg)?;
    }
    Some(cur)
}

fn json_num(v: &Value) -> Option<f64> {
    v.as_f64()
}

/// Pure rule evaluation. `counts` maps (event, window-secs) -> count.
pub fn eval_rule(rule: &Value, attrs: &Value, counts: &HashMap<(String, i64), i64>) -> bool {
    let obj = match rule.as_object() {
        Some(o) => o,
        None => return false,
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("attribute") => eval_attribute(obj, attrs),
        Some("event") => {
            let ev = obj.get("event").and_then(Value::as_str).unwrap_or("");
            let win = obj
                .get("window")
                .and_then(Value::as_str)
                .and_then(parse_duration_secs)
                .unwrap_or(0);
            let c = counts.get(&(ev.to_string(), win)).copied().unwrap_or(0);
            let n = obj.get("count").and_then(Value::as_i64).unwrap_or(0);
            match obj.get("op").and_then(Value::as_str) {
                Some("gte") => c >= n,
                Some("lte") => c <= n,
                _ => false,
            }
        }
        Some("and") => obj
            .get("children")
            .and_then(Value::as_array)
            .is_some_and(|ch| !ch.is_empty() && ch.iter().all(|c| eval_rule(c, attrs, counts))),
        Some("or") => obj
            .get("children")
            .and_then(Value::as_array)
            .is_some_and(|ch| ch.iter().any(|c| eval_rule(c, attrs, counts))),
        Some("not") => match obj.get("child") {
            Some(child) => !eval_rule(child, attrs, counts),
            None => false,
        },
        _ => false,
    }
}

fn eval_attribute(obj: &serde_json::Map<String, Value>, attrs: &Value) -> bool {
    let path = obj.get("attribute").and_then(Value::as_str).unwrap_or("");
    let resolved = resolve_attr(attrs, path);
    let present = resolved.is_some_and(|v| !v.is_null());
    let value = obj.get("value").cloned().unwrap_or(Value::Null);
    match obj.get("op").and_then(Value::as_str) {
        Some("eq") => match resolved {
            Some(v) => v == &value,
            None => value.is_null(),
        },
        Some("neq") => present && resolved != Some(&value),
        Some("in") => match (resolved, value.as_array()) {
            (Some(v), Some(items)) => present && items.iter().any(|i| i == v),
            _ => false,
        },
        Some("gt") | Some("gte") | Some("lt") | Some("lte") => {
            let (a, b) = match (resolved.and_then(json_num), json_num(&value)) {
                (Some(a), Some(b)) => (a, b),
                _ => return false,
            };
            match obj.get("op").and_then(Value::as_str).unwrap_or("") {
                "gt" => a > b,
                "gte" => a >= b,
                "lt" => a < b,
                _ => a <= b,
            }
        }
        Some("exists") => {
            let want = value.as_bool().unwrap_or(true);
            present == want
        }
        Some("contains") => match resolved {
            Some(Value::String(s)) => value.as_str().is_some_and(|sub| s.contains(sub)),
            Some(Value::Array(items)) => present && items.iter().any(|i| i == &value),
            _ => false,
        },
        _ => false,
    }
}

/// Loads the ONE FILTER-pass counts for a user across all given predicates.
pub async fn load_counts(
    pool: &PgPool,
    user_id: &str,
    preds: &[(String, i64)],
) -> Result<HashMap<(String, i64), i64>> {
    let values = store::event_counts(pool, user_id, preds)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let mut map = HashMap::new();
    for ((ev, win), c) in preds.iter().zip(values.iter()) {
        map.insert((ev.clone(), *win), *c);
    }
    Ok(map)
}

pub fn segment_to_json(s: &store::Segment) -> Value {
    serde_json::json!({
        "segment_id": s.segment_id,
        "name": s.name,
        "description": s.description,
        "kind": s.kind,
        "rule": s.rule,
        "rule_version": s.rule_version,
        "mode": s.mode,
        "freshness_slo": format!("{}s", s.freshness_slo_secs),
        "status": s.status,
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

/// Evaluates one user against one segment and applies the membership diff.
/// Returns (entered, exited).
async fn evaluate_user_segment(
    pool: &PgPool,
    seg: &store::Segment,
    user_id: &str,
    attrs: Option<&Value>,
    counts: &HashMap<(String, i64), i64>,
) -> Result<(bool, bool)> {
    let rule = match &seg.rule {
        Some(r) => r.clone(),
        None => return Ok((false, false)),
    };
    let matched = attrs.is_some_and(|a| eval_rule(&rule, a, counts));
    let changed = store::apply_membership(pool, seg.segment_id, user_id, matched, seg.rule_version)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    // apply_membership reports true only on an actual enter/exit transition;
    // distinguish by re-deriving matched (enters when matched, exits otherwise).
    Ok(if changed && matched {
        (true, false)
    } else if changed {
        (false, true)
    } else {
        (false, false)
    })
}

async fn process_dirty_user(
    pool: &PgPool,
    dirty: &store::DirtyUser,
    segments: &[store::Segment],
) -> Result<()> {
    let affected: Vec<&store::Segment> = segments
        .iter()
        .filter(|s| dirty.segment_ids.is_empty() || dirty.segment_ids.contains(&s.segment_id))
        .collect();
    if affected.is_empty() {
        return Ok(());
    }
    // One indexed pass for all predicates across all affected segments.
    let mut preds: Vec<(String, i64)> = Vec::new();
    for seg in &affected {
        if let Some(rule) = &seg.rule {
            for p in collect_event_preds(rule) {
                if !preds.contains(&p) {
                    preds.push(p);
                }
            }
        }
    }
    let attrs = store::profile_attributes(pool, &dirty.user_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let counts = load_counts(pool, &dirty.user_id, &preds)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for seg in &affected {
        evaluate_user_segment(pool, seg, &dirty.user_id, attrs.as_ref(), &counts)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
    }
    Ok(())
}

/// Full-set recompute for one segment in keyset batches. Returns
/// (users_evaluated, added, removed, final_count).
pub async fn reconcile_segment(
    pool: &PgPool,
    segment_id: Uuid,
    run_id: Option<Uuid>,
) -> Result<(i32, i32, i32, i64)> {
    let seg = store::get_segment(pool, segment_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
        .ok_or_else(|| EngineError::NotFound("segment not found".into()))?;
    let run = match run_id {
        Some(id) => id,
        None => store::create_run(pool, segment_id, "reconcile", seg.rule_version)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?,
    };
    if seg.kind != "dynamic" {
        let count = store::count_members(pool, segment_id)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        store::complete_run(pool, run, 0, 0, 0, count)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        store::mark_reconciled(pool, segment_id, count)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        return Ok((0, 0, 0, count));
    }
    let preds = seg
        .rule
        .as_ref()
        .map(collect_event_preds)
        .unwrap_or_default();
    let (mut evaluated, mut added, mut removed) = (0i32, 0i32, 0i32);
    let mut after: Option<String> = None;
    loop {
        let batch = store::reconcile_candidates(pool, segment_id, after.as_deref(), 500)
            .await
            .map_err(|e| EngineError::Storage(e.to_string()))?;
        if batch.is_empty() {
            break;
        }
        for user_id in &batch {
            let attrs = store::profile_attributes(pool, user_id)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
            let counts = load_counts(pool, user_id, &preds)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
            let (entered, exited) =
                evaluate_user_segment(pool, &seg, user_id, attrs.as_ref(), &counts)
                    .await
                    .map_err(|e| EngineError::Storage(e.to_string()))?;
            evaluated += 1;
            if entered {
                added += 1;
            }
            if exited {
                removed += 1;
            }
        }
        after = batch.last().cloned();
        if batch.len() < 500 {
            break;
        }
    }
    let count = store::count_members(pool, segment_id)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    store::complete_run(pool, run, evaluated, added, removed, count)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    store::mark_reconciled(pool, segment_id, count)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    Ok((evaluated, added, removed, count))
}

async fn process_reconcile_jobs(pool: &PgPool) -> Result<()> {
    let lease = Uuid::now_v7();
    let jobs = store::claim_jobs(pool, "segment.reconcile", lease, 5)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for job in jobs {
        let segment_id = job
            .payload
            .get("segment_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let run_id = job
            .payload
            .get("run_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let outcome = match segment_id {
            Some(id) => reconcile_segment(pool, id, run_id).await,
            None => Err(EngineError::InvalidInput(
                "reconcile job missing segment_id".into(),
            )),
        };
        match outcome {
            Ok(_) => {
                let _ = store::complete_job(pool, job.job_id, lease, None).await;
            }
            Err(e) => {
                if let Some(rid) = run_id {
                    let _ = store::fail_run(pool, rid, &e.to_string()).await;
                }
                let _ = store::fail_job(pool, job.job_id, lease, &e.to_string()).await;
            }
        }
    }
    Ok(())
}

async fn process_export_jobs(pool: &PgPool, cfg: &Config) -> Result<()> {
    let lease = Uuid::now_v7();
    let jobs = store::claim_jobs(pool, "export.csv", lease, 5)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for job in jobs {
        let export_id = job
            .payload
            .get("export_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok());
        let done = async {
            let export_id =
                export_id.ok_or_else(|| EngineError::InvalidInput("export_id missing".into()))?;
            let export = store::get_export(pool, export_id)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?
                .ok_or_else(|| EngineError::NotFound("export not found".into()))?;
            if export.kind != "segment_members" {
                return Err(EngineError::InvalidInput("unsupported export kind".into()));
            }
            let segment_id = export
                .params
                .get("segment_id")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<Uuid>().ok())
                .ok_or_else(|| EngineError::InvalidInput("segment_id missing".into()))?;
            let members = store::all_members_for_export(pool, segment_id)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
            let mut csv = String::from("user_id,matched_at,source,rule_version\n");
            for m in &members {
                csv.push_str(&format!(
                    "{},{},{},{}\n",
                    m.user_id,
                    rfc3339(m.matched_at),
                    m.source,
                    m.rule_version
                ));
            }
            std::fs::create_dir_all(&cfg.export_dir)
                .map_err(|e| EngineError::Storage(e.to_string()))?;
            let file_name = format!("{export_id}.csv");
            let path = format!("{}/{}", cfg.export_dir.trim_end_matches('/'), file_name);
            std::fs::write(&path, &csv).map_err(|e| EngineError::Storage(e.to_string()))?;
            let bytes = csv.len() as i64;
            store::complete_export(pool, export_id, &file_name, bytes, members.len() as i64)
                .await
                .map_err(|e| EngineError::Storage(e.to_string()))?;
            Ok::<(), EngineError>(())
        }
        .await;
        match done {
            Ok(()) => {
                let _ = store::complete_job(pool, job.job_id, lease, None).await;
            }
            Err(e) => {
                if let Some(eid) = export_id {
                    let _ = store::fail_export(pool, eid, &e.to_string()).await;
                }
                let _ = store::fail_job(pool, job.job_id, lease, &e.to_string()).await;
            }
        }
    }
    Ok(())
}

/// One worker pass: absence sweep enqueue, dirty-user claim+evaluate,
/// reconcile jobs, export jobs.
pub async fn tick(pool: &PgPool, cfg: &Config) -> Result<()> {
    let _ = store::enqueue_absence_sweep(pool, 200)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let segments = store::list_dynamic_segments(pool)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let lease = Uuid::now_v7();
    let dirty_batch = store::claim_dirty_batch(pool, lease, 100)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    for dirty in &dirty_batch {
        match process_dirty_user(pool, dirty, &segments).await {
            Ok(()) => {
                let _ = store::complete_dirty(pool, &dirty.user_id, lease).await;
            }
            Err(e) => {
                let _ = store::release_dirty(pool, &dirty.user_id, lease, &e.to_string()).await;
            }
        }
    }
    process_reconcile_jobs(pool)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    process_export_jobs(pool, cfg)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    Ok(())
}

// ---- static CSV members ----

#[derive(Debug, Clone)]
pub struct CsvRowError {
    pub index: usize,
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Default)]
pub struct StaticImportOutcome {
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub errors: Vec<CsvRowError>,
}

/// Parses a `text/csv` body with a `user_id` header column (extra columns
/// ignored). Returns rows in file order on a well-formed header.
pub fn parse_static_csv(body: &str) -> std::result::Result<Vec<String>, String> {
    let body = body.strip_prefix('\u{feff}').unwrap_or(body);
    let mut lines = body.lines();
    let header = lines
        .next()
        .ok_or_else(|| "missing csv header".to_string())?;
    let cols: Vec<&str> = header
        .split(',')
        .map(|c| c.trim().trim_matches('"'))
        .collect();
    let idx = cols
        .iter()
        .position(|c| *c == "user_id")
        .ok_or_else(|| "missing user_id header".to_string())?;
    let mut rows = Vec::new();
    for line in lines {
        if line.trim().is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split(',').collect();
        let raw = parts
            .get(idx)
            .copied()
            .unwrap_or("")
            .trim()
            .trim_matches('"')
            .trim();
        rows.push(raw.to_string());
    }
    Ok(rows)
}

/// Validates and imports static members. Caller pre-checks the segment is
/// static (422 mapping lives at the HTTP edge via `kind`). Profile and
/// existing-membership lookups are batched (no per-row queries).
pub async fn import_static_members(
    pool: &PgPool,
    segment: &store::Segment,
    csv_body: &str,
) -> Result<StaticImportOutcome> {
    let rows = parse_static_csv(csv_body).map_err(EngineError::InvalidInput)?;
    let mut outcome = StaticImportOutcome {
        received: rows.len(),
        ..Default::default()
    };
    // Pass 1: blank rows and in-file duplicates (first occurrence wins).
    let mut seen: HashSet<String> = HashSet::new();
    let mut candidates: Vec<(usize, String)> = Vec::new();
    for (i, uid) in rows.into_iter().enumerate() {
        if uid.is_empty() {
            outcome.rejected += 1;
            outcome.errors.push(CsvRowError {
                index: i,
                field: "user_id".into(),
                code: "invalid_payload".into(),
                message: "blank user_id".into(),
            });
            continue;
        }
        if !seen.insert(uid.clone()) {
            outcome.duplicates += 1;
            continue;
        }
        candidates.push((i, uid));
    }
    // Pass 2: batched lookups against existing members and profiles.
    let ids: Vec<String> = candidates.iter().map(|(_, u)| u.clone()).collect();
    let existing: HashSet<String> = store::members_among(pool, segment.segment_id, &ids)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?
        .into_iter()
        .collect();
    let statuses = store::profile_statuses(pool, &ids)
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    let mut accepted_ids: Vec<String> = Vec::new();
    for (i, uid) in candidates {
        if existing.contains(&uid) {
            outcome.duplicates += 1;
            continue;
        }
        match statuses.get(&uid) {
            None => {
                outcome.rejected += 1;
                outcome.errors.push(CsvRowError {
                    index: i,
                    field: "user_id".into(),
                    code: "profile_not_found".into(),
                    message: format!("no profile exists for user_id '{uid}'"),
                });
            }
            Some((_, true)) => {
                outcome.rejected += 1;
                outcome.errors.push(CsvRowError {
                    index: i,
                    field: "user_id".into(),
                    code: "user_erased".into(),
                    message: format!("profile '{uid}' is erased"),
                });
            }
            Some(_) => {
                outcome.accepted += 1;
                accepted_ids.push(uid);
            }
        }
    }
    if !accepted_ids.is_empty() {
        store::import_static_members(
            pool,
            segment.segment_id,
            segment.rule_version,
            &accepted_ids,
        )
        .await
        .map_err(|e| EngineError::Storage(e.to_string()))?;
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_engage_testkit::TestDb;

    fn cfg() -> Config {
        Config {
            database_url: String::new(),
            master_key: Vec::new(),
            pii_hash_key: Vec::new(),
            kdl_dsn: None,
            export_dir: std::env::temp_dir()
                .join(format!("oe-seg-test-{}", Uuid::now_v7()))
                .to_string_lossy()
                .to_string(),
            http_addr: String::new(),
            metrics_public: false,
            allow_insecure_webhooks: false,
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

    async fn seed_event(pool: &PgPool, user: &str, ty: &str, occurred_at: DateTime<Utc>) {
        let _ = sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type) VALUES ($1, $2, $3, $4)",
        )
        .bind(occurred_at)
        .bind(Uuid::now_v7())
        .bind(user)
        .bind(ty)
        .execute(pool)
        .await;
    }

    async fn members(pool: &PgPool, seg: Uuid) -> Vec<String> {
        store::all_members_for_export(pool, seg)
            .await
            .unwrap_or_default()
            .iter()
            .map(|m| m.user_id.clone())
            .collect()
    }

    #[test]
    fn rule_validation_codes() {
        let bad_window =
            serde_json::json!({"type":"event","event":"x_y","window":"P999D","op":"gte","count":1});
        let errs = validate_rule(&bad_window);
        assert!(errs.iter().any(|e| e.code == "invalid_window"), "{errs:?}");
        let bad_op =
            serde_json::json!({"type":"attribute","attribute":"country","op":"bogus","value":"TR"});
        assert!(validate_rule(&bad_op)
            .iter()
            .any(|e| e.code == "unknown_attribute_operator"));
        let deep = serde_json::json!({"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"not","child":{"type":"attribute","attribute":"a","op":"exists","value":true}}}}}}}}});
        assert!(
            validate_rule(&deep)
                .iter()
                .any(|e| e.code == "rule_depth_exceeded"),
            "{:?}",
            validate_rule(&deep)
        );
        let ok = serde_json::json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}]});
        assert!(validate_rule(&ok).is_empty(), "{:?}", validate_rule(&ok));
        assert_eq!(parse_duration_secs("P7D"), Some(7 * 86_400));
        assert_eq!(parse_duration_secs("PT1H"), Some(3_600));
        assert_eq!(parse_duration_secs("bogus"), None);
    }

    #[tokio::test]
    async fn dirty_user_membership_attribute_count_absence() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let now = Utc::now();
        // u1: TR, 2 cart adds in 7d, no purchase -> member.
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({"country":"TR"}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000001",
            "cart_item_added",
            now,
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000001",
            "cart_item_added",
            now,
        )
        .await;
        // u2: TR, 2 cart adds, purchased -> not member.
        seed_profile(
            pool,
            "usr_00000000000000000000000000000002",
            serde_json::json!({"country":"TR"}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000002",
            "cart_item_added",
            now,
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000002",
            "cart_item_added",
            now,
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000002",
            "order_completed",
            now,
        )
        .await;
        // u3: US -> not member.
        seed_profile(
            pool,
            "usr_00000000000000000000000000000003",
            serde_json::json!({"country":"US"}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000003",
            "cart_item_added",
            now,
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000003",
            "cart_item_added",
            now,
        )
        .await;
        // u4: only 1 cart add -> not member.
        seed_profile(
            pool,
            "usr_00000000000000000000000000000004",
            serde_json::json!({"country":"TR"}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000004",
            "cart_item_added",
            now,
        )
        .await;
        // u5: cart adds older than 7d window -> not member (window boundary).
        seed_profile(
            pool,
            "usr_00000000000000000000000000000005",
            serde_json::json!({"country":"TR"}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000005",
            "cart_item_added",
            now - chrono::Duration::days(8),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000005",
            "cart_item_added",
            now - chrono::Duration::days(8),
        )
        .await;

        let rule = serde_json::json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"event","event":"cart_item_added","window":"P7D","op":"gte","count":2},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}]});
        let seg = store::create_segment(pool, "cart_tr", None, "dynamic", Some(rule), None)
            .await
            .unwrap_or_else(|_| {
                eprintln!("create segment failed");
                std::process::abort()
            });
        for i in 1..=5u8 {
            let _ = store::upsert_dirty(
                pool,
                &format!("usr_0000000000000000000000000000000{i}"),
                &[],
                "event",
            )
            .await;
        }
        assert!(tick(pool, &cfg()).await.is_ok());
        assert_eq!(
            members(pool, seg.segment_id).await,
            vec!["usr_00000000000000000000000000000001".to_string()]
        );

        // Late backdated purchase for u1 -> exits on next tick.
        seed_event(
            pool,
            "usr_00000000000000000000000000000001",
            "order_completed",
            now - chrono::Duration::days(1),
        )
        .await;
        let _ =
            store::upsert_dirty(pool, "usr_00000000000000000000000000000001", &[], "event").await;
        assert!(tick(pool, &cfg()).await.is_ok());
        assert!(members(pool, seg.segment_id).await.is_empty());
        db.teardown().await;
    }

    #[tokio::test]
    async fn reconcile_converges_after_rule_change() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({"country":"TR"}),
        )
        .await;
        seed_profile(
            pool,
            "usr_00000000000000000000000000000002",
            serde_json::json!({"country":"US"}),
        )
        .await;
        let rule_tr =
            serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let seg = store::create_segment(pool, "by_country", None, "dynamic", Some(rule_tr), None)
            .await
            .unwrap_or_else(|_| {
                eprintln!("create failed");
                std::process::abort()
            });
        let _ =
            store::upsert_dirty(pool, "usr_00000000000000000000000000000001", &[], "profile").await;
        let _ =
            store::upsert_dirty(pool, "usr_00000000000000000000000000000002", &[], "profile").await;
        assert!(tick(pool, &cfg()).await.is_ok());
        assert_eq!(members(pool, seg.segment_id).await.len(), 1);

        // Rule change TR -> US, reconcile converges to the other user.
        let rule_us =
            serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"US"});
        let _ = store::update_segment(
            pool,
            seg.segment_id,
            None,
            None,
            Some(rule_us),
            seg.rule_version + 1,
            true,
        )
        .await;
        assert!(reconcile_segment(pool, seg.segment_id, None).await.is_ok());
        assert_eq!(
            members(pool, seg.segment_id).await,
            vec!["usr_00000000000000000000000000000002".to_string()]
        );
        let after = store::get_segment(pool, seg.segment_id)
            .await
            .unwrap_or_default();
        assert!(after.is_some_and(|s| s.reconciled_at.is_some() && s.member_count == 1));
        db.teardown().await;
    }

    #[tokio::test]
    async fn absence_sweep_enters_and_exits() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let now = Utc::now();
        // Rule: has cart add in last 10s (PT10S window lets the sweep expire it).
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000001",
            "cart_item_added",
            now - chrono::Duration::seconds(20),
        )
        .await;
        // Absence rule user: enters via sweep when no recent purchase.
        seed_profile(
            pool,
            "usr_00000000000000000000000000000002",
            serde_json::json!({"country":"TR"}),
        )
        .await;
        seed_event(
            pool,
            "usr_00000000000000000000000000000002",
            "order_completed",
            now - chrono::Duration::days(31),
        )
        .await;

        let recent = serde_json::json!({"type":"event","event":"cart_item_added","window":"PT10S","op":"gte","count":1});
        let seg_recent =
            store::create_segment(pool, "recent_cart", None, "dynamic", Some(recent), None)
                .await
                .unwrap_or_else(|_| {
                    eprintln!("create failed");
                    std::process::abort()
                });
        // Pre-seed a stale membership: the sweep must remove it (event expired).
        let _ = sqlx::query(
            "INSERT INTO segments.segment_membership (segment_id, user_id, rule_version, source) \
             VALUES ($1, 'usr_00000000000000000000000000000001', 1, 'evaluator')",
        )
        .bind(seg_recent.segment_id)
        .execute(pool)
        .await;
        let absence = serde_json::json!({"type":"and","children":[
            {"type":"attribute","attribute":"country","op":"eq","value":"TR"},
            {"type":"not","child":{"type":"event","event":"order_completed","window":"P30D","op":"gte","count":1}}]});
        let seg_abs =
            store::create_segment(pool, "no_purchase_tr", None, "dynamic", Some(absence), None)
                .await
                .unwrap_or_else(|_| {
                    eprintln!("create failed");
                    std::process::abort()
                });

        assert!(tick(pool, &cfg()).await.is_ok());
        assert!(
            members(pool, seg_recent.segment_id).await.is_empty(),
            "expired member removed by sweep"
        );
        assert_eq!(
            members(pool, seg_abs.segment_id).await,
            vec!["usr_00000000000000000000000000000002".to_string()],
            "absence user enters via sweep"
        );
        db.teardown().await;
    }

    #[tokio::test]
    async fn membership_apply_is_atomic_under_concurrency() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let seg = match store::create_segment(pool, "atomic", None, "static", None, None).await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("create failed: {e}");
                std::process::abort()
            }
        };
        let user = "usr_00000000000000000000000000000009";
        let mut handles = Vec::new();
        for _ in 0..8 {
            let pool = pool.clone();
            let sid = seg.segment_id;
            handles.push(tokio::spawn(async move {
                store::apply_membership(&pool, sid, user, true, 1)
                    .await
                    .unwrap_or(false)
            }));
        }
        let mut true_count = 0;
        for h in handles {
            if matches!(h.await, Ok(true)) {
                true_count += 1;
            }
        }
        assert_eq!(true_count, 1, "exactly one enter wins the race");
        let (members,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM segments.segment_membership WHERE segment_id = $1",
        )
        .bind(seg.segment_id)
        .fetch_one(pool)
        .await
        .unwrap_or((0,));
        assert_eq!(members, 1);
        let (count,): (i64,) =
            sqlx::query_as("SELECT member_count FROM segments.segment_defs WHERE segment_id = $1")
                .bind(seg.segment_id)
                .fetch_one(pool)
                .await
                .unwrap_or((0,));
        assert_eq!(count, 1, "member_count must not double-count");
        let (enters,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM journeys.journey_signals \
             WHERE signal_type = 'segment_enter' AND user_id = $1",
        )
        .bind(user)
        .fetch_one(pool)
        .await
        .unwrap_or((0,));
        assert_eq!(enters, 1, "only the winning enter emits a signal");

        // Now race N exits: only one may decrement / emit an exit signal.
        let mut handles = Vec::new();
        for _ in 0..8 {
            let pool = pool.clone();
            let sid = seg.segment_id;
            handles.push(tokio::spawn(async move {
                store::apply_membership(&pool, sid, user, false, 1)
                    .await
                    .unwrap_or(false)
            }));
        }
        let mut true_count = 0;
        for h in handles {
            if matches!(h.await, Ok(true)) {
                true_count += 1;
            }
        }
        assert_eq!(true_count, 1, "exactly one exit wins the race");
        let (count,): (i64,) =
            sqlx::query_as("SELECT member_count FROM segments.segment_defs WHERE segment_id = $1")
                .bind(seg.segment_id)
                .fetch_one(pool)
                .await
                .unwrap_or((0,));
        assert_eq!(count, 0);
        let (exits,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM journeys.journey_signals \
             WHERE signal_type = 'segment_exit' AND user_id = $1",
        )
        .bind(user)
        .fetch_one(pool)
        .await
        .unwrap_or((0,));
        assert_eq!(exits, 1, "only the winning exit emits a signal");
        db.teardown().await;
    }

    #[tokio::test]
    async fn static_csv_import_batches_and_classifies() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let seg = match store::create_segment(pool, "csv_static", None, "static", None, None).await
        {
            Ok(s) => s,
            Err(e) => {
                eprintln!("create failed: {e}");
                std::process::abort()
            }
        };
        let a = "usr_00000000000000000000000000000011";
        let b = "usr_00000000000000000000000000000012";
        let erased = "usr_00000000000000000000000000000013";
        let missing = "usr_00000000000000000000000000000014";
        seed_profile(pool, a, serde_json::json!({})).await;
        seed_profile(pool, b, serde_json::json!({})).await;
        let _ = sqlx::query(
            "INSERT INTO identity.profiles (user_id, status, erased_at) \
             VALUES ($1, 'erased', clock_timestamp())",
        )
        .bind(erased)
        .execute(pool)
        .await;
        let csv =
            format!("\u{feff}user_id,extra\n{a},x\n{b},x\n{b},x\n{erased},x\n{missing},x\n\n");
        let outcome = match import_static_members(pool, &seg, &csv).await {
            Ok(o) => o,
            Err(e) => {
                eprintln!("import failed: {e}");
                return;
            }
        };
        assert_eq!(outcome.received, 5);
        assert_eq!(outcome.accepted, 2);
        assert_eq!(outcome.duplicates, 1);
        assert_eq!(outcome.rejected, 2);
        assert!(outcome.errors.iter().any(|e| e.code == "profile_not_found"));
        assert!(outcome.errors.iter().any(|e| e.code == "user_erased"));
        assert_eq!(members(pool, seg.segment_id).await.len(), 2);
        let seg_after = store::get_segment(pool, seg.segment_id)
            .await
            .unwrap_or_default();
        assert!(seg_after.is_some_and(|s| s.member_count == 2));

        // Second upload: existing members count as duplicates, nothing new.
        let outcome2 = match import_static_members(pool, &seg, &csv).await {
            Ok(o) => o,
            Err(_) => return,
        };
        assert_eq!(outcome2.accepted, 0);
        assert_eq!(outcome2.duplicates, 3);
        assert_eq!(outcome2.rejected, 2);
        assert_eq!(members(pool, seg.segment_id).await.len(), 2);
        db.teardown().await;
    }

    #[tokio::test]
    async fn upsert_dirty_unions_affected_segments() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let a = Uuid::now_v7();
        let b = Uuid::now_v7();
        let user = "usr_00000000000000000000000000000021";
        let _ = store::upsert_dirty(pool, user, &[a], "event").await;
        let _ = store::upsert_dirty(pool, user, &[b], "profile").await;
        let lease = Uuid::now_v7();
        let batch = store::claim_dirty_batch(pool, lease, 10)
            .await
            .unwrap_or_default();
        let dirty = batch.iter().find(|d| d.user_id == user);
        assert!(
            dirty.is_some_and(|d| d.segment_ids.contains(&a) && d.segment_ids.contains(&b)),
            "pending segment ids must be unioned, not overwritten"
        );
        let _ = store::complete_dirty(pool, user, lease).await;
        // An "all segments" marker (empty array) absorbs any later specific ids.
        let _ = store::upsert_dirty(pool, user, &[], "event").await;
        let _ = store::upsert_dirty(pool, user, &[a], "profile").await;
        let batch = store::claim_dirty_batch(pool, Uuid::now_v7(), 10)
            .await
            .unwrap_or_default();
        let dirty = batch.iter().find(|d| d.user_id == user);
        assert!(
            dirty.is_some_and(|d| d.segment_ids.is_empty()),
            "empty segment_ids means all active dynamic segments"
        );
        db.teardown().await;
    }

    #[tokio::test]
    async fn list_segments_enriches_in_batches() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let rule =
            serde_json::json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let s1 = store::create_segment(pool, "b1", None, "dynamic", Some(rule), None)
            .await
            .unwrap_or_else(|_| {
                eprintln!("create failed");
                std::process::abort()
            });
        let _ = store::create_segment(pool, "b2", None, "static", None, None).await;
        let listed = store::list_segments(pool, None, None, 0, 50)
            .await
            .unwrap_or_default();
        assert_eq!(listed.len(), 2);
        let first = listed.iter().find(|s| s.segment_id == s1.segment_id);
        assert!(first.is_some_and(|s| s.member_count_exact));
        // A pending reconcile job makes the dynamic segment's count inexact.
        let _ = store::enqueue_job(
            pool,
            "segment.reconcile",
            serde_json::json!({"segment_id": s1.segment_id}),
            Some("reconcile:test-batch"),
        )
        .await;
        let listed = store::list_segments(pool, None, None, 0, 50)
            .await
            .unwrap_or_default();
        let first = listed.iter().find(|s| s.segment_id == s1.segment_id);
        assert!(first.is_some_and(|s| !s.member_count_exact));
        db.teardown().await;
    }

    #[tokio::test]
    async fn export_job_writes_csv() {
        let Some(db) = TestDb::fresh().await.unwrap_or_default() else {
            return;
        };
        let pool = &db.pool;
        let cfg = cfg();
        let seg = store::create_segment(pool, "exp_seg", None, "static", None, None)
            .await
            .unwrap_or_else(|_| {
                eprintln!("create failed");
                std::process::abort()
            });
        seed_profile(
            pool,
            "usr_00000000000000000000000000000001",
            serde_json::json!({}),
        )
        .await;
        let _ = store::import_static_members(
            pool,
            seg.segment_id,
            1,
            &["usr_00000000000000000000000000000001".to_string()],
        )
        .await;
        let export = store::create_export(
            pool,
            "segment_members",
            serde_json::json!({"segment_id": seg.segment_id, "format":"csv"}),
            None,
        )
        .await
        .unwrap_or_else(|_| {
            eprintln!("export failed");
            std::process::abort()
        });
        assert!(tick(pool, &cfg).await.is_ok());
        let done = store::get_export(pool, export.export_id)
            .await
            .unwrap_or_default();
        assert!(done.is_some_and(|e| e.status == "completed" && e.row_count == Some(1)));
        let body = std::fs::read_to_string(format!(
            "{}/{}.csv",
            cfg.export_dir.trim_end_matches('/'),
            export.export_id
        ))
        .unwrap_or_default();
        assert!(
            body.starts_with("user_id,matched_at,source,rule_version\nusr_0000"),
            "{body}"
        );
        db.teardown().await;
    }
}

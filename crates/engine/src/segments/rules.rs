use chrono::{DateTime, Utc};
use open_engage_contracts::FieldError;
use serde_json::Value;

pub fn rfc3339(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Parses the ISO-8601 duration subset used by rules/waits:
/// `P<n>D`, `PT<n>H|M|S`, and combinations such as `P1DT2H`.
/// Returns total seconds, or None when malformed / zero-components.
pub fn parse_duration_secs(s: &str) -> Option<i64> {
    fn seconds(digits: &str, unit: i64) -> Option<i64> {
        if !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        digits.parse::<i64>().ok()?.checked_mul(unit)
    }
    let rest = s.strip_prefix('P')?;
    let (days, time) = rest
        .split_once('T')
        .map_or((rest, None), |(d, t)| (d, Some(t)));
    let mut total = if days.is_empty() {
        0
    } else {
        seconds(days.strip_suffix('D')?, 86400)?
    };
    if let Some(mut remaining) = time {
        if remaining.is_empty() {
            return None;
        }
        for (unit, scale) in [('H', 3600), ('M', 60), ('S', 1)] {
            if let Some((digits, tail)) = remaining.split_once(unit) {
                total = total.checked_add(seconds(digits, scale)?)?;
                remaining = tail;
            }
        }
        if !remaining.is_empty() {
            return None;
        }
    }
    (total > 0).then_some(total)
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
        "consent" => {
            check_keys(&["type", "channel", "purpose", "status"], stats);
            let channel = obj.get("channel").and_then(Value::as_str).unwrap_or("");
            if !matches!(channel, "email" | "sms" | "webhook" | "push" | "in_app") {
                stats.errors.push(field_err(
                    &format!("{path}.channel"),
                    "invalid_value",
                    "consent channel must be email, sms, webhook, push or in_app",
                ));
            }
            let purpose = obj.get("purpose").and_then(Value::as_str).unwrap_or("");
            let purpose_ok = !purpose.is_empty()
                && purpose.len() <= 100
                && purpose.chars().enumerate().all(|(i, c)| {
                    c == '_' || c.is_ascii_lowercase() || (i > 0 && c.is_ascii_digit())
                });
            if !purpose_ok {
                stats.errors.push(field_err(
                    &format!("{path}.purpose"),
                    "invalid_value",
                    "consent purpose must match ^[a-z][a-z0-9_]{0,99}$",
                ));
            }
            let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
            if !matches!(status, "granted" | "denied" | "revoked") {
                stats.errors.push(field_err(
                    &format!("{path}.status"),
                    "invalid_value",
                    "consent status must be granted, denied or revoked",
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

/// Distinct typed consent predicates referenced by a rule, in first-seen order.
pub fn collect_consent_preds(rule: &Value) -> Vec<(String, String, String)> {
    let mut out: Vec<(String, String, String)> = Vec::new();
    collect_consent_rec(rule, &mut out);
    out
}

fn collect_consent_rec(node: &Value, out: &mut Vec<(String, String, String)>) {
    let obj = match node.as_object() {
        Some(o) => o,
        None => return,
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("consent") => {
            let channel = obj.get("channel").and_then(Value::as_str).unwrap_or("");
            let purpose = obj.get("purpose").and_then(Value::as_str).unwrap_or("");
            let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
            let key = (channel.to_string(), purpose.to_string(), status.to_string());
            if !out.contains(&key) {
                out.push(key);
            }
        }
        Some("and") | Some("or") => {
            if let Some(Value::Array(children)) = obj.get("children") {
                for c in children {
                    collect_consent_rec(c, out);
                }
            }
        }
        Some("not") => {
            if let Some(child) = obj.get("child") {
                collect_consent_rec(child, out);
            }
        }
        _ => {}
    }
}

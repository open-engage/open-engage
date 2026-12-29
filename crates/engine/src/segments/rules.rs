use chrono::{DateTime, Utc};
use open_engage_contracts::FieldError;
use open_engage_storage::segments::{EventPredicate, PropertyFilter};
use serde_json::{Map, Value};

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
    retention_secs: i64,
    errors: Vec<FieldError>,
}

const ATTR_OPS: [&str; 9] = [
    "eq", "neq", "in", "gt", "gte", "lt", "lte", "exists", "contains",
];

const FILTER_OPS: [&str; 7] = ["eq", "neq", "gt", "gte", "lt", "lte", "exists"];
pub const MAX_EVENT_FILTERS: usize = 5;
const MAX_WINDOW_SECS: i64 = 90 * 86_400;

fn validate_event_filters(filters: &Value, path: &str, stats: &mut RuleStats) {
    let items = match filters.as_array() {
        Some(a) if !a.is_empty() && a.len() <= MAX_EVENT_FILTERS => a,
        _ => {
            stats.errors.push(field_err(
                &format!("{path}.filters"),
                "invalid_value",
                "filters must be an array of 1 to 5 property predicates",
            ));
            return;
        }
    };
    for (i, item) in items.iter().enumerate() {
        let fpath = format!("{path}.filters[{i}]");
        let Some(obj) = item.as_object() else {
            stats.errors.push(field_err(
                &fpath,
                "invalid_value",
                "filter must be an object with property, op and value",
            ));
            continue;
        };
        for k in obj.keys() {
            if !matches!(k.as_str(), "property" | "op" | "value") {
                stats.errors.push(field_err(
                    &format!("{fpath}.{k}"),
                    "unknown_field",
                    &format!("unknown field '{k}'"),
                ));
            }
        }
        let property = obj.get("property").and_then(Value::as_str).unwrap_or("");
        if !valid_attribute_path(property) {
            stats.errors.push(field_err(
                &format!("{fpath}.property"),
                "invalid_value",
                "property must be a dotted path of at most 4 segments",
            ));
        }
        let op = obj.get("op").and_then(Value::as_str).unwrap_or("");
        if !FILTER_OPS.contains(&op) {
            stats.errors.push(field_err(
                &format!("{fpath}.op"),
                "unknown_filter_operator",
                &format!("unknown filter operator '{op}'"),
            ));
            continue;
        }
        let bad = |stats: &mut RuleStats, msg: &str| {
            stats
                .errors
                .push(field_err(&format!("{fpath}.value"), "invalid_value", msg));
        };
        let value = obj.get("value");
        match op {
            "gt" | "gte" | "lt" | "lte" => {
                if !matches!(value, Some(v) if v.is_number()) {
                    bad(stats, "comparison filter requires a numeric value");
                }
            }
            "exists" => {
                if !matches!(value, Some(v) if v.is_boolean()) {
                    bad(stats, "exists filter requires a boolean value");
                }
            }
            _ => match value {
                Some(Value::String(s)) if s.len() <= 1024 => {}
                Some(Value::String(_)) => {
                    bad(stats, "string literal exceeds 1024 bytes");
                }
                Some(Value::Number(_)) | Some(Value::Bool(_)) => {}
                _ => bad(stats, "filter value must be a non-null scalar"),
            },
        }
    }
}

/// Parses the `filters` array of an event leaf into typed predicates.
/// Invalid shapes yield an empty vec; validation reports them separately.
pub fn parse_event_filters(obj: &Map<String, Value>) -> Vec<PropertyFilter> {
    let Some(items) = obj.get("filters").and_then(Value::as_array) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let o = item.as_object()?;
            Some(PropertyFilter {
                property: o.get("property")?.as_str()?.to_string(),
                op: o.get("op")?.as_str()?.to_string(),
                value: o.get("value")?.clone(),
            })
        })
        .collect()
}

pub(super) fn event_predicate(obj: &Map<String, Value>) -> EventPredicate {
    EventPredicate {
        event: obj
            .get("event")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        window_secs: obj
            .get("window")
            .and_then(Value::as_str)
            .and_then(parse_duration_secs)
            .unwrap_or(0),
        filters: parse_event_filters(obj),
    }
}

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
            check_keys(
                &["type", "event", "window", "op", "count", "filters"],
                stats,
            );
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
                Some(secs) if (1..=MAX_WINDOW_SECS).contains(&secs) => {
                    if secs > stats.retention_secs {
                        let allowed = if stats.retention_secs % 86_400 == 0 {
                            format!("P{}D", stats.retention_secs / 86_400)
                        } else {
                            format!("PT{}S", stats.retention_secs)
                        };
                        stats.errors.push(field_err(
                            &format!("{path}.window"),
                            "invalid_window",
                            &format!(
                                "window exceeds configured raw retention; maximum allowed window is {allowed}"
                            ),
                        ));
                    }
                }
                _ => stats.errors.push(field_err(
                    &format!("{path}.window"),
                    "invalid_window",
                    "window must be an ISO-8601 duration between PT1S and P90D",
                )),
            }
            if let Some(filters) = obj.get("filters") {
                validate_event_filters(filters, path, stats);
            }
            let op = obj.get("op").and_then(Value::as_str).unwrap_or("");
            if op != "gte" && op != "lte" && op != "eq" {
                stats.errors.push(field_err(
                    &format!("{path}.op"),
                    "invalid_value",
                    "event op must be gte, lte or eq",
                ));
            }
            // as_u64 rejects negatives, floats and values above u64 before any cast.
            let count_ok =
                matches!(obj.get("count"), Some(v) if v.as_u64().is_some_and(|n| n <= 1_000_000));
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

/// Validates a Rule IR v1 document against an explicit retention budget in
/// days (clamped to 1..=90; <= 0 means the 90-day cap). Windows beyond the
/// retained event history are rejected so counts cannot silently undercount.
pub fn validate_rule_with_retention(rule: &Value, retention_days: i64) -> Vec<FieldError> {
    let retention_secs = if retention_days >= 1 {
        retention_days.min(90) * 86_400
    } else {
        MAX_WINDOW_SECS
    };
    let mut stats = RuleStats {
        nodes: 0,
        event_preds: 0,
        attr_preds: 0,
        retention_secs,
        errors: Vec::new(),
    };
    validate_node(rule, "rule", 1, &mut stats);
    stats.errors
}

/// Validates a Rule IR v1 document against configured raw retention.
/// Returns detail errors (empty = valid).
pub fn validate_rule(rule: &Value) -> Vec<FieldError> {
    validate_rule_with_retention(rule, crate::ingestion::event_retention_days())
}

/// Distinct event aggregates referenced by a rule, in first-seen order.
/// An aggregate is (event, window secs, typed filters); threshold comparators
/// stay on the leaf and are evaluated against the shared count.
pub fn collect_event_preds(rule: &Value) -> Vec<EventPredicate> {
    let mut out: Vec<EventPredicate> = Vec::new();
    collect_preds_rec(rule, &mut out);
    out
}

fn collect_preds_rec(node: &Value, out: &mut Vec<EventPredicate>) {
    let obj = match node.as_object() {
        Some(o) => o,
        None => return,
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("event") => {
            let pred = event_predicate(obj);
            if !out.contains(&pred) {
                out.push(pred);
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

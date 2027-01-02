use std::collections::{HashMap, HashSet};

use open_engage_contracts::FieldError;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::segments::{parse_duration_secs, validate_rule_with_retention};
use open_engage_storage::journeys as store;

fn fe(field: &str, code: &str, message: &str) -> FieldError {
    FieldError {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}

const NODE_TYPES: [&str; 13] = [
    "wait_duration",
    "wait_until_event",
    "condition",
    "ab_split",
    "send_email",
    "send_sms",
    "send_push",
    "send_in_app",
    "webhook",
    "partner_sync",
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
        | Some("send_push")
        | Some("send_in_app")
        | Some("webhook")
        | Some("partner_sync")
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
) -> crate::Result<(Vec<FieldError>, Vec<FieldError>)> {
    let retention_days = open_engage_storage::retention::raw_event_retention_days(pool).await?;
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
                    for e in validate_rule_with_retention(rule, retention_days) {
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
            "send_email" | "send_sms" | "send_push" | "send_in_app" => {
                let provider_key = node
                    .get("provider_key")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty());
                let connection_raw = node
                    .get("connection_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty());
                if provider_key.is_some() && connection_raw.is_some() {
                    errors.push(fe(
                        &base,
                        "journey_invalid_node",
                        "send node cannot set both provider_key and connection_id",
                    ));
                }
                if let Some(key) = provider_key {
                    let valid = (2..=64).contains(&key.len())
                        && key.as_bytes()[0].is_ascii_lowercase()
                        && key
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
                    if !valid {
                        errors.push(fe(
                            &format!("{base}.provider_key"),
                            "journey_invalid_node",
                            "provider_key must match ^[a-z][a-z0-9_]{1,63}$",
                        ));
                    }
                }
                if let Some(raw) = connection_raw {
                    if raw.parse::<Uuid>().is_err() {
                        errors.push(fe(
                            &format!("{base}.connection_id"),
                            "journey_invalid_node",
                            "connection_id must be a valid UUID",
                        ));
                    }
                }
                let want = match ty {
                    "send_email" => "email",
                    "send_sms" => "sms",
                    "send_push" => "push",
                    _ => "in_app",
                };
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
                        "template_id not found or channel mismatch; assign an existing matching template or create one before publishing",
                    ));
                } else if let Some(id) = tid {
                    match store::template_locales(pool, id).await {
                        Ok(Some((default_locale, fallback, translations))) => {
                            let locale = node.get("locale").and_then(Value::as_str).unwrap_or("");
                            if !locale.is_empty() && locale != default_locale && locale != fallback
                            {
                                let has_translation = translations
                                    .get(locale)
                                    .is_some_and(|value| !value.is_null());
                                // An absent fallback_locale is itself the
                                // missing-translation failure, not a pass.
                                let fallback_ok = node
                                    .get("fallback_locale")
                                    .and_then(Value::as_str)
                                    .map(|fb| {
                                        fb == fallback
                                            || translations.get(fb).is_some_and(|v| !v.is_null())
                                    })
                                    .unwrap_or(false);
                                if !has_translation && !fallback_ok {
                                    errors.push(fe(
                                        &format!("{base}.locale"),
                                        "journey_template_missing",
                                        &format!("fallback locale missing for {locale}"),
                                    ));
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(_) => {
                            errors.push(fe(
                                &format!("{base}.locale"),
                                "journey_template_missing",
                                "template locales could not be loaded; set a fallback_locale before publishing",
                            ));
                        }
                    }
                }
            }
            "webhook" => {
                if let Some(body) = node.get("payload") {
                    if !body.is_object() || body.to_string().len() > 32_768 {
                        errors.push(fe(
                            &format!("{base}.payload"),
                            "journey_invalid_node",
                            "webhook payload must be an object of at most 32768 bytes",
                        ));
                    }
                }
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
            "partner_sync" => {
                let fid_raw = node.get("flow_id").and_then(Value::as_str).unwrap_or("");
                match fid_raw.parse::<Uuid>() {
                    Ok(id) => {
                        let exists = open_engage_storage::delivery::audience_flow_exists(pool, id)
                            .await
                            .unwrap_or(false);
                        if !exists {
                            errors.push(fe(
                                &format!("{base}.flow_id"),
                                "journey_invalid_node",
                                "audience sync flow not found — select an existing audience_sync flow from Integrations",
                            ));
                        }
                    }
                    Err(_) => {
                        errors.push(fe(
                            &format!("{base}.flow_id"),
                            "journey_invalid_node",
                            "flow_id must be an active audience_sync flow ID (create an audience sync flow under Integrations first)",
                        ));
                    }
                }
                if let Some(op) = node.get("op") {
                    if !matches!(op.as_str(), Some("add") | Some("remove")) {
                        errors.push(fe(
                            &format!("{base}.op"),
                            "journey_invalid_node",
                            "op must be add or remove",
                        ));
                    }
                }
                if let Some(on_error) = node.get("on_error") {
                    if !matches!(on_error.as_str(), Some("continue") | Some("fail")) {
                        errors.push(fe(
                            &format!("{base}.on_error"),
                            "journey_invalid_node",
                            "on_error must be continue or fail",
                        ));
                    }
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
        for e in validate_rule_with_retention(rule, retention_days) {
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
        for e in validate_rule_with_retention(rule, retention_days) {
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
                Ok(id) => {
                    let kind: Option<String> =
                        open_engage_storage::segments::segment_trigger_state(pool, id)
                            .await
                            .ok()
                            .flatten()
                            .map(|(kind, _)| kind);
                    match kind.as_deref() {
                        None => true,
                        Some("static") => {
                            errors.push(fe(
                                "trigger.segment_id",
                                "journey_trigger_invalid",
                                "segment_enter requires a live audience; static lists can be used with a scheduled trigger",
                            ));
                            false
                        }
                        Some(_) => false,
                    }
                }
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

    // Frequency cap and quiet hours are honored at runtime, so malformed
    // shapes are validation errors instead of silently ignored settings.
    if let Some(cap) = trigger.and_then(|t| t.get("frequency_cap")) {
        let cap_ok = cap.as_object().is_some_and(|obj| {
            matches!(
                obj.get("window").and_then(Value::as_str),
                Some("24h" | "7d")
            ) && obj
                .get("max")
                .and_then(Value::as_i64)
                .is_some_and(|max| (1..=1000).contains(&max))
        });
        if !cap_ok {
            errors.push(fe(
                "trigger.frequency_cap",
                "journey_trigger_invalid",
                "frequency_cap requires window 24h or 7d and max between 1 and 1000",
            ));
        }
    }
    if let Some(quiet) = trigger.and_then(|t| t.get("quiet_hours")) {
        let quiet_ok = quiet.as_object().is_some_and(|obj| {
            let valid_time = |key: &str| {
                obj.get(key).and_then(Value::as_str).is_some_and(|v| {
                    v.len() == 5
                        && v.as_bytes().iter().enumerate().all(|(i, b)| {
                            if i == 2 {
                                *b == b':'
                            } else {
                                b.is_ascii_digit()
                            }
                        })
                        && v.get(0..2)
                            .and_then(|h| h.parse::<u32>().ok())
                            .is_some_and(|h| h <= 23)
                        && v.get(3..5)
                            .and_then(|m| m.parse::<u32>().ok())
                            .is_some_and(|m| m <= 59)
                })
            };
            valid_time("start") && valid_time("end")
        });
        if !quiet_ok {
            errors.push(fe(
                "trigger.quiet_hours",
                "journey_trigger_invalid",
                "quiet_hours requires start and end as HH:MM times",
            ));
        }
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
    Ok((errors, warnings))
}

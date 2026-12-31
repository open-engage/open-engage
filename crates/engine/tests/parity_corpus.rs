#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Replays the engine-owned executable portion of the revised BASE-002 parity
//! corpus against the real engine/domain/storage implementations.
//!
//! DB-backed scenarios live in `parity_db.rs`; analytics app-helper cases live
//! in `apps/openengage/tests/parity_analytics.rs`. Every case is executable
//! somewhere; no label-only frozen categories remain.

use std::collections::HashMap;

use chrono::{DateTime, SecondsFormat, Utc};
use open_engage_domain::RuleAst;
use open_engage_engine::delivery::{
    api_message_id, decode_cursor, decrypt_secret, encode_cursor, encrypt_secret,
    journey_message_id as delivery_journey_message_id, mint_unsubscribe_token, normalize_address,
    render_template, signing_secret_prefix, validate_template, verify_unsubscribe_token,
};
use open_engage_engine::identity::{
    is_blocked, mask_email, mask_phone, normalize_email, normalize_phone, validate_consent_fields,
    validate_purpose, IdentKind, BLOCKED_VALUES, SUPPRESSION_REASONS,
};
use open_engage_engine::ingestion::parse_call_with_retention;
use open_engage_engine::journeys::{ab_variant, journey_message_id as journeys_journey_message_id};
use open_engage_engine::security::escape_csv_cell;
use open_engage_engine::segments::{
    collect_consent_preds, collect_event_preds, eval_rule, parse_duration_secs,
    parse_event_filters, parse_static_csv, validate_rule_with_retention,
};
use open_engage_storage::segments::EventPredicate;
use open_engage_testkit::parity::{frozen_corpus, DifferentialOracle, ParityCase};
use serde_json::{json, Map, Value};
use uuid::Uuid;

const WIRE_FIXTURE: &str = include_str!("../../contracts/fixtures/wire.json");

fn err_value(error: impl ToString) -> Value {
    json!({ "ok": false, "error": error.to_string() })
}

fn eval_rule_ast(input: &Value) -> Result<Value, String> {
    let rule = input.get("rule").cloned().ok_or("rule missing")?;
    match serde_json::from_value::<RuleAst>(rule) {
        Ok(ast) => Ok(json!({ "valid": true, "ast": ast })),
        Err(error) => Ok(json!({ "valid": false, "error": error.to_string() })),
    }
}

fn eval_rule_validation(input: &Value) -> Result<Value, String> {
    let rule = input.get("rule").cloned().ok_or("rule missing")?;
    let validator = input
        .get("validator")
        .and_then(Value::as_str)
        .unwrap_or("engine");
    match validator {
        "domain" => match serde_json::from_value::<RuleAst>(rule) {
            Ok(_) => Ok(json!({ "valid": true })),
            Err(error) => Ok(json!({ "valid": false, "error": error.to_string() })),
        },
        "engine" => {
            let retention_days = input
                .get("retention_days")
                .and_then(Value::as_i64)
                .unwrap_or(30);
            let errors = validate_rule_with_retention(&rule, retention_days);
            Ok(json!({ "valid": errors.is_empty(), "errors": errors }))
        }
        other => Err(format!("unknown rule validator '{other}'")),
    }
}

fn event_predicate_value(pred: &EventPredicate) -> Value {
    json!({
        "event": pred.event,
        "window_secs": pred.window_secs,
        "filters": pred.filters.iter().map(|f| json!({
            "property": f.property,
            "op": f.op,
            "value": f.value,
        })).collect::<Vec<_>>(),
    })
}

fn eval_rule_events(input: &Value) -> Result<Value, String> {
    let scenario = input
        .get("scenario")
        .and_then(Value::as_str)
        .ok_or("scenario missing")?;
    match scenario {
        "eval" => {
            let rule = input.get("rule").cloned().ok_or("rule missing")?;
            let attrs = input.get("attrs").cloned().unwrap_or_else(|| json!({}));
            let mut counts: HashMap<EventPredicate, i64> = HashMap::new();
            for entry in input
                .get("counts")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
            {
                let window = entry.get("window").and_then(Value::as_str).unwrap_or("");
                let mut obj = Map::new();
                if let Some(filters) = entry.get("filters") {
                    obj.insert("filters".to_string(), filters.clone());
                }
                let pred = EventPredicate {
                    event: entry
                        .get("event")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    window_secs: parse_duration_secs(window).unwrap_or(0),
                    filters: parse_event_filters(&obj),
                };
                counts.insert(
                    pred,
                    entry.get("count").and_then(Value::as_i64).unwrap_or(0),
                );
            }
            let mut consents: HashMap<(String, String), Option<String>> = HashMap::new();
            for entry in input
                .get("consents")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
            {
                let channel = entry
                    .get("channel")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let purpose = entry
                    .get("purpose")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let status = entry
                    .get("status")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                consents.insert((channel, purpose), status);
            }
            Ok(json!({ "matched": eval_rule(&rule, &attrs, &counts, &consents) }))
        }
        "collect" => {
            let rule = input.get("rule").cloned().ok_or("rule missing")?;
            let event_preds: Vec<Value> = collect_event_preds(&rule)
                .iter()
                .map(event_predicate_value)
                .collect();
            let consent_preds: Vec<Vec<String>> = collect_consent_preds(&rule)
                .into_iter()
                .map(|(channel, purpose, status)| vec![channel, purpose, status])
                .collect();
            Ok(json!({ "event_preds": event_preds, "consent_preds": consent_preds }))
        }
        "duration" => {
            if let Some(values) = input.get("values").and_then(Value::as_array) {
                let seconds: Vec<Option<i64>> = values
                    .iter()
                    .map(|value| value.as_str().and_then(parse_duration_secs))
                    .collect();
                Ok(json!({ "seconds": seconds }))
            } else {
                let value = input
                    .get("value")
                    .and_then(Value::as_str)
                    .ok_or("value missing")?;
                Ok(json!({ "seconds": parse_duration_secs(value) }))
            }
        }
        "late_reorder_duplicates" => {
            let payload = input.get("payload").cloned().ok_or("payload missing")?;
            let retention_days = input
                .get("retention_days")
                .and_then(Value::as_i64)
                .unwrap_or(30);
            let now: DateTime<Utc> = match input.get("now").and_then(Value::as_str) {
                Some(raw) => DateTime::parse_from_rfc3339(raw)
                    .map_err(|e| e.to_string())?
                    .with_timezone(&Utc),
                None => DateTime::parse_from_rfc3339("2026-12-31T12:00:00Z")
                    .map_err(|e| e.to_string())?
                    .with_timezone(&Utc),
            };
            match parse_call_with_retention(&payload, None, now, retention_days) {
                Ok(parsed) => Ok(json!({
                    "ok": true,
                    "call_type": parsed.call_type.as_str(),
                    "user_id": parsed.user_id,
                    "event": parsed.event,
                    "message_id": parsed.message_id,
                    "timestamp": parsed.timestamp
                        .map(|t| t.to_rfc3339_opts(SecondsFormat::Secs, true)),
                })),
                Err(error) => Ok(json!({
                    "ok": false,
                    "status": error.status,
                    "code": error.code,
                    "field": error.field,
                    "message": error.message,
                })),
            }
        }
        other => Err(format!("unknown rule.events scenario '{other}'")),
    }
}

fn eval_identity_pure(input: &Value) -> Result<Value, String> {
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    let value = || {
        input
            .get("value")
            .and_then(Value::as_str)
            .ok_or_else(|| "value missing".to_string())
    };
    match op {
        "normalize_email" => match normalize_email(value()?) {
            Ok(v) => Ok(json!({ "ok": true, "value": v })),
            Err(e) => Ok(err_value(e)),
        },
        "normalize_phone" => match normalize_phone(value()?) {
            Ok(v) => Ok(json!({ "ok": true, "value": v })),
            Err(e) => Ok(err_value(e)),
        },
        "validate_purpose" => match validate_purpose(value()?) {
            Ok(()) => Ok(json!({ "ok": true })),
            Err(e) => Ok(err_value(e)),
        },
        "is_blocked" => Ok(json!({ "blocked": is_blocked(value()?) })),
        "mask_email" => Ok(json!({ "masked": mask_email(value()?) })),
        "mask_phone" => Ok(json!({ "masked": mask_phone(value()?) })),
        "ident_priority" => {
            let kind = IdentKind::parse(value()?).ok_or("unknown identifier kind")?;
            Ok(json!({ "priority": kind.priority() }))
        }
        "ident_is_pii" => {
            let kind = IdentKind::parse(value()?).ok_or("unknown identifier kind")?;
            Ok(json!({ "is_pii": kind.is_pii() }))
        }
        "blocked_values" => Ok(json!({ "values": BLOCKED_VALUES })),
        "suppression_reasons" => Ok(json!({ "values": SUPPRESSION_REASONS })),
        other => Err(format!("unknown identity.pure op '{other}'")),
    }
}

fn eval_static_csv(input: &Value) -> Result<Value, String> {
    let body = input
        .get("body")
        .and_then(Value::as_str)
        .ok_or("body missing")?;
    match parse_static_csv(body) {
        Ok(rows) => Ok(json!({ "ok": true, "rows": rows })),
        Err(error) => Ok(json!({ "ok": false, "error": error })),
    }
}

fn eval_delivery_template(input: &Value) -> Result<Value, String> {
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    let template = input
        .get("template")
        .and_then(Value::as_str)
        .ok_or("template missing")?;
    match op {
        "render" => {
            let context = input.get("context").cloned().unwrap_or_else(|| json!({}));
            let escape_html = input
                .get("escape_html")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            match render_template(template, &context, escape_html) {
                Ok(out) => Ok(json!({
                    "ok": true,
                    "text": out.text,
                    "missing_variables": out.missing_variables,
                })),
                Err(error) => Ok(json!({ "ok": false, "error": error })),
            }
        }
        "validate" => match validate_template(template) {
            Ok(()) => Ok(json!({ "ok": true })),
            Err(error) => Ok(json!({ "ok": false, "error": error })),
        },
        other => Err(format!("unknown delivery.template op '{other}'")),
    }
}

fn eval_delivery_pure(input: &Value) -> Result<Value, String> {
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    match op {
        "journey_message_id" => {
            let run_id = input
                .get("run_id")
                .and_then(Value::as_str)
                .ok_or("run_id missing")?;
            let node_id = input
                .get("node_id")
                .and_then(Value::as_str)
                .ok_or("node_id missing")?;
            let version = input
                .get("version")
                .and_then(Value::as_i64)
                .ok_or("version missing")?;
            let (message_id, key) = delivery_journey_message_id(run_id, node_id, version);
            Ok(json!({ "message_id": message_id, "key": key }))
        }
        "api_message_id" => {
            let k = input.get("k").and_then(Value::as_str).ok_or("k missing")?;
            let (message_id, key) = api_message_id(k);
            Ok(json!({ "message_id": message_id, "key": key }))
        }
        "signing_prefix" => {
            let secret = input
                .get("secret")
                .and_then(Value::as_str)
                .ok_or("secret missing")?;
            Ok(json!({ "prefix": signing_secret_prefix(secret) }))
        }
        "normalize_address" => {
            let channel = input
                .get("channel")
                .and_then(Value::as_str)
                .ok_or("channel missing")?;
            let address = input
                .get("address")
                .and_then(Value::as_str)
                .ok_or("address missing")?;
            Ok(json!({ "address": normalize_address(channel, address) }))
        }
        "escape_csv_cell" => {
            let cell = input
                .get("cell")
                .and_then(Value::as_str)
                .ok_or("cell missing")?;
            Ok(json!({ "escaped": escape_csv_cell(cell) }))
        }
        "secret_roundtrip" => {
            let key_hex = input
                .get("master_key_hex")
                .and_then(Value::as_str)
                .ok_or("master_key_hex missing")?;
            let key = hex::decode(key_hex).map_err(|e| e.to_string())?;
            let plaintext = input
                .get("plaintext")
                .and_then(Value::as_str)
                .ok_or("plaintext missing")?;
            let roundtrip = encrypt_secret(&key, plaintext)
                .and_then(|(ct, nonce)| decrypt_secret(&key, &ct, &nonce))
                .is_some_and(|decrypted| decrypted == plaintext);
            Ok(json!({ "roundtrip": roundtrip }))
        }
        "cursor_roundtrip" => {
            let key = input
                .get("key")
                .and_then(Value::as_str)
                .ok_or("key missing")?;
            let created_at = input
                .get("created_at")
                .and_then(Value::as_str)
                .ok_or("created_at missing")?;
            let created: DateTime<Utc> = DateTime::parse_from_rfc3339(created_at)
                .map_err(|e| e.to_string())?
                .with_timezone(&Utc);
            let id = input
                .get("id")
                .and_then(Value::as_str)
                .ok_or("id missing")?;
            let token = encode_cursor(key.as_bytes(), created, id);
            match decode_cursor(key.as_bytes(), &token) {
                Some((dt, decoded_id)) => Ok(json!({
                    "ok": true,
                    "id": decoded_id,
                    "created_at": dt.to_rfc3339_opts(SecondsFormat::Secs, true),
                })),
                None => Ok(json!({ "ok": false })),
            }
        }
        "cursor_tamper" => {
            let key = input
                .get("key")
                .and_then(Value::as_str)
                .ok_or("key missing")?;
            let created_at = input
                .get("created_at")
                .and_then(Value::as_str)
                .ok_or("created_at missing")?;
            let created: DateTime<Utc> = DateTime::parse_from_rfc3339(created_at)
                .map_err(|e| e.to_string())?
                .with_timezone(&Utc);
            let id = input
                .get("id")
                .and_then(Value::as_str)
                .ok_or("id missing")?;
            let mut token = encode_cursor(key.as_bytes(), created, id);
            let replacement = if token.ends_with('A') { 'B' } else { 'A' };
            token.pop();
            token.push(replacement);
            Ok(json!({ "decoded": decode_cursor(key.as_bytes(), &token).is_some() }))
        }
        "unsubscribe_roundtrip" => {
            let secret = input
                .get("secret")
                .and_then(Value::as_str)
                .ok_or("secret missing")?;
            let user_id = input
                .get("user_id")
                .and_then(Value::as_str)
                .ok_or("user_id missing")?;
            let token = mint_unsubscribe_token(secret.as_bytes(), user_id);
            match verify_unsubscribe_token(secret.as_bytes(), &token, Utc::now().timestamp()) {
                Ok(verified) => Ok(json!({ "ok": true, "user_id": verified })),
                Err(error) => Ok(json!({ "ok": false, "error": error })),
            }
        }
        "unsubscribe_verify" => {
            let secret = input
                .get("secret")
                .and_then(Value::as_str)
                .ok_or("secret missing")?;
            let token = input
                .get("token")
                .and_then(Value::as_str)
                .ok_or("token missing")?;
            let now_unix = input
                .get("now_unix")
                .and_then(Value::as_i64)
                .ok_or("now_unix missing")?;
            match verify_unsubscribe_token(secret.as_bytes(), token, now_unix) {
                Ok(user_id) => Ok(json!({ "ok": true, "user_id": user_id })),
                Err(error) => Ok(json!({ "ok": false, "error": error })),
            }
        }
        other => Err(format!("unknown delivery.pure op '{other}'")),
    }
}

fn eval_journeys_pure(input: &Value) -> Result<Value, String> {
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    match op {
        "ab_variant" => {
            let journey_id: Uuid = input
                .get("journey_id")
                .and_then(Value::as_str)
                .ok_or("journey_id missing")?
                .parse()
                .map_err(|e: uuid::Error| e.to_string())?;
            let run_id: Uuid = input
                .get("run_id")
                .and_then(Value::as_str)
                .ok_or("run_id missing")?
                .parse()
                .map_err(|e: uuid::Error| e.to_string())?;
            let node_id = input
                .get("node_id")
                .and_then(Value::as_str)
                .ok_or("node_id missing")?;
            let variants: Vec<(String, i64)> = input
                .get("variants")
                .and_then(Value::as_array)
                .ok_or("variants missing")?
                .iter()
                .map(|v| {
                    Ok((
                        v.get("key")
                            .and_then(Value::as_str)
                            .ok_or("variant key missing")?
                            .to_string(),
                        v.get("weight")
                            .and_then(Value::as_i64)
                            .ok_or("variant weight missing")?,
                    ))
                })
                .collect::<Result<_, &str>>()?;
            Ok(json!({ "variant": ab_variant(journey_id, run_id, node_id, &variants) }))
        }
        "journey_message_id" => {
            let run_id: Uuid = input
                .get("run_id")
                .and_then(Value::as_str)
                .ok_or("run_id missing")?
                .parse()
                .map_err(|e: uuid::Error| e.to_string())?;
            let node_id = input
                .get("node_id")
                .and_then(Value::as_str)
                .ok_or("node_id missing")?;
            let version = input
                .get("version")
                .and_then(Value::as_i64)
                .ok_or("version missing")? as i32;
            Ok(json!({
                "message_id": journeys_journey_message_id(run_id, node_id, version)
            }))
        }
        other => Err(format!("unknown journeys.pure op '{other}'")),
    }
}

fn eval_erasure_pure(input: &Value) -> Result<Value, String> {
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    match op {
        "steps" => Ok(json!({ "steps": open_engage_storage::security::STEP_NAMES })),
        "escape_csv_cell" => {
            let cell = input
                .get("cell")
                .and_then(Value::as_str)
                .ok_or("cell missing")?;
            Ok(json!({ "escaped": escape_csv_cell(cell) }))
        }
        other => Err(format!("unknown erasure.pure op '{other}'")),
    }
}

fn eval_consent_validation(input: &Value) -> Result<Value, String> {
    let fields = input
        .get("fields")
        .and_then(Value::as_array)
        .ok_or("fields missing")?;
    let results: Vec<Value> = fields
        .iter()
        .map(|field| {
            let channel = field.get("channel").and_then(Value::as_str).unwrap_or("");
            let purpose = field.get("purpose").and_then(Value::as_str).unwrap_or("");
            let status = field.get("status").and_then(Value::as_str).unwrap_or("");
            let source = field.get("source").and_then(Value::as_str).unwrap_or("");
            match validate_consent_fields(channel, purpose, status, source) {
                Ok(()) => json!({ "ok": true }),
                Err(error) => json!({ "ok": false, "error": error.to_string() }),
            }
        })
        .collect();
    Ok(json!({ "results": results }))
}

fn eval_api_request(input: &Value) -> Result<Value, String> {
    let fixture: Value = serde_json::from_str(WIRE_FIXTURE).map_err(|e| e.to_string())?;
    let groups = fixture
        .get("v1_endpoint_groups")
        .and_then(Value::as_object)
        .ok_or("wire fixture missing v1_endpoint_groups")?;
    match input.get("scenario").and_then(Value::as_str).unwrap_or("") {
        "endpoint_golden" => {
            let group = input
                .get("group")
                .and_then(Value::as_str)
                .ok_or("group missing")?;
            let method = input
                .get("method")
                .and_then(Value::as_str)
                .ok_or("method missing")?;
            let path = input
                .get("path")
                .and_then(Value::as_str)
                .ok_or("path missing")?;
            let endpoint = groups
                .get(group)
                .and_then(|g| g.get("endpoints"))
                .and_then(Value::as_array)
                .and_then(|list| {
                    list.iter().find(|e| {
                        e.get("method").and_then(Value::as_str) == Some(method)
                            && e.get("path").and_then(Value::as_str) == Some(path)
                    })
                })
                .ok_or_else(|| format!("wire fixture missing {group} {method} {path}"))?;
            Ok(json!({
                "method": method,
                "path": path,
                "status": endpoint.get("status").cloned().ok_or("status missing")?,
                "response": endpoint.get("response").cloned().ok_or("response missing")?,
            }))
        }
        "endpoint_group_summary" => {
            let mut summary = Map::new();
            for (name, group) in groups {
                summary.insert(
                    name.clone(),
                    json!({
                        "prefix": group.get("prefix").cloned().ok_or("prefix missing")?,
                        "endpoints": group
                            .get("endpoints")
                            .and_then(Value::as_array)
                            .map(Vec::len)
                            .ok_or("endpoints missing")?,
                    }),
                );
            }
            Ok(json!({ "groups": summary }))
        }
        other => Err(format!("unknown api.request scenario '{other}'")),
    }
}

fn eval_replayable(case: &ParityCase) -> Result<Value, String> {
    let kind = case
        .input
        .get("kind")
        .and_then(Value::as_str)
        .ok_or("input.kind missing")?;
    match kind {
        "rule.ast" => eval_rule_ast(&case.input),
        "rule.validation" => eval_rule_validation(&case.input),
        "rule.events" => eval_rule_events(&case.input),
        "identity.pure" => eval_identity_pure(&case.input),
        "static.csv" => eval_static_csv(&case.input),
        "delivery.template" => eval_delivery_template(&case.input),
        "delivery.pure" => eval_delivery_pure(&case.input),
        "journeys.pure" => eval_journeys_pure(&case.input),
        "erasure.pure" => eval_erasure_pure(&case.input),
        "consent.scenario" => eval_consent_validation(&case.input),
        "api.request" => eval_api_request(&case.input),
        other => Err(format!("kind '{other}' is not replayable here")),
    }
}

const APP_AND_DB_KINDS: &[&str] = &[
    "analytics.pure",
    "identity.scenario",
    "static.import",
    "snapshots.capture",
    "suppression.scenario",
    "erasure.scenario",
    "delivery.provider",
    "journeys.validate",
    "journeys.runtime",
];

fn is_engine_replayable(case: &ParityCase) -> bool {
    let kind = case.input.get("kind").and_then(Value::as_str).unwrap_or("");
    let scenario = case.input.get("scenario").and_then(Value::as_str);
    !APP_AND_DB_KINDS.contains(&kind)
        && !(kind == "rule.events" && scenario == Some("dedupe_ingest"))
        && !(kind == "consent.scenario" && scenario != Some("consent_validation"))
}

/// Legacy baseline: the frozen golden itself. The candidate is the live
/// implementation. A future replacement implementation swaps the candidate
/// evaluator while this frozen legacy snapshot stays untouched.
fn legacy_golden(case: &ParityCase) -> Result<Value, String> {
    Ok(case.expected.clone())
}

#[test]
fn engine_corpus_cases_replay_against_frozen_goldens() {
    let corpus = frozen_corpus();
    let replayable: Vec<ParityCase> = corpus
        .cases
        .iter()
        .filter(|case| is_engine_replayable(case))
        .cloned()
        .collect();
    assert!(!replayable.is_empty(), "no replayable parity cases found");

    let report = DifferentialOracle::new(&replayable).compare(legacy_golden, eval_replayable);
    report.assert_ok();
    assert_eq!(report.compared, replayable.len());
    assert_eq!(report.passed, replayable.len());
}

#[test]
fn every_corpus_case_is_executable_by_a_parity_suite() {
    let corpus = frozen_corpus();
    let mut engine = 0usize;
    let mut app = 0usize;
    let mut db = 0usize;
    for case in &corpus.cases {
        let kind = case.input.get("kind").and_then(Value::as_str).unwrap_or("");
        let scenario = case.input.get("scenario").and_then(Value::as_str);
        if kind == "analytics.pure" {
            app += 1;
        } else if APP_AND_DB_KINDS.contains(&kind)
            || (kind == "rule.events" && scenario == Some("dedupe_ingest"))
            || (kind == "consent.scenario" && scenario != Some("consent_validation"))
        {
            db += 1;
        } else {
            engine += 1;
        }
    }
    assert_eq!(engine + app + db, corpus.cases.len());
    assert!(engine > 0 && app > 0 && db > 0);
    // No legacy frozen label-only kinds remain.
    for kind in [
        "identity.scenario",
        "static.import",
        "snapshots.capture",
        "suppression.scenario",
        "erasure.scenario",
        "delivery.provider",
        "journeys.validate",
        "journeys.runtime",
    ] {
        assert!(
            corpus
                .cases
                .iter()
                .any(|c| c.input.get("kind").and_then(Value::as_str) == Some(kind)),
            "required executable area {kind} has no cases"
        );
    }
}

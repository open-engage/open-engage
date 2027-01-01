#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Replays the engine-owned executable portion of the revised BASE-002 parity
//! corpus against the real engine/domain/storage implementations.
//!
//! DB-backed scenarios live in `parity_db.rs`; analytics app-helper cases live
//! in `apps/openengage/tests/parity_analytics.rs`. Every case is executable
//! somewhere; no label-only frozen categories remain.

use std::collections::HashMap;

use chrono::{DateTime, SecondsFormat, Utc};
use open_engage_connectors::channels::credentials::{
    is_secret_field_name, merge_credential_rotation, next_secret_version, redact_secret_fields,
    redact_text, secret_strings_in, strip_secret_fields, validate_rotation,
};
use open_engage_connectors::channels::manifest::{
    field_specs_from_value, validate_fields_against_values, validate_manifest,
    validate_provider_key,
};
use open_engage_connectors::channels::types::{
    CredentialRotation, ProviderManifest, ProviderSource,
};
use open_engage_connectors::channels::ProviderRegistry;
use open_engage_connectors::webhooks::{
    hmac_sha1, hmac_sha256_hex, provider_backoff_secs, sign, verify, verify_with_window,
    webhook_backoff_secs,
};
use open_engage_domain::ChannelKind;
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
use open_engage_engine::import_engine::{parse_and_validate_mapping, presets, preview_mapping};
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

fn manifest_summary(m: &ProviderManifest) -> Value {
    json!({
        "provider_key": m.provider_key,
        "channel": m.channel.as_str(),
        "name": m.name,
        "source": m.source.as_str(),
        "auth_types": m.auth_types,
        "oauth": m.oauth,
        "direct_send": m.capabilities.direct_send,
        "event_webhook": m.capabilities.event_webhook,
        "inbound_callbacks": m.capabilities.inbound_callbacks,
        "delivery_receipts": m.capabilities.delivery_receipts,
        "opt_out_keywords": m.capabilities.opt_out_keywords,
        "non_destructive_test": m.capabilities.non_destructive_test.as_str(),
        "setup_required": m.setup_fields.iter().filter(|f| f.required)
            .map(|f| f.key.clone()).collect::<Vec<_>>(),
        "config_required": m.config_schema.iter().filter(|f| f.required)
            .map(|f| f.key.clone()).collect::<Vec<_>>(),
        "valid": validate_manifest(m).is_ok(),
    })
}

fn merge_json(base: &mut Value, patch: &Value) {
    match (base, patch) {
        (Value::Object(base_map), Value::Object(patch_map)) => {
            for (key, value) in patch_map {
                match base_map.get_mut(key) {
                    Some(existing) if existing.is_object() && value.is_object() => {
                        merge_json(existing, value);
                    }
                    _ => {
                        base_map.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        (base, patch) => *base = patch.clone(),
    }
}

fn eval_connector_pure(input: &Value) -> Result<Value, String> {
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    let registry = ProviderRegistry::with_builtins().map_err(|e| e.to_string())?;
    match op {
        "registry_manifests" => {
            let all = registry.manifests();
            let manifests: Vec<Value> = all.iter().map(manifest_summary).collect();
            let mut channels = Map::new();
            for channel in ChannelKind::ALL {
                channels.insert(
                    channel.as_str().to_string(),
                    json!({
                        "active": registry.manifests_for_channel(channel, false).len(),
                        "all": registry.manifests_for_channel(channel, true).len(),
                    }),
                );
            }
            Ok(json!({
                "keys": registry.keys(),
                "count": all.len(),
                "channels": channels,
                "manifests": manifests,
            }))
        }
        "effective_key" => {
            let provider_key = input
                .get("provider_key")
                .and_then(Value::as_str)
                .ok_or("provider_key missing")?;
            let public_config = input
                .get("public_config")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let effective = registry
                .effective_key(provider_key, &public_config)
                .map(str::to_string);
            let manifest_provider = effective
                .as_deref()
                .and_then(|key| registry.manifest(key))
                .map(|m| m.provider_key);
            Ok(json!({
                "effective": effective,
                "contains_requested": registry.contains(provider_key),
                "manifest_provider": manifest_provider,
            }))
        }
        "manifest_validate" => {
            let manifest: ProviderManifest = if let Some(base) =
                input.get("base").and_then(Value::as_str)
            {
                let Some(origin) = registry.manifest(base) else {
                    return Ok(
                        json!({ "ok": false, "error": format!("unknown manifest base '{base}'") }),
                    );
                };
                let mut value = serde_json::to_value(origin).map_err(|e| e.to_string())?;
                if let Some(patch) = input.get("mutate") {
                    merge_json(&mut value, patch);
                }
                match serde_json::from_value(value) {
                    Ok(m) => m,
                    Err(error) => return Ok(json!({ "ok": false, "error": error.to_string() })),
                }
            } else {
                let raw = input
                    .get("manifest")
                    .cloned()
                    .ok_or("manifest or base missing")?;
                match serde_json::from_value(raw) {
                    Ok(m) => m,
                    Err(error) => return Ok(json!({ "ok": false, "error": error.to_string() })),
                }
            };
            match validate_manifest(&manifest) {
                Ok(()) => Ok(json!({ "ok": true, "error": null })),
                Err(error) => Ok(json!({ "ok": false, "error": error.to_string() })),
            }
        }
        "fields" => {
            let schema = input.get("schema").cloned().unwrap_or(Value::Null);
            match field_specs_from_value(&schema) {
                Ok(specs) => {
                    let public = input.get("public").cloned().unwrap_or_else(|| json!({}));
                    let credentials = input
                        .get("credentials")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let validation = validate_fields_against_values(&specs, &public, &credentials);
                    Ok(json!({
                        "ok": true,
                        "error": null,
                        "specs": specs,
                        "validation_ok": validation.is_ok(),
                        "validation_error": validation.err().map(|e| e.to_string()),
                    }))
                }
                Err(error) => Ok(json!({
                    "ok": false,
                    "error": error.to_string(),
                    "specs": null,
                    "validation_ok": false,
                    "validation_error": null,
                })),
            }
        }
        "secret_detection" => {
            let names = input
                .get("names")
                .and_then(Value::as_array)
                .ok_or("names missing")?;
            let flags: Vec<bool> = names
                .iter()
                .map(|name| is_secret_field_name(name.as_str().unwrap_or("")))
                .collect();
            Ok(json!({ "flags": flags }))
        }
        "strip_redact" => {
            let value = input.get("value").cloned().ok_or("value missing")?;
            Ok(json!({
                "strip": strip_secret_fields(&value),
                "redact": redact_secret_fields(&value),
                "secrets": secret_strings_in(&value),
            }))
        }
        "redact_text" => {
            let value = input.get("value").cloned().unwrap_or(Value::Null);
            let text = input
                .get("text")
                .and_then(Value::as_str)
                .ok_or("text missing")?;
            let secrets = secret_strings_in(&value);
            Ok(json!({
                "secrets": secrets,
                "redacted": redact_text(text, &secrets),
            }))
        }
        "rotation" => {
            let existing = input.get("existing").cloned().unwrap_or_else(|| json!({}));
            let credentials = input.get("credentials").cloned().unwrap_or(Value::Null);
            let rotation = CredentialRotation {
                credentials,
                expires_at: None,
                scopes: None,
                reason: None,
            };
            let validate = validate_rotation(&rotation);
            let merge = merge_credential_rotation(&existing, &rotation);
            let current = input
                .get("current_version")
                .and_then(Value::as_i64)
                .unwrap_or(0) as i32;
            Ok(json!({
                "validate_ok": validate.is_ok(),
                "validate_error": validate.err().map(|e| e.to_string()),
                "merge_ok": merge.is_ok(),
                "merged": merge.as_ref().ok(),
                "merge_error": merge.err().map(|e| e.to_string()),
                "next_version": next_secret_version(current),
            }))
        }
        "provider_keys" => {
            let checks = input
                .get("checks")
                .and_then(Value::as_array)
                .ok_or("checks missing")?;
            let mut results = Vec::new();
            for check in checks {
                let key = check.get("key").and_then(Value::as_str).unwrap_or("");
                let source = match check.get("source").and_then(Value::as_str) {
                    Some("custom") => ProviderSource::Custom,
                    Some("builtin") => ProviderSource::Builtin,
                    _ => return Err("source must be builtin or custom".to_string()),
                };
                results.push(match validate_provider_key(key, source) {
                    Ok(()) => json!({ "key": key, "ok": true, "error": null }),
                    Err(error) => json!({ "key": key, "ok": false, "error": error.to_string() }),
                });
            }
            Ok(json!({ "results": results }))
        }
        "webhook_sign_verify" => {
            let secret = input
                .get("secret")
                .and_then(Value::as_str)
                .ok_or("secret missing")?;
            let timestamp = input
                .get("timestamp")
                .and_then(Value::as_str)
                .ok_or("timestamp missing")?;
            let body = input
                .get("body")
                .and_then(Value::as_str)
                .ok_or("body missing")?;
            let body_bytes = body.as_bytes();
            let signature = sign(secret, timestamp, body_bytes);
            let now_unix = input.get("now_unix").and_then(Value::as_i64).unwrap_or(0);
            let header = input.get("header").and_then(Value::as_str);
            Ok(json!({
                "hmac_sha256": hmac_sha256_hex(secret, body_bytes),
                "signature": signature,
                "hmac_sha1": hex::encode(hmac_sha1(secret.as_bytes(), body_bytes)),
                "verify_ok": verify(secret, timestamp, body_bytes, &signature),
                "verify_wrong_body": verify(secret, timestamp, b"{}", &signature),
                "verify_wrong_secret": verify("wrong", timestamp, body_bytes, &signature),
                "verify_header": header.map(|h| verify(secret, timestamp, body_bytes, h)),
                "verify_window_ok": verify_with_window(secret, timestamp, body_bytes, &signature, now_unix),
                "verify_window_stale": verify_with_window(secret, timestamp, body_bytes, &signature, now_unix + 301),
                "verify_window_future": verify_with_window(secret, timestamp, body_bytes, &signature, now_unix - 301),
            }))
        }
        "backoff" => {
            let jitter = input
                .get("jitter_frac")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            let attempts = input
                .get("attempts")
                .and_then(Value::as_array)
                .ok_or("attempts missing")?;
            let mut webhook = Vec::new();
            let mut provider = Vec::new();
            for attempt in attempts {
                let attempt = attempt.as_u64().ok_or("attempt must be unsigned")? as u32;
                webhook.push(webhook_backoff_secs(attempt, jitter));
                provider.push(provider_backoff_secs(attempt, jitter));
            }
            Ok(json!({ "webhook": webhook, "provider": provider }))
        }
        other => Err(format!("unknown connector.pure op '{other}'")),
    }
}

fn eval_import_pure(input: &Value) -> Result<Value, String> {
    use sha2::{Digest, Sha256};
    let op = input
        .get("op")
        .and_then(Value::as_str)
        .ok_or("op missing")?;
    match op {
        "presets_names" => {
            let names = presets::names();
            let lookups = input
                .get("lookups")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let results: Vec<Value> = lookups
                .iter()
                .map(|value| {
                    let key = value.as_str().unwrap_or("");
                    match presets::get(key) {
                        Some(yaml) => json!({
                            "input": key,
                            "found": true,
                            "yaml_bytes": yaml.len(),
                            "yaml_sha256": hex::encode(Sha256::digest(yaml.as_bytes())),
                        }),
                        None => json!({
                            "input": key,
                            "found": false,
                            "yaml_bytes": null,
                            "yaml_sha256": null,
                        }),
                    }
                })
                .collect();
            Ok(json!({ "names": names, "lookups": results }))
        }
        "presets_catalog" => {
            let entries: Vec<Value> = presets::catalog()
                .into_iter()
                .map(|entry| {
                    let yaml = entry.get("yaml").and_then(Value::as_str).unwrap_or("");
                    let mut out = entry.clone();
                    if let Some(obj) = out.as_object_mut() {
                        obj.remove("yaml");
                        obj.insert("yaml_bytes".to_string(), json!(yaml.len()));
                        obj.insert(
                            "yaml_sha256".to_string(),
                            json!(hex::encode(Sha256::digest(yaml.as_bytes()))),
                        );
                    }
                    out
                })
                .collect();
            Ok(json!({ "catalog": entries }))
        }
        "mapping_parse" => {
            let mapping = input
                .get("mapping")
                .and_then(Value::as_str)
                .ok_or("mapping missing")?;
            match parse_and_validate_mapping(mapping.as_bytes()) {
                Ok((mapping_json, _)) => Ok(json!({
                    "ok": true,
                    "mapping_json": mapping_json,
                    "errors": [],
                })),
                Err(errors) => Ok(json!({
                    "ok": false,
                    "mapping_json": null,
                    "errors": errors,
                })),
            }
        }
        "preview" => {
            let mapping = if let Some(preset) = input.get("preset").and_then(Value::as_str) {
                match presets::get(preset) {
                    Some(yaml) => yaml.to_string(),
                    None => return Err(format!("unknown preset '{preset}'")),
                }
            } else {
                input
                    .get("mapping")
                    .and_then(Value::as_str)
                    .ok_or("mapping or preset missing")?
                    .to_string()
            };
            let sample = input
                .get("sample")
                .and_then(Value::as_str)
                .ok_or("sample missing")?;
            match preview_mapping(mapping.as_bytes(), sample) {
                Ok(preview) => {
                    let mut preview = preview;
                    if let Some(obj) = preview.as_object_mut() {
                        let yaml = obj
                            .remove("mapping_yaml")
                            .and_then(|v| v.as_str().map(str::to_string))
                            .unwrap_or_default();
                        let mapping_json = obj.remove("mapping_json").unwrap_or(Value::Null);
                        let canonical = open_engage_domain::canonicalize(&mapping_json)
                            .map_err(|error| error.to_string())?;
                        obj.insert("mapping_yaml_bytes".to_string(), json!(yaml.len()));
                        obj.insert(
                            "mapping_yaml_sha256".to_string(),
                            json!(hex::encode(Sha256::digest(canonical.as_bytes()))),
                        );
                    }
                    Ok(json!({ "ok": true, "preview": preview }))
                }
                Err(error) => Ok(json!({
                    "ok": false,
                    "status": error.status,
                    "code": error.code,
                    "detail": error.detail,
                    "errors": error.errors,
                })),
            }
        }
        other => Err(format!("unknown import.pure op '{other}'")),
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
        "connector.pure" => eval_connector_pure(&case.input),
        "import.pure" => eval_import_pure(&case.input),
        other => Err(format!("kind '{other}' is not replayable here")),
    }
}

const APP_KINDS: &[&str] = &["analytics.pure"];
const API_KINDS: &[&str] = &["api.http"];
const DB_KINDS: &[&str] = &[
    "identity.scenario",
    "consent.scenario",
    "static.import",
    "snapshots.capture",
    "suppression.scenario",
    "erasure.scenario",
    "delivery.provider",
    "delivery.scenario",
    "analytics.scenario",
    "late.scenario",
    "journeys.scenario",
    "journeys.validate",
    "journeys.runtime",
];

fn is_db_backed(case: &ParityCase) -> bool {
    let kind = case.input.get("kind").and_then(Value::as_str).unwrap_or("");
    let scenario = case.input.get("scenario").and_then(Value::as_str);
    (DB_KINDS.contains(&kind)
        && !(kind == "consent.scenario" && scenario == Some("consent_validation")))
        || (kind == "rule.events" && scenario == Some("dedupe_ingest"))
}

fn is_engine_replayable(case: &ParityCase) -> bool {
    let kind = case.input.get("kind").and_then(Value::as_str).unwrap_or("");
    !APP_KINDS.contains(&kind) && !API_KINDS.contains(&kind) && !is_db_backed(case)
}

/// Legacy baseline: the frozen golden itself. The candidate is the live
/// implementation. A future replacement implementation swaps the candidate
/// evaluator while this frozen legacy snapshot stays untouched.
fn legacy_golden(case: &ParityCase) -> Result<Value, String> {
    Ok(case.expected.clone())
}

#[tokio::test]
async fn engine_corpus_cases_replay_against_frozen_goldens() {
    let corpus = frozen_corpus();
    let replayable: Vec<ParityCase> = corpus
        .cases
        .iter()
        .filter(|case| is_engine_replayable(case))
        .cloned()
        .collect();
    assert!(!replayable.is_empty(), "no replayable parity cases found");

    if dump_enabled() {
        dump_actuals("engine", &replayable, eval_replayable);
        return;
    }
    let report = DifferentialOracle::new(&replayable).compare(legacy_golden, eval_replayable);
    report.assert_ok();
    assert_eq!(report.compared, replayable.len());
    assert_eq!(report.passed, replayable.len());
}

fn dump_enabled() -> bool {
    std::env::var_os("OPENENGAGE_PARITY_DUMP_DIR").is_some()
}

fn dump_actuals<F>(suite: &str, cases: &[ParityCase], eval: F)
where
    F: Fn(&ParityCase) -> Result<Value, String>,
{
    let dir = std::env::var("OPENENGAGE_PARITY_DUMP_DIR").expect("dump dir");
    std::fs::create_dir_all(&dir).expect("create dump dir");
    let mut map = Map::new();
    for case in cases {
        match eval(case) {
            Ok(value) => {
                map.insert(case.id.clone(), value);
            }
            Err(error) => {
                map.insert(case.id.clone(), json!({ "__error": error }));
            }
        }
    }
    let path = std::path::Path::new(&dir).join(format!("{suite}.json"));
    std::fs::write(
        path,
        serde_json::to_string_pretty(&Value::Object(map)).expect("serialize"),
    )
    .expect("write dump");
}

#[test]
fn every_corpus_case_is_executable_by_a_parity_suite() {
    let corpus = frozen_corpus();
    let mut engine = 0usize;
    let mut app = 0usize;
    let mut db = 0usize;
    let mut api = 0usize;
    for case in &corpus.cases {
        let kind = case.input.get("kind").and_then(Value::as_str).unwrap_or("");
        if APP_KINDS.contains(&kind) {
            app += 1;
        } else if API_KINDS.contains(&kind) {
            api += 1;
        } else if is_db_backed(case) {
            db += 1;
        } else {
            engine += 1;
        }
    }
    assert_eq!(engine, 307, "engine parity_corpus case count");
    assert_eq!(app, 6, "app parity_analytics case count");
    assert_eq!(db, 37, "DB parity_db case count");
    assert_eq!(api, 17, "HTTP parity_api case count");
    assert_eq!(engine + app + db + api, corpus.cases.len());
    assert_eq!(corpus.cases.len(), 367);
    // Required executable areas must each have real cases.
    for kind in [
        "analytics.pure",
        "analytics.scenario",
        "api.http",
        "connector.pure",
        "import.pure",
        "identity.scenario",
        "static.import",
        "snapshots.capture",
        "suppression.scenario",
        "erasure.scenario",
        "delivery.provider",
        "delivery.scenario",
        "journeys.scenario",
        "journeys.validate",
        "journeys.runtime",
        "late.scenario",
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

#![allow(clippy::result_large_err)]
#![allow(dead_code)]
#![allow(unused_imports)]

use std::collections::HashMap;
use std::time::Duration;

pub(crate) use chrono::{DateTime, Utc};
pub(crate) use laravel::prelude::{Request, Response};
pub(crate) use open_engage_connectors::providers::{self, common as pcommon};
pub(crate) use open_engage_domain::Scope;
pub(crate) use open_engage_storage::delivery as dstore;
pub(crate) use serde_json::{Map, Value, json};
pub(crate) use uuid::Uuid;

pub(crate) use crate::http::handlers::common::{
    authorize_scope, body_bytes, field_err, internal, json_resp, prob, problem_field, query_map,
    route_param, svc_or_internal,
};

pub(crate) fn fmt_opt(t: &Option<DateTime<Utc>>) -> Value {
    t.map(|v| Value::String(v.format("%Y-%m-%dT%H:%M:%SZ").to_string()))
        .unwrap_or(Value::Null)
}

pub(crate) fn fmt_ts(v: DateTime<Utc>) -> String {
    v.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub(crate) fn actor_id_of(p: &crate::http::auth::Principal) -> String {
    p.actor.clone()
}

pub(crate) fn conn_json(c: &dstore::ConnectionRecord) -> Value {
    json!({
        "connection_id": c.connection_id.to_string(),
        "provider": c.provider,
        "name": c.name,
        "status": c.status,
        "auth_type": c.auth_type,
        "public_config": c.public_config,
        "has_credentials": true,
        "last_tested_at": fmt_opt(&c.last_tested_at),
        "last_test_status": c.last_test_status,
        "last_test_error": c.last_test_error,
        "last_test_latency_ms": c.last_test_latency_ms,
        "health_detail": c.health_detail,
        "active_flow_count": c.active_flow_count,
        "created_by": c.created_by,
        "created_at": fmt_ts(c.created_at),
        "updated_at": fmt_ts(c.updated_at),
    })
}

pub(crate) fn flow_json(f: &dstore::FlowRecord, conn: Option<&dstore::ConnectionRecord>) -> Value {
    let tested_ok = conn.is_some_and(|c| dstore::flow_tested_ok(f, c));
    json!({
        "flow_id": f.flow_id.to_string(),
        "connection_id": f.connection_id.to_string(),
        "name": f.name,
        "kind": f.kind,
        "status": f.status,
        "segment_id": f.segment_id.map(|u| u.to_string()),
        "target": f.target,
        "last_run_at": fmt_opt(&f.last_run_at),
        "last_error": f.last_error,
        "last_success_at": fmt_opt(&f.last_success_at),
        "last_success_status": f.last_success_status,
        "created_at": fmt_ts(f.created_at),
        "updated_at": fmt_ts(f.updated_at),
        "provider": conn.map(|c| c.provider.clone()).unwrap_or_default(),
        "connection_name": conn.map(|c| c.name.clone()).unwrap_or_default(),
        "tested_ok": tested_ok,
        "test_status": if tested_ok { "tested" } else { "untested" },
    })
}

pub(crate) fn flow_json_with_map(
    f: &dstore::FlowRecord,
    conns: &HashMap<Uuid, dstore::ConnectionRecord>,
) -> Value {
    flow_json(f, conns.get(&f.connection_id))
}

pub(crate) fn delivery_list_json(d: &dstore::ConnectorDeliveryRecord) -> Value {
    json!({
        "delivery_id": d.delivery_id.to_string(),
        "flow_id": d.flow_id.to_string(),
        "flow_name": d.flow_name,
        "flow_kind": d.flow_kind,
        "provider": d.provider,
        "connection_id": d.connection_id.to_string(),
        "connection_name": d.connection_name,
        "kind": d.kind,
        "op": d.op,
        "status": d.status,
        "attempts": d.attempts,
        "max_attempts": d.max_attempts,
        "due_at": fmt_ts(d.due_at),
        "last_status_code": d.last_status_code,
        "last_error": d.last_error,
        "provider_ref": d.provider_ref,
        "item_count": d.item_count,
        "success_count": d.success_count,
        "failed_count": d.failed_count,
        "failure_summary": d.failure_summary,
        "snapshot_parent": d.payload.get("snapshot_parent").cloned().unwrap_or(Value::Null),
        "snapshot_role": d.payload.get("snapshot_role").cloned().unwrap_or(Value::Null),
        "replayable": dstore::replay_block_reason(d).is_none() && !d.has_active_job,
        "replay_of": d.replay_of.map(|u| u.to_string()),
        "created_at": fmt_ts(d.created_at),
        "updated_at": fmt_ts(d.updated_at),
        "delivered_at": fmt_opt(&d.delivered_at),
    })
}

pub(crate) fn delivery_detail_json(d: &dstore::ConnectorDeliveryRecord) -> Value {
    let mut base = delivery_list_json(d);
    if let Some(obj) = base.as_object_mut() {
        obj.insert("subject_id".to_string(), json!(d.subject_id));
        obj.insert("dedupe_key".to_string(), json!(d.dedupe_key));
        obj.insert("payload".to_string(), d.payload.clone());
        obj.insert("request_preview".to_string(), d.request_preview.clone());
        obj.insert("response_preview".to_string(), d.response_preview.clone());
    }
    base
}

pub(crate) fn stats_json(s: &dstore::DeliveryStats) -> Value {
    json!({
        "delivered_24h": s.delivered_24h,
        "failed_24h": s.failed_24h,
        "queued": s.queued,
        "retrying": s.retrying,
        "needs_action": s.needs_action,
    })
}

pub(crate) fn shared_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

pub(crate) fn body_object(request: &Request) -> Result<Map<String, Value>, Response> {
    let bytes = body_bytes(request);
    if bytes.is_empty() {
        return Ok(Map::new());
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| {
        prob(
            400,
            "invalid_json",
            "Invalid JSON",
            "request body is not valid JSON",
        )
    })?;
    match value {
        Value::Object(obj) => Ok(obj),
        _ => Err(field_err(
            "body",
            "invalid_payload",
            "expected a JSON object",
        )),
    }
}

pub(crate) fn reject_unknown_fields(
    obj: &Map<String, Value>,
    allowed: &[&str],
) -> Option<Response> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Some(field_err(
                "body",
                "unknown_field",
                &format!("unknown field: {key}"),
            ));
        }
    }
    None
}

const FORBIDDEN_PUBLIC_KEYS: &[&str] = &[
    "secret",
    "token",
    "password",
    "credential",
    "api_key",
    "private_key",
    "signing",
];

fn check_public_value(v: &Value, depth: usize) -> Result<(), String> {
    match v {
        Value::String(s) => {
            if s.chars().count() > 512 {
                Err("public_config string values must be at most 512 characters".to_string())
            } else {
                Ok(())
            }
        }
        Value::Number(_) | Value::Bool(_) | Value::Null => Ok(()),
        Value::Array(arr) => {
            if arr.len() > 50 {
                return Err("public_config arrays must have at most 50 entries".to_string());
            }
            for item in arr {
                match item {
                    Value::String(s) => {
                        if s.chars().count() > 512 {
                            return Err(
                                "public_config string values must be at most 512 characters"
                                    .to_string(),
                            );
                        }
                    }
                    Value::Number(_) => {}
                    _ => {
                        return Err(
                            "public_config arrays may contain only strings and numbers".to_string()
                        );
                    }
                }
            }
            Ok(())
        }
        Value::Object(obj) => {
            if depth >= 1 {
                return Err("public_config objects may nest at most 1 level".to_string());
            }
            check_public_object(obj, depth + 1)
        }
    }
}

fn check_public_object(obj: &Map<String, Value>, depth: usize) -> Result<(), String> {
    for (key, value) in obj {
        let lower = key.to_lowercase();
        if FORBIDDEN_PUBLIC_KEYS.iter().any(|bad| lower.contains(bad)) {
            return Err(format!("public_config key '{key}' is not allowed"));
        }
        check_public_value(value, depth)?;
    }
    Ok(())
}

pub(crate) fn validate_public_config(v: &Value) -> Result<(), String> {
    let Some(obj) = v.as_object() else {
        return Err("public_config must be a JSON object".to_string());
    };
    if v.to_string().len() > 8192 {
        return Err("public_config must be at most 8192 bytes".to_string());
    }
    check_public_object(obj, 0)
}

pub(crate) fn required_credential_keys(provider: &str) -> &'static [&'static str] {
    match provider {
        "meta" | "tiktok" | "slack" | "hubspot" => &["access_token"],
        "google_analytics" => &["api_secret"],
        "mailchimp" => &["api_key"],
        // google_ads requires access_token OR refresh_token — see
        // `validate_credentials_for`; there is no single required key.
        _ => &[],
    }
}

fn cred_nonempty(obj: &Map<String, Value>, key: &str) -> bool {
    obj.get(key)
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
}

pub(crate) fn validate_credentials_for(provider: &str, v: &Value) -> Result<(), String> {
    let Some(obj) = v.as_object() else {
        return Err("credentials must be a JSON object".to_string());
    };
    if obj.is_empty() || obj.len() > 20 {
        return Err("credentials must have between 1 and 20 entries".to_string());
    }
    for (key, value) in obj {
        let valid_key = (1..=40).contains(&key.len())
            && key
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if !valid_key {
            return Err(format!("invalid credential key '{key}'"));
        }
        let Some(s) = value.as_str() else {
            return Err("credential values must be non-empty strings".to_string());
        };
        if s.trim().is_empty() {
            return Err("credential values must be non-empty strings".to_string());
        }
        if s.chars().count() > 16_384 {
            return Err("credential values are too long".to_string());
        }
    }
    let ok = match provider {
        "meta" | "tiktok" | "slack" => cred_nonempty(obj, "access_token"),
        "hubspot" => cred_nonempty(obj, "access_token") || cred_nonempty(obj, "api_key"),
        "google_analytics" => cred_nonempty(obj, "api_secret"),
        "mailchimp" => cred_nonempty(obj, "api_key"),
        "google_ads" => cred_nonempty(obj, "access_token") || cred_nonempty(obj, "refresh_token"),
        other => return Err(format!("unknown provider {other}")),
    };
    if ok {
        Ok(())
    } else {
        Err(format!(
            "missing required credential for provider {provider}"
        ))
    }
}

pub(crate) fn encrypt_credentials_json(
    master_key: &[u8],
    value: &Value,
) -> Option<(Vec<u8>, Vec<u8>)> {
    open_engage_engine::delivery::encrypt_secret(master_key, &value.to_string())
}

pub(crate) fn decrypt_credentials_json(
    master_key: &[u8],
    c: &dstore::ConnectionRecord,
) -> Option<Value> {
    let plain = open_engage_engine::delivery::decrypt_secret(
        master_key,
        &c.credentials_ciphertext,
        &c.credentials_nonce,
    )?;
    serde_json::from_str(&plain).ok()
}

pub(crate) fn parse_uuid_route(request: &Request, param: &str) -> Result<Uuid, Response> {
    Uuid::parse_str(route_param(request, param))
        .map_err(|_| field_err(param, "invalid_id", "invalid UUID"))
}

pub(crate) fn parse_query_uuid(q: &HashMap<String, String>, key: &str) -> Option<Uuid> {
    q.get(key).and_then(|s| Uuid::parse_str(s).ok())
}

pub(crate) fn public_base_url(request: &Request) -> String {
    if let Ok(env_url) = std::env::var("OPENENGAGE_PUBLIC_URL") {
        let trimmed = env_url.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let first_header = |name: &str| -> Option<String> {
        request
            .header(name)
            .and_then(|v| v.split(',').next())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let proto = first_header("x-forwarded-proto").unwrap_or_else(|| "http".to_string());
    let host = first_header("x-forwarded-host")
        .or_else(|| first_header("host"))
        .unwrap_or_else(|| "localhost".to_string());
    format!("{proto}://{host}")
}

pub(crate) fn urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                out.push_str(&format!("%{byte:02X}"));
            }
        }
    }
    out
}

pub(crate) async fn audit_conn(
    conn: &mut sqlx::PgConnection,
    action: &str,
    actor_id: &str,
    subject_type: &str,
    subject_id: &str,
    payload: &Value,
) -> std::result::Result<(), open_engage_storage::StorageError> {
    dstore::insert_audit(
        conn,
        &format!("connector.{action}"),
        "user",
        Some(actor_id),
        Some(subject_type),
        Some(subject_id),
        payload,
    )
    .await
    .map(|_| ())
}

pub(crate) fn provider_label(provider: &str) -> &'static str {
    match provider {
        "meta" => "Meta",
        "google_ads" => "Google Ads",
        "google_analytics" => "Google Analytics 4",
        "tiktok" => "TikTok",
        "hubspot" => "HubSpot",
        "mailchimp" => "Mailchimp",
        "slack" => "Slack",
        _ => "Integration",
    }
}

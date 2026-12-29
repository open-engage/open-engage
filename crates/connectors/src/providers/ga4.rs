//! Google Analytics 4 Measurement Protocol adapter.
//!
//! Sends events to `/mp/collect` (grouped by `client_id`, max 25 events per
//! request) and validates credentials/targets against the non-destructive
//! `/debug/mp/collect` endpoint so tests never pollute real reports. The
//! `api_secret` travels in the query string (protocol requirement) and must
//! never appear in previews, errors, or logs — always store
//! `safe_url_no_query(...)` endpoints and pass the secret for redaction.

use std::collections::BTreeMap;
use std::time::Instant;

use serde_json::{json, Map, Value};

use super::common as pcommon;
use super::common::{
    AudienceBatch, BatchOutcome, EventBatch, EventItem, NotificationBatch, ProviderError,
    RecordBatch, TestOutcome, UserIdentifiers,
};

fn non_empty_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn api_secret(credentials: &Value) -> Result<String, ProviderError> {
    non_empty_str(credentials, "api_secret")
        .or_else(|| non_empty_str(credentials, "api_key"))
        .ok_or_else(|| ProviderError::Config("google_analytics api_secret is required".to_string()))
}

fn measurement_id(target: &Value, conn_config: &Value) -> Result<String, ProviderError> {
    non_empty_str(target, "measurement_id")
        .or_else(|| non_empty_str(conn_config, "measurement_id"))
        .ok_or_else(|| {
            ProviderError::Config(
                "measurement_id is required in connection or flow target".to_string(),
            )
        })
}

fn mp_base() -> String {
    pcommon::env_base_url(
        "OPENENGAGE_GA4_MP_BASE_URL",
        "https://www.google-analytics.com",
    )
}

fn build_url(path: &str, measurement_id: &str, secret: &str) -> Result<String, ProviderError> {
    let raw = format!("{}{path}", mp_base());
    let mut url = reqwest::Url::parse(&raw).map_err(|_| {
        ProviderError::Config("invalid GA4 Measurement Protocol base URL".to_string())
    })?;
    url.query_pairs_mut()
        .append_pair("measurement_id", measurement_id)
        .append_pair("api_secret", secret);
    Ok(url.to_string())
}

fn is_pii_key(key: &str) -> bool {
    let lower = key.to_lowercase();
    lower.contains("email")
        || lower.contains("phone")
        || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
}

fn ga4_client_id(
    user: Option<&UserIdentifiers>,
    event_id: &str,
    props: &Value,
    target: &Value,
) -> String {
    if let Some(key) = non_empty_str(target, "client_id_property") {
        if let Some(v) = props
            .get(&key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return v.to_string();
        }
    }
    if let Some(v) = props
        .get("client_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return v.to_string();
    }
    let seed = user.map(|u| u.user_id.as_str()).unwrap_or(event_id);
    let hash = pcommon::sha256_hex(seed);
    let n1 = u32::from_str_radix(hash.get(0..8).unwrap_or_default(), 16).unwrap_or(123456789)
        % 900_000_000
        + 100_000_000;
    let n2 = u32::from_str_radix(hash.get(8..16).unwrap_or_default(), 16).unwrap_or(987654321)
        % 900_000_000
        + 100_000_000;
    format!("{n1}.{n2}")
}

fn resolve_user_id(ev: &EventItem, target: &Value) -> Option<String> {
    if let Some(key) = non_empty_str(target, "user_id_property") {
        if let Some(v) = props_str(&ev.properties, &key) {
            return Some(truncate_chars(&v, 36));
        }
    }
    ev.user
        .as_ref()
        .map(|u| u.user_id.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|s| truncate_chars(&s, 36))
}

fn props_str(props: &Value, key: &str) -> Option<String> {
    props
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn scalar_for_param(v: &Value) -> Option<Value> {
    match v {
        Value::String(s) => Some(Value::String(truncate_chars(s, 100))),
        Value::Bool(_) | Value::Number(_) => Some(v.clone()),
        _ => None,
    }
}

fn build_params(ev: &EventItem, target: &Value) -> Value {
    let mut params: Map<String, Value> = Map::new();
    let mapping = target
        .get("param_mapping")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    if !mapping.is_empty() {
        let mut transaction_mapped = false;
        for (from, to) in &mapping {
            let Some(to) = to.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            if is_pii_key(from) || is_pii_key(to) || from.starts_with("__oe_") {
                continue;
            }
            if to == "transaction_id" {
                transaction_mapped = true;
            }
            if let Some(raw) = ev.properties.get(from) {
                if let Some(v) = scalar_for_param(raw) {
                    params.insert(to.to_string(), v);
                }
            }
        }
        if !transaction_mapped {
            if let Some(raw) = ev.properties.get("transaction_id") {
                if let Some(v) = scalar_for_param(raw) {
                    params.insert("transaction_id".to_string(), v);
                }
            }
        }
    } else {
        let safe = pcommon::non_pii_props(&ev.properties, 20, 256);
        if let Some(obj) = safe.as_object() {
            for (key, value) in obj {
                let lower = key.to_lowercase();
                if key.starts_with("__oe_")
                    || matches!(
                        lower.as_str(),
                        "client_id" | "user_id" | "fbc" | "fbp" | "event_id"
                    )
                {
                    continue;
                }
                if let Some(v) = scalar_for_param(value) {
                    params.insert(key.clone(), v);
                }
            }
        }
    }

    params.retain(|k, _| !k.starts_with("__oe_"));
    if !params.contains_key("engagement_time_msec") {
        params.insert("engagement_time_msec".to_string(), json!(1));
    }
    if params.len() > 25 {
        let mut capped: Map<String, Value> = Map::new();
        for (k, v) in params.iter() {
            if capped.len() >= 24 && k != "engagement_time_msec" {
                continue;
            }
            capped.insert(k.clone(), v.clone());
            if capped.len() >= 25 {
                break;
            }
        }
        if !capped.contains_key("engagement_time_msec") {
            if let Some(v) = params.get("engagement_time_msec") {
                capped.insert("engagement_time_msec".to_string(), v.clone());
            }
        }
        params = capped;
    }
    Value::Object(params)
}

fn failure_reason(err: &ProviderError) -> (String, bool) {
    match err {
        ProviderError::Retryable { .. } => ("retryable".to_string(), true),
        ProviderError::Permanent { reason, .. } => (reason.clone(), false),
        ProviderError::Config(_) => ("config".to_string(), false),
        ProviderError::Ambiguous(_) => ("ambiguous".to_string(), true),
    }
}

async fn debug_validate(
    client: &reqwest::Client,
    credentials: &Value,
    measurement_id: &str,
    mapped_count: Option<usize>,
) -> Result<TestOutcome, ProviderError> {
    let secret = api_secret(credentials)?;
    let url = build_url("/debug/mp/collect", measurement_id, &secret)?;
    let body = serde_json::to_vec(&json!({
        "client_id": "555555555.1700000000",
        "events": [{"name": "openengage_test", "params": {"engagement_time_msec": 1}}]
    }))
    .unwrap_or_else(|_| b"{}".to_vec());
    let started = Instant::now();
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::POST,
            url,
            headers: vec![("Content-Type".to_string(), "application/json".to_string())],
            body: Some(body),
            content_type: Some("application/json".to_string()),
        },
        &[&secret],
    )
    .await?;
    let latency_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
    if !reply.ok {
        return Err(pcommon::classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            &[&secret],
        ));
    }
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let messages: Vec<Value> = parsed
        .as_ref()
        .and_then(|v| v.get("validationMessages"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if messages.is_empty() {
        let mut detail = format!(
            "GA4 Measurement Protocol validated for measurement {measurement_id} (debug endpoint — no live event recorded)"
        );
        if let Some(n) = mapped_count {
            detail.push_str(&format!("; {n} mapped event(s) configured"));
        }
        return Ok(TestOutcome {
            ok: true,
            latency_ms,
            detail,
            provider_ref: Some(measurement_id.to_string()),
            new_credentials: None,
        });
    }
    let joined_parts: Vec<String> = messages
        .iter()
        .take(3)
        .map(|item| {
            item.get("message")
                .and_then(Value::as_str)
                .or_else(|| item.get("validationMessage").and_then(Value::as_str))
                .map(str::to_string)
                .unwrap_or_else(|| truncate_chars(&item.to_string(), 200))
        })
        .collect();
    let joined = pcommon::redact_secrets(&joined_parts.join("; "), &[&secret]);
    let joined: String = joined.chars().take(400).collect();
    Err(ProviderError::Permanent {
        status: Some(reply.status),
        reason: "validation_failed".to_string(),
        message: format!("GA4 validation failed: {joined}"),
        auth_invalid: false,
    })
}

pub async fn test_connection(
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let Some(measurement_id) = non_empty_str(conn_config, "measurement_id") else {
        return Err(ProviderError::Config(
            "measurement_id is required in connection settings for GA4 test".to_string(),
        ));
    };
    debug_validate(client, credentials, &measurement_id, None).await
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let measurement_id = measurement_id(target, conn_config)?;
    let mapped_count = target
        .get("event_mappings")
        .and_then(Value::as_object)
        .map(|o| o.len());
    debug_validate(client, credentials, &measurement_id, mapped_count).await
}

pub async fn send_audience(
    _client: &reqwest::Client,
    _batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:audience".to_string(),
    ))
}

pub async fn send_events(
    client: &reqwest::Client,
    batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    let mid = measurement_id(&batch.target, &batch.conn_config)?;
    let secret = api_secret(&batch.credentials)?;
    let url = build_url("/mp/collect", &mid, &secret)?;
    let endpoint_preview = pcommon::safe_url_no_query(&url);

    // MP applies the top-level client_id to every event in the request, so
    // group by client_id first, then sub-chunk each group to 25 events.
    let mut groups: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let mut sample_events: Vec<Value> = Vec::new();
    for ev in &batch.events {
        let cid = ga4_client_id(
            ev.user.as_ref(),
            &ev.event_id,
            &ev.properties,
            &batch.target,
        );
        let name = truncate_chars(&ev.event_name, 40);
        let mut event_obj = Map::new();
        event_obj.insert("name".to_string(), Value::String(name));
        event_obj.insert("params".to_string(), build_params(ev, &batch.target));
        if let Some(uid) = resolve_user_id(ev, &batch.target) {
            event_obj.insert("user_id".to_string(), Value::String(uid));
        }
        let event_value = Value::Object(event_obj);
        if sample_events.len() < 2 {
            sample_events.push(event_value.clone());
        }
        groups.entry(cid).or_default().push(event_value);
    }

    let total = batch.events.len() as i32;
    let mut success_count: i32 = 0;
    let mut failed_count: i32 = 0;
    let mut failure_summary: Vec<Value> = Vec::new();
    let mut failure_reasons: Vec<(String, bool)> = Vec::new();
    let mut last_status: u16 = 0;
    let mut last_reply: Option<pcommon::HttpReply> = None;
    let mut last_error: Option<ProviderError> = None;
    let mut any_chunk_failed = false;
    let mut all_failures_retryable = true;

    for (cid, events) in &groups {
        for chunk in events.chunks(25) {
            let body = serde_json::to_vec(&json!({
                "client_id": cid,
                "events": chunk,
            }))
            .unwrap_or_else(|_| b"{}".to_vec());
            let reply_result = pcommon::execute_request(
                client,
                &pcommon::HttpRequestSpec {
                    method: reqwest::Method::POST,
                    url: url.clone(),
                    headers: vec![("Content-Type".to_string(), "application/json".to_string())],
                    body: Some(body),
                    content_type: Some("application/json".to_string()),
                },
                &[&secret],
            )
            .await;
            match reply_result {
                Ok(reply) => {
                    last_status = reply.status;
                    if reply.ok {
                        success_count += chunk.len() as i32;
                    } else {
                        any_chunk_failed = true;
                        let err = pcommon::classify_http_error(
                            reply.status,
                            reply.retry_after.as_deref(),
                            &reply.body,
                            &[&secret],
                        );
                        let (reason, retriable) = failure_reason(&err);
                        if !retriable {
                            all_failures_retryable = false;
                        }
                        failure_reasons.push((reason.clone(), retriable));
                        failure_summary.push(json!({
                            "reason": reason,
                            "count": chunk.len(),
                            "retriable": retriable,
                        }));
                        failed_count += chunk.len() as i32;
                        last_error = Some(err);
                    }
                    last_reply = Some(reply);
                }
                Err(err) => {
                    any_chunk_failed = true;
                    let (reason, retriable) = failure_reason(&err);
                    if !retriable {
                        all_failures_retryable = false;
                    }
                    failure_reasons.push((reason.clone(), retriable));
                    failure_summary.push(json!({
                        "reason": reason,
                        "count": chunk.len(),
                        "retriable": retriable,
                    }));
                    failed_count += chunk.len() as i32;
                    last_error = Some(err);
                }
            }
        }
    }

    if any_chunk_failed && success_count == 0 && all_failures_retryable {
        if let Some(err) = last_error {
            return Err(err);
        }
    }
    let _ = failure_reasons;

    let response_preview = match &last_reply {
        Some(reply) => pcommon::capture_json(&reply.capture),
        None => json!({}),
    };
    Ok(BatchOutcome {
        status_code: last_status,
        provider_ref: None,
        item_count: total,
        success_count,
        failed_count,
        failure_summary: Value::Array(failure_summary),
        request_preview: json!({
            "method": "POST",
            "endpoint": endpoint_preview,
            "event_count": total,
            "sample_events": sample_events,
        }),
        response_preview,
        target_updates: json!({}),
        new_credentials: None,
    })
}

pub async fn send_records(
    _client: &reqwest::Client,
    _batch: &RecordBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:record".to_string(),
    ))
}

pub async fn send_notification(
    _client: &reqwest::Client,
    _batch: &NotificationBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:notification".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(id: &str) -> UserIdentifiers {
        UserIdentifiers {
            user_id: id.to_string(),
            email: None,
            phone: None,
            external_id: None,
            attributes: json!({}),
        }
    }

    fn event(id: &str, props: Value) -> EventItem {
        EventItem {
            event_id: id.to_string(),
            event_name: "purchase".to_string(),
            occurred_at: chrono::Utc::now(),
            user: None,
            properties: props,
            event_source_url: None,
            ip_address: None,
            user_agent: None,
            extra: json!({}),
        }
    }

    #[test]
    fn client_id_format_and_determinism() {
        let u = user("usr_42");
        let props = json!({});
        let target = json!({});
        let a = ga4_client_id(Some(&u), "ev1", &props, &target);
        let b = ga4_client_id(Some(&u), "ev-other", &props, &target);
        assert_eq!(a, b);
        let other = ga4_client_id(Some(&user("usr_99")), "ev1", &props, &target);
        assert_ne!(a, other);
        let parts: Vec<&str> = a.split('.').collect();
        assert_eq!(parts.len(), 2);
        for part in parts {
            assert_eq!(part.len(), 9);
            assert!(part.chars().all(|c| c.is_ascii_digit()));
        }
        let anon = ga4_client_id(None, "ev1", &props, &target);
        assert_eq!(anon, ga4_client_id(None, "ev1", &props, &target));
        assert_ne!(anon, a);
    }

    #[test]
    fn client_id_property_priority() {
        let target = json!({"client_id_property": "cid"});
        let props = json!({"cid": "9.9", "client_id": "1.1"});
        assert_eq!(ga4_client_id(None, "ev1", &props, &target), "9.9");
        let props2 = json!({"client_id": "1.1"});
        assert_eq!(ga4_client_id(None, "ev1", &props2, &json!({})), "1.1");
    }

    #[test]
    fn params_strip_pii_and_ensure_engagement() {
        let ev = event(
            "ev1",
            json!({
                "email": "a@b.c",
                "phone": "123",
                "auth_token": "sekrit",
                "client_id": "1.2",
                "fbc": "fb.1",
                "event_id": "ev1",
                "__oe_secret": "x",
                "value": 5,
                "currency": "USD",
                "transaction_id": "tx-1"
            }),
        );
        let params = build_params(&ev, &json!({}));
        for banned in [
            "email",
            "phone",
            "auth_token",
            "client_id",
            "fbc",
            "event_id",
        ] {
            assert!(params.get(banned).is_none(), "banned key present: {banned}");
        }
        assert_eq!(params["value"], json!(5));
        assert_eq!(params["currency"], json!("USD"));
        assert_eq!(params["transaction_id"], json!("tx-1"));
        assert_eq!(params["engagement_time_msec"], json!(1));
    }

    #[test]
    fn params_param_mapping_skips_pii() {
        let ev = event(
            "ev1",
            json!({"email": "a@b.c", "plan": "pro", "transaction_id": "tx-9"}),
        );
        let target = json!({"param_mapping": {"email": "contact_email", "plan": "plan_tier"}});
        let params = build_params(&ev, &target);
        assert!(params.get("contact_email").is_none());
        assert_eq!(params["plan_tier"], json!("pro"));
        assert_eq!(params["transaction_id"], json!("tx-9"));
    }
}

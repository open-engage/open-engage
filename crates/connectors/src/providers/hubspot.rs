//! HubSpot CRM adapter: contact batch upsert (`POST /crm/{ver}/objects/contacts/batch/upsert`).
//!
//! Private-app bearer token from `credentials.access_token` (fallback
//! `credentials.api_key`). `record_sync` only; tests use a read-only
//! `GET .../contacts?limit=1` probe and never write contacts.
//! `field_mappings` direction is source→destination
//! (`{"first_name": "firstname"}`); response previews scrub the body to a
//! count summary so no contact values (PII) are ever persisted.

use std::time::Instant;

use serde_json::{json, Map, Value};

use super::common as pcommon;
use super::common::{
    AudienceBatch, BatchOutcome, EventBatch, NotificationBatch, ProviderError, RecordBatch,
    TestOutcome, UserIdentifiers,
};

fn non_empty_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn access_token(credentials: &Value) -> Result<String, ProviderError> {
    non_empty_str(credentials, "access_token")
        .or_else(|| non_empty_str(credentials, "api_key"))
        .ok_or_else(|| {
            ProviderError::Config(
                "hubspot private app token (access_token) is required".to_string(),
            )
        })
}

fn hub_base() -> String {
    pcommon::env_base_url("OPENENGAGE_HUBSPOT_BASE_URL", "https://api.hubapi.com")
}

fn is_valid_prop_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

fn api_version(conn_config: &Value) -> String {
    non_empty_str(conn_config, "api_version")
        .filter(|ver| ver.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
        .unwrap_or_else(|| "v3".to_string())
}

fn contacts_url(conn_config: &Value) -> String {
    format!(
        "{}/crm/{}/objects/contacts",
        hub_base(),
        api_version(conn_config)
    )
}

fn elapsed_ms(started: Instant) -> i64 {
    i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX)
}

fn parse_retry_after(reply: &pcommon::HttpReply) -> Option<u64> {
    reply
        .retry_after
        .as_deref()
        .and_then(|s| s.trim().parse::<u64>().ok())
}

/// Replace runs of non-space characters containing `@` (quote-delimited runs
/// keep quotes intact) with `[redacted-email]`.
fn mask_emails_in_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut run = String::new();
    let flush = |run: &mut String, out: &mut String| {
        if run.contains('@') {
            out.push_str("[redacted-email]");
        } else {
            out.push_str(run);
        }
        run.clear();
    };
    for ch in s.chars() {
        if ch.is_whitespace() || ch == '"' || ch == '\'' {
            flush(&mut run, &mut out);
            out.push(ch);
        } else {
            run.push(ch);
        }
    }
    flush(&mut run, &mut out);
    out
}

fn hubspot_error(reply: &pcommon::HttpReply, secrets: &[&str]) -> ProviderError {
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let status = Some(reply.status);
    let category = parsed
        .as_ref()
        .and_then(|v| v.get("category"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let first_error = parsed
        .as_ref()
        .and_then(|v| v.get("errors"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first());
    let first_code = first_error
        .and_then(|e| e.get("code"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let raw_message = parsed
        .as_ref()
        .and_then(|v| {
            v.get("message")
                .and_then(Value::as_str)
                .or_else(|| v.get("error").and_then(Value::as_str))
                .map(str::to_string)
        })
        .unwrap_or_else(|| reply.body.chars().take(300).collect());
    let mut message = mask_emails_in_text(&pcommon::redact_secrets(&raw_message, secrets));
    if !first_code.is_empty() && !message.contains(&first_code) {
        message = format!("{message} ({first_code})");
    }
    let message: String = message.chars().take(400).collect();

    if reply.status == 401 {
        return ProviderError::Permanent {
            status,
            reason: "auth_invalid".to_string(),
            message,
            auth_invalid: true,
        };
    }
    if reply.status == 403 || category == "FORBIDDEN" {
        return ProviderError::Permanent {
            status,
            reason: "missing_scope".to_string(),
            message: format!(
                "HubSpot permission denied (check crm.objects.contacts write scope): {message}"
            ),
            auth_invalid: false,
        };
    }
    if reply.status == 429 || category == "RATE_LIMITS" {
        return ProviderError::Retryable {
            status,
            message,
            retry_after_secs: parse_retry_after(reply),
        };
    }
    if reply.status == 408 || reply.status >= 500 {
        return ProviderError::Retryable {
            status,
            message,
            retry_after_secs: parse_retry_after(reply),
        };
    }
    if reply.status == 409 {
        return ProviderError::Permanent {
            status,
            reason: "conflict".to_string(),
            message,
            auth_invalid: false,
        };
    }
    ProviderError::Permanent {
        status,
        reason: "invalid_request".to_string(),
        message,
        auth_invalid: false,
    }
}

fn scalar_str(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => {
            if s.trim().is_empty() {
                None
            } else {
                Some(s.clone())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn attr_value(user: &UserIdentifiers, key: &str) -> Option<String> {
    match key {
        "email" => user
            .email
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| user.attributes.get("email").and_then(scalar_str)),
        "phone" => user
            .phone
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| user.attributes.get("phone").and_then(scalar_str)),
        "user_id" => {
            let trimmed = user.user_id.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        _ => user.attributes.get(key).and_then(scalar_str),
    }
}

fn contact_properties(target: &Value, user: &UserIdentifiers) -> Map<String, Value> {
    let mut properties = Map::new();
    if let Some(mappings) = target.get("field_mappings").and_then(Value::as_object) {
        for (from, to_value) in mappings {
            let Some(to) = to_value.as_str().map(str::trim) else {
                continue;
            };
            if !is_valid_prop_name(to) {
                continue;
            }
            if let Some(value) = attr_value(user, from) {
                properties.insert(to.to_string(), json!(value));
            }
        }
    }
    // Defaults never override a mapped value and never exceed 50 properties.
    if let Some(defaults) = target.get("default_properties").and_then(Value::as_object) {
        for (prop, value) in defaults {
            if !is_valid_prop_name(prop) || properties.len() >= 50 {
                continue;
            }
            let Some(text) = scalar_str(value) else {
                continue;
            };
            properties
                .entry(prop.clone())
                .or_insert_with(|| json!(text));
        }
    }
    properties
}

fn id_property(target: &Value) -> String {
    non_empty_str(target, "id_property")
        .filter(|prop| is_valid_prop_name(prop))
        .unwrap_or_else(|| "email".to_string())
}

fn scrubbed_response_preview(
    capture: &crate::ProviderResponseCapture,
    status: u16,
    results_count: usize,
    errors_count: usize,
) -> Value {
    let mut preview = pcommon::capture_json(capture);
    let summary = format!(
        "{{\"received_results\": {results_count}, \"errors\": {errors_count}, \"status\": {status}}}"
    );
    if let Some(obj) = preview.as_object_mut() {
        obj.insert("body".to_string(), Value::String(summary));
    }
    preview
}

async fn probe_contacts(
    client: &reqwest::Client,
    token: &str,
    conn_config: &Value,
) -> Result<(pcommon::HttpReply, Value), ProviderError> {
    let url = format!("{}?limit=1", contacts_url(conn_config));
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::GET,
            url,
            headers: vec![("Authorization".to_string(), format!("Bearer {token}"))],
            body: None,
            content_type: None,
        },
        &[token],
    )
    .await?;
    if reply.ok {
        let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
        Ok((reply, parsed))
    } else {
        Err(hubspot_error(&reply, &[token]))
    }
}

fn results_id(body: &Value) -> Option<String> {
    let first = body.get("results").and_then(Value::as_array)?.first()?;
    match first.get("id") {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

pub async fn test_connection(
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let token = access_token(credentials)?;
    let started = Instant::now();
    let (_reply, body) = probe_contacts(client, &token, conn_config).await?;
    let sampled = body
        .get("results")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail: format!(
            "HubSpot private app token valid ({sampled} contacts sampled) — HubSpot CRM contacts API reachable (portal OK)"
        ),
        provider_ref: results_id(&body),
        new_credentials: None,
    })
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let token = access_token(credentials)?;
    let prop = id_property(target);
    let started = Instant::now();
    probe_contacts(client, &token, conn_config).await?;
    let detail = if prop == "email" {
        format!("HubSpot token verified for contact upsert (idProperty: {prop}); dry run only")
    } else {
        format!(
            "HubSpot token verified for contact upsert (idProperty: {prop}); dry run only. Contact upsert by {prop} — custom unique property must exist in HubSpot"
        )
    };
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail,
        provider_ref: None,
        new_credentials: None,
    })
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
    _client: &reqwest::Client,
    _batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:event".to_string(),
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

type Buckets = Vec<(String, usize, bool)>;

fn add_bucket(buckets: &mut Buckets, reason: &str, count: usize, retriable: bool) {
    if count == 0 {
        return;
    }
    for (r, c, rt) in buckets.iter_mut() {
        if r == reason && *rt == retriable {
            *c += count;
            return;
        }
    }
    buckets.push((reason.to_string(), count, retriable));
}

fn buckets_to_summary(buckets: &Buckets) -> Value {
    Value::Array(
        buckets
            .iter()
            .map(|(reason, count, retriable)| {
                json!({"reason": reason, "count": count, "retriable": retriable})
            })
            .collect(),
    )
}

/// Tag a failed chunk item from the first HubSpot error entry (no raw
/// `context`/values are copied into stored summaries).
fn chunk_failure_tag(body: Option<&Value>) -> (&'static str, bool) {
    let first = body
        .and_then(|v| v.get("errors"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first());
    let category = body
        .and_then(|v| v.get("category"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let code = first
        .and_then(|e| e.get("code"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let message = first
        .and_then(|e| e.get("message"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let haystack = format!("{category} {code} {message}").to_lowercase();
    if category == "RATE_LIMITS"
        || haystack.contains("rate limiting")
        || haystack.contains("rate limit")
    {
        ("rate_limited", true)
    } else if haystack.contains("conflict") || haystack.contains("duplicate") {
        let retriable = haystack.contains("try again") || haystack.contains("rate");
        ("hubspot_conflict", retriable)
    } else {
        ("provider_rejected", false)
    }
}

pub async fn send_records(
    client: &reqwest::Client,
    batch: &RecordBatch,
) -> Result<BatchOutcome, ProviderError> {
    let token = access_token(&batch.credentials)?;
    let prop = id_property(&batch.target);
    let item_count = i32::try_from(batch.users.len()).unwrap_or(i32::MAX);

    let mut inputs: Vec<Value> = Vec::new();
    let mut skipped_missing_id: usize = 0;
    let mut sample_keys: Vec<String> = Vec::new();
    for user in &batch.users {
        let Some(id_val) = attr_value(user, &prop) else {
            skipped_missing_id += 1;
            continue;
        };
        let mut properties = contact_properties(&batch.target, user);
        if prop != "email" && !properties.contains_key(&prop) {
            properties.insert(prop.clone(), json!(id_val));
        }
        if inputs.is_empty() {
            sample_keys = properties.keys().cloned().collect();
            sample_keys.sort();
            sample_keys.truncate(20);
        }
        inputs.push(json!({
            "idProperty": prop,
            "id": id_val,
            "properties": Value::Object(properties),
        }));
    }

    if inputs.is_empty() {
        let mut buckets: Buckets = Vec::new();
        add_bucket(
            &mut buckets,
            "missing_id_property",
            skipped_missing_id,
            false,
        );
        let failed = i32::try_from(skipped_missing_id).unwrap_or(i32::MAX);
        return Ok(BatchOutcome {
            status_code: 200,
            provider_ref: None,
            item_count,
            success_count: 0,
            failed_count: failed,
            failure_summary: buckets_to_summary(&buckets),
            request_preview: json!({"note": "no contacts had id property"}),
            response_preview: json!({}),
            target_updates: json!({}),
            new_credentials: None,
        });
    }

    let total_inputs = inputs.len();
    let url = format!("{}/batch/upsert", contacts_url(&batch.conn_config));
    let chunks: Vec<&[Value]> = inputs.chunks(100).collect();
    let chunk_total = chunks.len();

    let mut buckets: Buckets = Vec::new();
    add_bucket(
        &mut buckets,
        "missing_id_property",
        skipped_missing_id,
        false,
    );
    let mut successes: usize = 0;
    let mut last_status: u16 = 200;
    let mut last_capture: Option<crate::ProviderResponseCapture> = None;
    let mut last_results: usize = 0;
    let mut last_errors: usize = 0;
    let mut provider_ref: Option<String> = None;
    let mut last_error: Option<ProviderError> = None;

    for chunk in chunks.into_iter() {
        let payload = json!({"inputs": chunk});
        let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
        let result = pcommon::execute_request(
            client,
            &pcommon::HttpRequestSpec {
                method: reqwest::Method::POST,
                url: url.clone(),
                headers: vec![("Authorization".to_string(), format!("Bearer {token}"))],
                body: Some(body),
                content_type: Some("application/json".to_string()),
            },
            &[&token],
        )
        .await;

        let reply = match result {
            Ok(reply) => reply,
            Err(e) => {
                if e.is_auth_invalid() {
                    return Err(e);
                }
                if chunk_total == 1 {
                    return Err(e);
                }
                let retriable = matches!(
                    e,
                    ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)
                );
                add_bucket(&mut buckets, "network_error", chunk.len(), retriable);
                last_error = Some(e);
                continue;
            }
        };

        if !reply.ok {
            let e = hubspot_error(&reply, &[&token]);
            if e.is_auth_invalid() {
                return Err(e);
            }
            if chunk_total == 1 {
                return Err(e);
            }
            let retriable = matches!(e, ProviderError::Retryable { .. });
            let reason = if retriable {
                "rate_limited"
            } else {
                "provider_rejected"
            };
            add_bucket(&mut buckets, reason, chunk.len(), retriable);
            last_status = reply.status;
            last_capture = Some(reply.capture.clone());
            last_results = 0;
            last_errors = chunk.len();
            last_error = Some(e);
            continue;
        }

        let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
        let results_len = parsed
            .as_ref()
            .and_then(|v| v.get("results"))
            .and_then(Value::as_array)
            .map(Vec::len);
        let errors_len = parsed
            .as_ref()
            .and_then(|v| v.get("errors"))
            .and_then(Value::as_array)
            .map(Vec::len)
            .unwrap_or(0);
        let success_in_chunk = results_len
            .map(|n| n.min(chunk.len()))
            .unwrap_or_else(|| chunk.len().saturating_sub(errors_len));
        let failed_in_chunk = chunk.len().saturating_sub(success_in_chunk);
        successes += success_in_chunk;
        if failed_in_chunk > 0 {
            let (reason, retriable) = chunk_failure_tag(parsed.as_ref());
            add_bucket(&mut buckets, reason, failed_in_chunk, retriable);
        }
        if let Some(correlation) = parsed
            .as_ref()
            .and_then(|v| v.get("correlationId"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            provider_ref = Some(correlation.to_string());
        }
        last_status = reply.status;
        last_capture = Some(reply.capture.clone());
        last_results = success_in_chunk;
        last_errors = failed_in_chunk;
    }

    if successes == 0 {
        if let Some(e) = last_error {
            return Err(e);
        }
    }

    let failed_total: usize = buckets.iter().map(|(_, count, _)| *count).sum();
    let failed_count = i32::try_from(failed_total).unwrap_or(i32::MAX);
    let success_count = (item_count - failed_count).max(0);
    let response_preview = match &last_capture {
        Some(capture) => scrubbed_response_preview(capture, last_status, last_results, last_errors),
        None => json!({}),
    };

    Ok(BatchOutcome {
        status_code: last_status,
        provider_ref,
        item_count,
        success_count,
        failed_count,
        failure_summary: buckets_to_summary(&buckets),
        request_preview: json!({
            "method": "POST",
            "endpoint": pcommon::safe_url_no_query(&url),
            "id_property": prop,
            "input_count": total_inputs,
            "sample_property_keys": sample_keys,
        }),
        response_preview,
        target_updates: json!({}),
        new_credentials: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProviderResponseCapture;

    fn test_user() -> UserIdentifiers {
        UserIdentifiers {
            user_id: "u1".to_string(),
            email: Some("ada@example.com".to_string()),
            phone: Some("+1 555 0100".to_string()),
            external_id: None,
            attributes: json!({
                "first_name": "Ada",
                "plan": "pro",
                "visits": 3,
                "nested": {"x": 1},
            }),
        }
    }

    fn reply(status: u16, body: &str) -> pcommon::HttpReply {
        pcommon::HttpReply {
            status,
            ok: (200..=299).contains(&status),
            body: body.to_string(),
            capture: ProviderResponseCapture {
                status_code: status,
                ..Default::default()
            },
            retry_after: None,
        }
    }

    #[test]
    fn contact_properties_maps_and_skips_missing() {
        let target = json!({
            "field_mappings": {
                "first_name": "firstname",
                "email": "email",
                "visits": "visit_count",
                "absent": "nope",
                "nested": "nested_prop",
                "plan": "bad prop!"
            },
            "default_properties": {"lifecyclestage": "lead", "firstname": "default-name"}
        });
        let user = test_user();
        let props = contact_properties(&target, &user);
        assert_eq!(props.get("firstname").and_then(Value::as_str), Some("Ada"));
        assert_eq!(
            props.get("email").and_then(Value::as_str),
            Some("ada@example.com")
        );
        assert_eq!(props.get("visit_count").and_then(Value::as_str), Some("3"));
        assert_eq!(
            props.get("lifecyclestage").and_then(Value::as_str),
            Some("lead")
        );
        assert!(!props.contains_key("nope"));
        assert!(!props.contains_key("nested_prop"));
        assert!(!props.contains_key("bad prop!"));
        assert_eq!(props.len(), 4);
    }

    #[test]
    fn mask_emails_redacts_tokens() {
        assert_eq!(
            mask_emails_in_text("failed for ada@example.com today"),
            "failed for [redacted-email] today"
        );
        assert_eq!(
            mask_emails_in_text("{\"email\":\"ada@example.com\"}"),
            "{\"email\":\"[redacted-email]\"}"
        );
        assert_eq!(
            mask_emails_in_text("no addresses here"),
            "no addresses here"
        );
    }

    #[test]
    fn error_mapping_403_scope_and_429_retry() {
        let forbidden = hubspot_error(
            &reply(
                403,
                "{\"status\":\"error\",\"message\":\"missing scope\",\"category\":\"FORBIDDEN\"}",
            ),
            &[],
        );
        assert!(!forbidden.is_auth_invalid());
        assert!(forbidden.safe_message().contains("crm.objects.contacts"));
        assert_eq!(forbidden.status_code(), Some(403));

        let mut rate = reply(
            429,
            "{\"status\":\"error\",\"message\":\"slow down\",\"category\":\"RATE_LIMITS\"}",
        );
        rate.retry_after = Some("12".to_string());
        let rate_limited = hubspot_error(&rate, &[]);
        assert!(matches!(rate_limited, ProviderError::Retryable { .. }));
        assert_eq!(rate_limited.retry_after_secs(), Some(12));

        let auth = hubspot_error(
            &reply(401, "{\"message\":\"bad token sekrit\"}"),
            &["sekrit"],
        );
        assert!(auth.is_auth_invalid());
        assert!(!auth.safe_message().contains("sekrit"));
    }

    #[test]
    fn api_version_validation_and_defaults() {
        assert_eq!(api_version(&json!({})), "v3");
        assert_eq!(api_version(&json!({"api_version": "2026-09"})), "2026-09");
        assert_eq!(api_version(&json!({"api_version": "v3/../x"})), "v3");
        assert_eq!(
            id_property(&json!({"id_property": "external_id"})),
            "external_id"
        );
        assert_eq!(id_property(&json!({})), "email");
    }
}

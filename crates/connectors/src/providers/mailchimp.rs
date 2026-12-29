//! Mailchimp Marketing API adapter: list member upsert/remove.
//!
//! Auth is HTTP Basic (`anystring:<api_key>`, base64) against
//! `https://{dc}.api.mailchimp.com`; `dc` comes from `server_prefix`
//! (target, then connection config) or the `-<dc>` suffix of the API key.
//! `target.merge_fields` direction is source→destination
//! (`{"first_name": "FNAME"}`); previews never carry raw emails or
//! subscriber hashes. `audience_sync` only.

use std::time::Instant;

use base64::Engine;
use serde_json::{json, Map, Value};

use super::common as pcommon;
use super::common::{
    AudienceBatch, AudienceOp, BatchOutcome, EventBatch, NotificationBatch, ProviderError,
    RecordBatch, TestOutcome, UserIdentifiers,
};

fn non_empty_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn api_key(credentials: &Value) -> Result<String, ProviderError> {
    non_empty_str(credentials, "api_key")
        .ok_or_else(|| ProviderError::Config("mailchimp api_key is required".to_string()))
}

fn is_valid_dc(dc: &str) -> bool {
    !dc.is_empty() && dc.len() <= 10 && dc.chars().all(|c| c.is_ascii_alphanumeric())
}

fn resolve_dc(prefix: Option<&str>, key: &str) -> Result<String, ProviderError> {
    if let Some(dc) = prefix.map(str::trim).filter(|s| !s.is_empty()) {
        if is_valid_dc(dc) {
            return Ok(dc.to_string());
        }
    }
    if let Some((_, suffix)) = key.rsplit_once('-') {
        let suffix = suffix.trim();
        if is_valid_dc(suffix) {
            return Ok(suffix.to_string());
        }
    }
    Err(ProviderError::Config(
        "could not determine Mailchimp datacenter from api_key (expected format key-us21) or server_prefix"
            .to_string(),
    ))
}

fn mc_base(dc: &str) -> String {
    pcommon::env_base_url(
        "OPENENGAGE_MAILCHIMP_BASE_URL",
        &format!("https://{dc}.api.mailchimp.com"),
    )
}

fn auth_header(key: &str) -> (String, String) {
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("anystring:{key}"));
    let header = format!("Basic {encoded}");
    (header, encoded)
}

fn is_valid_list_id(list_id: &str) -> bool {
    !list_id.is_empty() && list_id.chars().all(|c| c.is_ascii_alphanumeric())
}

fn list_id_from(target: &Value) -> Result<String, ProviderError> {
    let list_id = non_empty_str(target, "list_id").ok_or_else(|| {
        ProviderError::Config("Mailchimp list_id is required in flow target".to_string())
    })?;
    if !is_valid_list_id(&list_id) {
        return Err(ProviderError::Config(
            "invalid Mailchimp list_id".to_string(),
        ));
    }
    Ok(list_id)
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

fn mailchimp_error(reply: &pcommon::HttpReply, secrets: &[&str]) -> ProviderError {
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let title = parsed
        .as_ref()
        .and_then(|v| v.get("title"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let detail = parsed
        .as_ref()
        .and_then(|v| v.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let raw_message = match (title.is_empty(), detail.is_empty()) {
        (false, false) => format!("{title}: {detail}"),
        (false, true) => title.clone(),
        (true, false) => detail.clone(),
        (true, true) => reply.body.chars().take(300).collect(),
    };
    let message: String = mask_emails_in_text(&pcommon::redact_secrets(&raw_message, secrets))
        .chars()
        .take(300)
        .collect();
    let status = Some(reply.status);
    let combined_lower = format!("{title} {detail}").to_lowercase();
    let member_exists = combined_lower.contains("member exists");

    if reply.status == 401 {
        return ProviderError::Permanent {
            status,
            reason: "auth_invalid".to_string(),
            message,
            auth_invalid: true,
        };
    }
    if reply.status == 403 {
        return ProviderError::Permanent {
            status,
            reason: "forbidden".to_string(),
            message,
            auth_invalid: false,
        };
    }
    if reply.status == 429 || title.to_lowercase().contains("rate limit") {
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
    if reply.status == 409 || member_exists {
        return ProviderError::Permanent {
            status,
            reason: if member_exists {
                "member_exists".to_string()
            } else {
                "conflict".to_string()
            },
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

fn with_fields(raw_url: &str, fields: &str) -> String {
    match reqwest::Url::parse(raw_url) {
        Ok(mut url) => {
            url.query_pairs_mut().append_pair("fields", fields);
            url.to_string()
        }
        Err(_) => format!("{raw_url}?fields={fields}"),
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

fn source_value(user: &UserIdentifiers, key: &str) -> Option<String> {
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

fn user_email_normalized(user: &UserIdentifiers) -> Option<String> {
    let raw = user
        .email
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            user.attributes
                .get("email")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })?;
    let normalized = pcommon::normalize_email(&raw);
    if normalized.contains('@') {
        Some(normalized)
    } else {
        None
    }
}

fn subscriber_hash(email_normalized: &str) -> String {
    pcommon::md5_hex(pcommon::normalize_email(email_normalized).as_bytes()).to_lowercase()
}

fn removal_subscriber_hash(user: &UserIdentifiers) -> Option<String> {
    user.removal_hashes()
        .and_then(|hashes| hashes.get("mailchimp_md5"))
        .and_then(Value::as_str)
        .filter(|hash| !hash.is_empty())
        .map(str::to_string)
}

fn is_valid_tag(tag: &str) -> bool {
    !tag.is_empty() && tag.len() <= 10 && tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn build_merge_fields(target: &Value, user: &UserIdentifiers) -> Map<String, Value> {
    let mut fields = Map::new();
    let Some(mappings) = target.get("merge_fields").and_then(Value::as_object) else {
        return fields;
    };
    for (from_attr, tag_value) in mappings {
        let Some(tag) = tag_value.as_str().map(str::trim) else {
            continue;
        };
        if !is_valid_tag(tag) || tag.eq_ignore_ascii_case("email") {
            continue;
        }
        if let Some(value) = source_value(user, from_attr) {
            if !value.trim().is_empty() {
                fields.insert(tag.to_string(), json!(value));
            }
        }
    }
    fields
}

fn preview_endpoint(url: &str) -> String {
    let safe = pcommon::safe_url_no_query(url);
    match safe.rfind("/members/") {
        Some(idx) => format!("{}/members/[redacted-hash]", &safe[..idx]),
        None => safe,
    }
}

fn scrubbed_response_preview(
    capture: &crate::ProviderResponseCapture,
    status: u16,
    ok: bool,
) -> Value {
    let mut preview = pcommon::capture_json(capture);
    let summary = format!("{{\"last_status\": {status}, \"ok\": {ok}}}");
    if let Some(obj) = preview.as_object_mut() {
        obj.insert("body".to_string(), Value::String(summary));
    }
    preview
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

fn status_on_add(target: &Value) -> String {
    match non_empty_str(target, "status_on_add").as_deref() {
        Some("pending") => "pending".to_string(),
        _ => "subscribed".to_string(),
    }
}

pub async fn test_connection(
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let key = api_key(credentials)?;
    let dc = resolve_dc(non_empty_str(conn_config, "server_prefix").as_deref(), &key)?;
    let base = mc_base(&dc);
    let (header, encoded) = auth_header(&key);
    let url = with_fields(&format!("{base}/3.0/"), "account_name");
    let started = Instant::now();
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::GET,
            url,
            headers: vec![("Authorization".to_string(), header)],
            body: None,
            content_type: None,
        },
        &[&key, &encoded],
    )
    .await?;
    if !reply.ok {
        return Err(mailchimp_error(&reply, &[&key, &encoded]));
    }
    let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
    let account_name = non_empty_str(&parsed, "account_name");
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail: format!(
            "Connected to Mailchimp account {}",
            account_name.as_deref().unwrap_or("default")
        ),
        provider_ref: Some(format!("dc:{dc}")),
        new_credentials: None,
    })
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let list_id = list_id_from(target)?;
    let key = api_key(credentials)?;
    let prefix = non_empty_str(target, "server_prefix")
        .or_else(|| non_empty_str(conn_config, "server_prefix"));
    let dc = resolve_dc(prefix.as_deref(), &key)?;
    let base = mc_base(&dc);
    let (header, encoded) = auth_header(&key);
    let raw_url = format!("{base}/3.0/lists/{list_id}");
    let url = with_fields(&raw_url, "id,name");
    let started = Instant::now();
    let reply = pcommon::execute_request(
        client,
        &pcommon::HttpRequestSpec {
            method: reqwest::Method::GET,
            url,
            headers: vec![("Authorization".to_string(), header)],
            body: None,
            content_type: None,
        },
        &[&key, &encoded],
    )
    .await?;
    if !reply.ok {
        return Err(mailchimp_error(&reply, &[&key, &encoded]));
    }
    let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
    let name = non_empty_str(&parsed, "name");
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail: format!(
            "Mailchimp list verified: {}",
            name.as_deref().unwrap_or(list_id.as_str())
        ),
        provider_ref: Some(list_id),
        new_credentials: None,
    })
}

pub async fn send_events(
    _client: &reqwest::Client,
    _batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:event".to_string(),
    ))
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

pub async fn send_audience(
    client: &reqwest::Client,
    batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    let list_id = list_id_from(&batch.target)?;
    let key = api_key(&batch.credentials)?;
    let prefix = non_empty_str(&batch.target, "server_prefix")
        .or_else(|| non_empty_str(&batch.conn_config, "server_prefix"));
    let dc = resolve_dc(prefix.as_deref(), &key)?;
    let base = mc_base(&dc);
    let (header, encoded) = auth_header(&key);
    let secrets: Vec<&str> = vec![&key, &encoded];

    let is_remove = matches!(batch.op, AudienceOp::Remove);
    let unsubscribe_on_remove = batch
        .target
        .get("unsubscribe_on_remove")
        .and_then(Value::as_bool)
        != Some(false);
    let resubscribe_on_update = batch
        .target
        .get("resubscribe_on_update")
        .and_then(Value::as_bool)
        == Some(true);
    let new_status = status_on_add(&batch.target);
    let overall_method = if is_remove && !unsubscribe_on_remove {
        "DELETE"
    } else {
        "PUT"
    };

    let item_count = i32::try_from(batch.users.len()).unwrap_or(i32::MAX);
    let mut buckets: Buckets = Vec::new();
    let mut skipped_no_email: usize = 0;
    let mut successes: usize = 0;
    let mut attempted: usize = 0;
    let mut last_status: u16 = 200;
    let mut last_ok = false;
    let mut last_capture: Option<crate::ProviderResponseCapture> = None;
    let mut last_url = String::new();
    let mut last_error: Option<ProviderError> = None;

    for user in &batch.users {
        let prehashed = removal_subscriber_hash(user);
        if prehashed.is_some() && !is_remove {
            skipped_no_email += 1;
            continue;
        }
        let email_norm = if prehashed.is_some() {
            None
        } else {
            user_email_normalized(user)
        };
        let hash = match prehashed.or_else(|| email_norm.as_deref().map(subscriber_hash)) {
            Some(hash) => hash,
            None => {
                skipped_no_email += 1;
                continue;
            }
        };
        attempted += 1;
        let url = format!("{base}/3.0/lists/{list_id}/members/{hash}");
        last_url.clone_from(&url);

        let (method, body, content_type): (reqwest::Method, Option<Vec<u8>>, Option<String>) =
            match email_norm.as_deref() {
                None => (reqwest::Method::DELETE, None, None),
                Some(email_norm) if is_remove && unsubscribe_on_remove => {
                    let bytes = serde_json::to_vec(
                        &json!({"email_address": email_norm, "status": "unsubscribed"}),
                    )
                    .unwrap_or_else(|_| b"{}".to_vec());
                    (
                        reqwest::Method::PUT,
                        Some(bytes),
                        Some("application/json".to_string()),
                    )
                }
                Some(_) if is_remove => (reqwest::Method::DELETE, None, None),
                Some(email_norm) => {
                    let mut payload = Map::new();
                    payload.insert("email_address".to_string(), json!(email_norm));
                    payload.insert("status_if_new".to_string(), json!(new_status));
                    if resubscribe_on_update {
                        payload.insert("status".to_string(), json!(new_status));
                    }
                    let merge_fields = build_merge_fields(&batch.target, user);
                    if !merge_fields.is_empty() {
                        payload.insert("merge_fields".to_string(), Value::Object(merge_fields));
                    }
                    let bytes = serde_json::to_vec(&Value::Object(payload))
                        .unwrap_or_else(|_| b"{}".to_vec());
                    (
                        reqwest::Method::PUT,
                        Some(bytes),
                        Some("application/json".to_string()),
                    )
                }
            };

        let result = pcommon::execute_request(
            client,
            &pcommon::HttpRequestSpec {
                method,
                url,
                headers: vec![("Authorization".to_string(), header.clone())],
                body,
                content_type,
            },
            &secrets,
        )
        .await;

        let reply = match result {
            Ok(reply) => reply,
            Err(e) => {
                if e.is_auth_invalid() {
                    return Err(e);
                }
                let retriable = matches!(
                    e,
                    ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)
                );
                add_bucket(&mut buckets, "network_error", 1, retriable);
                last_error = Some(e);
                continue;
            }
        };

        last_status = reply.status;
        last_ok = reply.ok;
        last_capture = Some(reply.capture.clone());
        if reply.ok {
            successes += 1;
            continue;
        }
        let me = mailchimp_error(&reply, &secrets);
        if me.is_auth_invalid() {
            return Err(me);
        }
        let retriable = matches!(me, ProviderError::Retryable { .. });
        let reason = if retriable {
            let body_lower = reply.body.to_lowercase();
            if reply.status == 429 || body_lower.contains("rate limit") {
                "rate_limited"
            } else {
                "server_error"
            }
        } else {
            "rejected"
        };
        add_bucket(&mut buckets, reason, 1, retriable);
        last_error = Some(me);
    }

    add_bucket(&mut buckets, "missing_email", skipped_no_email, false);

    // All attempted calls failed retriably: surface Err for engine backoff.
    // (All-permanent rejections stay a BatchOutcome with failure buckets;
    // auth failures already returned above.)
    if successes == 0 && attempted > 0 {
        if let Some(err) = &last_error {
            if matches!(err, ProviderError::Retryable { .. }) {
                return Err(last_error.unwrap_or(ProviderError::Config(
                    "mailchimp request failed".to_string(),
                )));
            }
        }
    }

    let failed_total: usize = buckets.iter().map(|(_, count, _)| *count).sum();
    let failed_count = i32::try_from(failed_total).unwrap_or(i32::MAX);
    let success_count = (item_count - failed_count).max(0);

    let endpoint = if last_url.is_empty() {
        let fallback = format!("{base}/3.0/lists/{list_id}/members/[redacted-hash]");
        pcommon::safe_url_no_query(&fallback)
    } else {
        preview_endpoint(&last_url)
    };
    let response_preview = match &last_capture {
        Some(capture) => scrubbed_response_preview(capture, last_status, last_ok),
        None => json!({"status_code": last_status, "last_response_ok": last_ok}),
    };

    let preview_method = if is_remove
        && batch
            .users
            .iter()
            .any(|user| removal_subscriber_hash(user).is_some())
    {
        "DELETE"
    } else {
        overall_method
    };
    Ok(BatchOutcome {
        status_code: last_status,
        provider_ref: Some(format!("list:{list_id}")),
        item_count,
        success_count,
        failed_count,
        failure_summary: buckets_to_summary(&buckets),
        request_preview: json!({
            "method": preview_method,
            "endpoint": endpoint,
            "list_id": list_id,
            "processed_users": batch.users.len(),
            "skipped_no_email": skipped_no_email,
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
            email: Some("Ada@Example.com ".to_string()),
            phone: None,
            external_id: None,
            attributes: json!({"first_name": "Ada", "last_name": "Lovelace", "visits": 2}),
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
    fn dc_extraction_and_prefix_precedence() {
        assert_eq!(resolve_dc(None, "1234abcd-us21"), Ok("us21".to_string()));
        assert_eq!(
            resolve_dc(Some("eu3"), "1234abcd-us21"),
            Ok("eu3".to_string())
        );
        assert_eq!(resolve_dc(Some(""), "k-us9"), Ok("us9".to_string()));
        assert!(matches!(
            resolve_dc(None, "nodashhere"),
            Err(ProviderError::Config(_))
        ));
        assert!(matches!(
            resolve_dc(None, "key-toolongdatacenter"),
            Err(ProviderError::Config(_))
        ));
    }

    #[test]
    fn subscriber_hash_is_md5_of_normalized_email() {
        assert_eq!(
            subscriber_hash("Example@Example.com"),
            "23463b99b62a72f26ed677cc556c44e8"
        );
        assert_eq!(
            pcommon::md5_hex(b"example@example.com"),
            "23463b99b62a72f26ed677cc556c44e8"
        );
    }

    #[test]
    fn mask_emails_redacts_tokens() {
        assert_eq!(
            mask_emails_in_text("member ada@example.com rejected"),
            "member [redacted-email] rejected"
        );
        assert_eq!(
            mask_emails_in_text("{\"email_address\":\"ada@example.com\"}"),
            "{\"email_address\":\"[redacted-email]\"}"
        );
    }

    #[test]
    fn merge_fields_source_to_destination_and_email_tag_skipped() {
        let target = json!({
            "merge_fields": {
                "first_name": "FNAME",
                "last_name": "LNAME",
                "visits": "VISITS",
                "email": "EMAIL",
                "absent": "ABSENT",
                "first_name_extra": "TOOLONGTAGX"
            }
        });
        let user = test_user();
        let fields = build_merge_fields(&target, &user);
        assert_eq!(fields.get("FNAME").and_then(Value::as_str), Some("Ada"));
        assert_eq!(
            fields.get("LNAME").and_then(Value::as_str),
            Some("Lovelace")
        );
        assert_eq!(fields.get("VISITS").and_then(Value::as_str), Some("2"));
        assert!(!fields.contains_key("EMAIL"));
        assert!(!fields.contains_key("ABSENT"));
        assert!(!fields.contains_key("TOOLONGTAGX"));
        assert_eq!(fields.len(), 3);
    }

    #[test]
    fn mailchimp_error_mapping() {
        let auth = mailchimp_error(
            &reply(
                401,
                "{\"title\":\"API Key Invalid\",\"detail\":\"bad key sekrit\"}",
            ),
            &["sekrit"],
        );
        assert!(auth.is_auth_invalid());
        assert!(!auth.safe_message().contains("sekrit"));

        let mut rate = reply(
            429,
            "{\"title\":\"Too Many Requests\",\"detail\":\"rate limited for ada@example.com\"}",
        );
        rate.retry_after = Some("30".to_string());
        let limited = mailchimp_error(&rate, &[]);
        assert!(matches!(limited, ProviderError::Retryable { .. }));
        assert_eq!(limited.retry_after_secs(), Some(30));
        assert!(!limited.safe_message().contains("ada@example.com"));
        assert!(limited.safe_message().contains("[redacted-email]"));

        let exists = mailchimp_error(
            &reply(
                400,
                "{\"title\":\"Member Exists\",\"detail\":\"already subscribed\"}",
            ),
            &[],
        );
        assert!(matches!(
            &exists,
            ProviderError::Permanent { reason, auth_invalid: false, .. } if reason == "member_exists"
        ));
    }

    #[test]
    fn list_id_and_preview_masking() {
        assert!(is_valid_list_id("abc123"));
        assert!(!is_valid_list_id("../etc"));
        assert!(!is_valid_list_id(""));
        assert_eq!(
            preview_endpoint("https://us21.api.mailchimp.com/3.0/lists/abc/members/deadbeef"),
            "https://us21.api.mailchimp.com/3.0/lists/abc/members/[redacted-hash]"
        );
    }
}

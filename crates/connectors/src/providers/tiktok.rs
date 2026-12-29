//! TikTok for Business adapter: DMP Custom Audiences (file upload +
//! create/update) and Pixel Track Events API (one POST per event).
//! TikTok answers HTTP 200 with an envelope `{"code":0,...}` —
//! `code != 0` is an error even on HTTP 200 (see `tiktok_envelope_error`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use serde_json::{json, Map, Value};

use super::common::{
    self as pcommon, AudienceBatch, AudienceOp, BatchOutcome, EventBatch, EventItem, HttpReply,
    HttpRequestSpec, NotificationBatch, ProviderError, RecordBatch, TestOutcome, UserIdentifiers,
};

fn base_url() -> String {
    pcommon::env_base_url(
        "OPENENGAGE_TIKTOK_BASE_URL",
        "https://business-api.tiktok.com/open_api",
    )
}

fn latency_ms(start: Instant) -> i64 {
    i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX)
}

/// Non-empty trimmed string (or number rendered as string) for `key`, if any.
fn cfg_str(v: &Value, key: &str) -> Option<String> {
    match v.get(key) {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

fn json_id_str(v: &Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
        return None;
    }
    if let Some(u) = v.as_u64() {
        return Some(u.to_string());
    }
    v.as_i64().map(|n| n.to_string())
}

fn resolve_access_token(credentials: &Value) -> Result<String, ProviderError> {
    cfg_str(credentials, "access_token")
        .or_else(|| cfg_str(credentials, "token"))
        .ok_or_else(|| ProviderError::Config("tiktok access_token is required".to_string()))
}

fn resolve_advertiser_id(target: Option<&Value>, conn_config: &Value) -> Option<String> {
    if let Some(t) = target {
        if let Some(id) = cfg_str(t, "advertiser_id") {
            return Some(id);
        }
    }
    if let Some(id) = cfg_str(conn_config, "advertiser_id") {
        return Some(id);
    }
    conn_config
        .get("advertiser_ids")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(json_id_str)
}

fn safe_advertiser_id(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect()
}

fn parse_reply(reply: &HttpReply) -> Option<Value> {
    serde_json::from_str(&reply.body).ok()
}

fn envelope_code(parsed: &Value) -> Option<i64> {
    match parsed.get("code") {
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
        Some(Value::String(s)) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// `None` on success (HTTP 2xx + envelope `code == 0`); otherwise the
/// classified error. HTTP 200 with `code != 0` is still an error.
fn tiktok_envelope_error(reply: &HttpReply, access_token: &str) -> Option<ProviderError> {
    let secrets: [&str; 1] = [access_token];
    if !reply.ok {
        return Some(pcommon::classify_http_error(
            reply.status,
            reply.retry_after.as_deref(),
            &reply.body,
            &secrets,
        ));
    }
    let Some(parsed) = parse_reply(reply) else {
        return Some(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "invalid_response".to_string(),
            message: "unparseable provider response".to_string(),
            auth_invalid: false,
        });
    };
    let Some(code) = envelope_code(&parsed) else {
        return Some(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "invalid_response".to_string(),
            message: "unparseable provider response".to_string(),
            auth_invalid: false,
        });
    };
    if code == 0 {
        return None;
    }
    let raw_msg = parsed
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let redacted = pcommon::redact_secrets(raw_msg, &secrets);
    let msg: String = redacted.chars().take(400).collect();
    let lower = msg.to_lowercase();
    let is_auth_code = matches!(code, 40103 | 40105 | 40106 | 40107 | 40108);
    let is_auth_msg = lower.contains("access token")
        && (lower.contains("invalid")
            || lower.contains("expired")
            || lower.contains("unauthorized")
            || lower.contains("not exist"));
    if is_auth_code || is_auth_msg {
        return Some(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "auth_invalid".to_string(),
            message: format!("tiktok code {code}: {msg}"),
            auth_invalid: true,
        });
    }
    let is_rate_code = matches!(code, 40100 | 40002 | 40001);
    if is_rate_code || lower.contains("rate limit") || lower.contains("too many") {
        return Some(ProviderError::Retryable {
            status: Some(reply.status),
            message: format!("tiktok code {code}: {msg}"),
            retry_after_secs: reply
                .retry_after
                .as_deref()
                .and_then(|s| s.trim().parse::<u64>().ok()),
        });
    }
    if lower.contains("1,000") || lower.contains("1000") {
        return Some(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "audience_min_size".to_string(),
            message: format!("TikTok audience minimum is 1,000 users: {msg}"),
            auth_invalid: false,
        });
    }
    Some(ProviderError::Permanent {
        status: Some(reply.status),
        reason: "provider_error".to_string(),
        message: format!("tiktok code {code}: {msg}"),
        auth_invalid: false,
    })
}

fn advertiser_info_url(base: &str, advertiser_id: &str) -> Result<String, ProviderError> {
    let safe = safe_advertiser_id(advertiser_id);
    if safe.is_empty() {
        return Err(ProviderError::Config(
            "advertiser_id is required in connection settings (Step 1/2) to test TikTok"
                .to_string(),
        ));
    }
    let mut url = reqwest::Url::parse(&format!("{base}/v1.3/advertiser/info/"))
        .map_err(|_| ProviderError::Config("invalid tiktok base url".to_string()))?;
    url.query_pairs_mut()
        .append_pair("advertiser_ids", &format!("[\"{safe}\"]"));
    Ok(url.to_string())
}

/// GET advertiser/info; on envelope success returns the advertiser `name` if present.
async fn fetch_advertiser_name(
    client: &reqwest::Client,
    base: &str,
    access_token: &str,
    advertiser_id: &str,
) -> Result<Option<String>, ProviderError> {
    let url = advertiser_info_url(base, advertiser_id)?;
    let spec = HttpRequestSpec {
        method: reqwest::Method::GET,
        url,
        headers: vec![("Access-Token".to_string(), access_token.to_string())],
        body: None,
        content_type: None,
    };
    let reply = pcommon::execute_request(client, &spec, &[access_token]).await?;
    if let Some(err) = tiktok_envelope_error(&reply, access_token) {
        return Err(err);
    }
    let name = parse_reply(&reply)
        .and_then(|v| {
            v.get("data")
                .and_then(|d| d.get("list"))
                .and_then(Value::as_array)
                .and_then(|list| list.first())
                .and_then(|first| first.get("name"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .filter(|s| !s.trim().is_empty());
    Ok(name)
}

pub async fn test_connection(
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let start = Instant::now();
    let access_token = resolve_access_token(credentials)?;
    let Some(advertiser_id) = resolve_advertiser_id(None, conn_config) else {
        return Err(ProviderError::Config(
            "advertiser_id is required in connection settings (Step 1/2) to test TikTok"
                .to_string(),
        ));
    };
    let name = fetch_advertiser_name(client, &base_url(), &access_token, &advertiser_id).await?;
    let named = name.map(|n| format!(" ({n})")).unwrap_or_default();
    Ok(TestOutcome {
        ok: true,
        latency_ms: latency_ms(start),
        detail: format!("Advertiser {advertiser_id} accessible{named}"),
        provider_ref: Some(advertiser_id),
        new_credentials: None,
    })
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let start = Instant::now();
    let access_token = resolve_access_token(credentials)?;
    let Some(advertiser_id) = resolve_advertiser_id(Some(target), conn_config) else {
        return Err(ProviderError::Config(
            "advertiser_id is required for TikTok flows".to_string(),
        ));
    };
    let base = base_url();
    let audience_id =
        cfg_str(target, "audience_id").or_else(|| cfg_str(target, "custom_audience_id"));
    let audience_name = cfg_str(target, "audience_name");
    let pixel_code = cfg_str(target, "pixel_code").or_else(|| cfg_str(conn_config, "pixel_code"));

    if let Some(aud_id) = audience_id {
        let mut url = reqwest::Url::parse(&format!("{base}/v1.3/dmp/custom_audience/get/"))
            .map_err(|_| ProviderError::Config("invalid tiktok base url".to_string()))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("advertiser_id", &advertiser_id);
            pairs.append_pair("custom_audience_ids", &aud_id);
        }
        let spec = HttpRequestSpec {
            method: reqwest::Method::GET,
            url: url.to_string(),
            headers: vec![("Access-Token".to_string(), access_token.to_string())],
            body: None,
            content_type: None,
        };
        let reply = pcommon::execute_request(client, &spec, &[&access_token]).await?;
        if let Some(err) = tiktok_envelope_error(&reply, &access_token) {
            return Err(err);
        }
        let parsed = parse_reply(&reply);
        let first = parsed
            .as_ref()
            .and_then(|v| v.get("data"))
            .and_then(|d| d.get("list"))
            .and_then(Value::as_array)
            .and_then(|list| list.first())
            .cloned();
        let Some(first) = first else {
            return Err(ProviderError::Permanent {
                status: Some(reply.status),
                reason: "audience_not_found".to_string(),
                message: "Custom audience not found for this advertiser".to_string(),
                auth_invalid: false,
            });
        };
        let name = first
            .get("name")
            .and_then(Value::as_str)
            .or_else(|| first.get("audience_name").and_then(Value::as_str))
            .filter(|s| !s.trim().is_empty());
        let detail = match name {
            Some(n) => format!("Custom audience {aud_id} accessible ({n})"),
            None => format!("Custom audience {aud_id} accessible"),
        };
        return Ok(TestOutcome {
            ok: true,
            latency_ms: latency_ms(start),
            detail,
            provider_ref: Some(aud_id),
            new_credentials: None,
        });
    }

    let has_pixel = pixel_code.is_some();
    if audience_name.is_some() || !has_pixel {
        fetch_advertiser_name(client, &base, &access_token, &advertiser_id).await?;
        return Ok(TestOutcome {
            ok: true,
            latency_ms: latency_ms(start),
            detail: "Advertiser reachable — new TikTok Custom Audience will be created on first sync. TikTok requires 1,000+ users after updates".to_string(),
            provider_ref: Some(advertiser_id),
            new_credentials: None,
        });
    }

    match pixel_code {
        Some(pixel) => {
            fetch_advertiser_name(client, &base, &access_token, &advertiser_id).await?;
            Ok(TestOutcome {
                ok: true,
                latency_ms: latency_ms(start),
                detail: format!("TikTok token & advertiser verified for pixel {pixel}"),
                provider_ref: Some(pixel),
                new_credentials: None,
            })
        }
        None => Err(ProviderError::Config(
            "pixel_code is required for TikTok event_forward".to_string(),
        )),
    }
}

fn calculate_type_for(target: &Value) -> String {
    if let Some(ct) = cfg_str(target, "calculate_type") {
        if ct == "EMAIL_SHA256" || ct == "PHONE_SHA256" {
            return ct;
        }
    }
    let first = target
        .get("identifier_priority")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_str)
        .unwrap_or_default();
    if first == "phone" {
        "PHONE_SHA256".to_string()
    } else {
        "EMAIL_SHA256".to_string()
    }
}

/// Returns (unique sorted hashes, users with the identifier, users skipped).
fn build_hashes(
    users: &[UserIdentifiers],
    calculate_type: &str,
) -> (BTreeSet<String>, usize, usize) {
    let mut hashes: BTreeSet<String> = BTreeSet::new();
    let mut submitted: usize = 0;
    for user in users {
        if let Some(removal_hashes) = user.removal_hashes() {
            let key = if calculate_type == "PHONE_SHA256" {
                "phone_sha256"
            } else {
                "email_sha256"
            };
            if let Some(hash) = removal_hashes
                .get(key)
                .and_then(Value::as_str)
                .filter(|hash| !hash.is_empty())
            {
                hashes.insert(hash.to_string());
                submitted += 1;
            }
            continue;
        }
        let hash = if calculate_type == "PHONE_SHA256" {
            user.phone
                .as_deref()
                .map(pcommon::normalize_phone_digits)
                .filter(|d| !d.is_empty())
                .map(|d| pcommon::sha256_hex(&d))
        } else {
            user.email
                .as_deref()
                .filter(|e| !e.trim().is_empty())
                .map(|e| pcommon::sha256_hex(&pcommon::normalize_email(e)))
        };
        if let Some(h) = hash {
            hashes.insert(h);
            submitted += 1;
        }
    }
    let skipped = users.len().saturating_sub(submitted);
    (hashes, submitted, skipped)
}

fn extract_file_path(data: &Value) -> Option<String> {
    let from_obj = |obj: &Value| -> Option<String> {
        obj.get("file_path")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                obj.get("filePath")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            })
            .map(str::to_string)
    };
    from_obj(data).or_else(|| {
        data.as_array()
            .and_then(|arr| arr.first())
            .and_then(from_obj)
    })
}

fn extract_created_audience_id(data: &Value) -> Option<String> {
    let from_obj = |obj: &Value| -> Option<String> {
        obj.get("audience_id")
            .and_then(json_id_str)
            .or_else(|| obj.get("custom_audience_id").and_then(json_id_str))
    };
    from_obj(data).or_else(|| {
        data.as_array()
            .and_then(|arr| arr.first())
            .and_then(from_obj)
    })
}

pub async fn send_audience(
    client: &reqwest::Client,
    batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    let target = &batch.target;
    let conn_config = &batch.conn_config;
    let access_token = resolve_access_token(&batch.credentials)?;
    let Some(advertiser_id) = resolve_advertiser_id(Some(target), conn_config) else {
        return Err(ProviderError::Config(
            "advertiser_id is required for TikTok flows".to_string(),
        ));
    };
    let calculate_type = calculate_type_for(target);
    let (hashes, submitted, skipped) = build_hashes(&batch.users, &calculate_type);
    let item_count = i32::try_from(batch.users.len()).unwrap_or(i32::MAX);

    if hashes.is_empty() {
        return Ok(BatchOutcome {
            status_code: 200,
            provider_ref: None,
            item_count,
            success_count: 0,
            failed_count: 0,
            failure_summary: json!([
                {"reason": "no_matching_identifier", "count": skipped, "retriable": false}
            ]),
            request_preview: json!({"provider": "tiktok", "note": "no users with required identifier"}),
            response_preview: json!({}),
            target_updates: json!({}),
            new_credentials: None,
        });
    }

    let mut content: String = hashes.iter().cloned().collect::<Vec<_>>().join("\n");
    content.push('\n');
    let file_bytes: Vec<u8> = content.into_bytes();
    let file_name = format!("oe_audience_{}.txt", batch.batch_seq.max(1));
    let file_signature = pcommon::md5_hex(&file_bytes);
    let boundary = format!(
        "----OpenEngageBoundary{:x}",
        chrono::Utc::now().timestamp_millis().unsigned_abs()
    );
    let (multipart_ct, multipart_body) = pcommon::multipart_file_body(
        &boundary,
        &[
            ("advertiser_id", advertiser_id.as_str()),
            ("calculate_type", calculate_type.as_str()),
            ("file_name", file_name.as_str()),
            ("file_signature", file_signature.as_str()),
        ],
        "file",
        file_name.as_str(),
        &file_bytes,
    );

    let base = base_url();
    let upload_url = format!("{base}/v1.3/dmp/custom_audience/file/upload/");
    let upload_spec = HttpRequestSpec {
        method: reqwest::Method::POST,
        url: upload_url,
        headers: vec![("Access-Token".to_string(), access_token.to_string())],
        body: Some(multipart_body),
        content_type: Some(multipart_ct),
    };
    let upload_reply = pcommon::execute_request(client, &upload_spec, &[&access_token]).await?;
    if let Some(err) = tiktok_envelope_error(&upload_reply, &access_token) {
        return Err(err);
    }
    let upload_parsed = parse_reply(&upload_reply);
    let file_path = upload_parsed
        .as_ref()
        .and_then(|v| v.get("data"))
        .and_then(extract_file_path);
    let Some(file_path) = file_path else {
        return Err(ProviderError::Permanent {
            status: Some(upload_reply.status),
            reason: "upload_failed".to_string(),
            message: "TikTok file upload returned no file_path".to_string(),
            auth_invalid: false,
        });
    };

    let audience_id =
        cfg_str(target, "audience_id").or_else(|| cfg_str(target, "custom_audience_id"));
    let (last_reply, last_url, action_label, target_updates, provider_ref) = match audience_id {
        Some(aud_id) => {
            let action = match batch.op {
                AudienceOp::Add => "APPEND",
                AudienceOp::Remove => "REMOVE",
                AudienceOp::Replace => "REPLACE",
            };
            let url = format!("{base}/v1.3/dmp/custom_audience/update/");
            let body = json!({
                "advertiser_id": advertiser_id,
                "custom_audience_id": aud_id,
                "file_paths": [file_path],
                "action": action,
            });
            let spec = HttpRequestSpec {
                method: reqwest::Method::POST,
                url: url.clone(),
                headers: vec![
                    ("Access-Token".to_string(), access_token.to_string()),
                    ("Content-Type".to_string(), "application/json".to_string()),
                ],
                body: Some(serde_json::to_vec(&body).unwrap_or_default()),
                content_type: None,
            };
            let reply = pcommon::execute_request(client, &spec, &[&access_token]).await?;
            if let Some(err) = tiktok_envelope_error(&reply, &access_token) {
                return Err(err);
            }
            let pref = format!("file:{file_path}");
            (reply, url, action.to_string(), json!({}), Some(pref))
        }
        None => {
            let name = match cfg_str(target, "audience_name") {
                Some(n) => n.chars().take(128).collect::<String>(),
                None => {
                    let short: String = pcommon::sha256_hex(&String::from_utf8_lossy(&file_bytes))
                        .chars()
                        .take(8)
                        .collect();
                    format!("OE Audience {short}")
                }
            };
            let url = format!("{base}/v1.3/dmp/custom_audience/create/");
            let body = json!({
                "advertiser_id": advertiser_id,
                "custom_audience_name": name,
                "calculate_type": calculate_type,
                "file_paths": [file_path],
            });
            let spec = HttpRequestSpec {
                method: reqwest::Method::POST,
                url: url.clone(),
                headers: vec![
                    ("Access-Token".to_string(), access_token.to_string()),
                    ("Content-Type".to_string(), "application/json".to_string()),
                ],
                body: Some(serde_json::to_vec(&body).unwrap_or_default()),
                content_type: None,
            };
            let reply = pcommon::execute_request(client, &spec, &[&access_token]).await?;
            if let Some(err) = tiktok_envelope_error(&reply, &access_token) {
                return Err(err);
            }
            let created = parse_reply(&reply)
                .and_then(|v| v.get("data").and_then(extract_created_audience_id));
            let Some(created_id) = created else {
                return Err(ProviderError::Permanent {
                    status: Some(reply.status),
                    reason: "create_failed".to_string(),
                    message: "TikTok create returned no audience_id".to_string(),
                    auth_invalid: false,
                });
            };
            let pref = format!("aud:{created_id}");
            (
                reply,
                url,
                "CREATE".to_string(),
                json!({"audience_id": created_id}),
                Some(pref),
            )
        }
    };

    let sample_hashes: Vec<String> = hashes
        .iter()
        .take(2)
        .map(|h| {
            let prefix: String = h.chars().take(16).collect();
            format!("{prefix}…")
        })
        .collect();
    let success_count = i32::try_from(submitted).unwrap_or(i32::MAX);
    let failed_count = i32::try_from(skipped).unwrap_or(i32::MAX);
    let failure_summary = if skipped > 0 {
        json!([{"reason": "missing_identifier", "count": failed_count, "retriable": false}])
    } else {
        json!([])
    };

    Ok(BatchOutcome {
        status_code: last_reply.status,
        provider_ref,
        item_count,
        success_count,
        failed_count,
        failure_summary,
        request_preview: json!({
            "endpoint": pcommon::safe_url_no_query(&last_url),
            "calculate_type": calculate_type,
            "action": action_label,
            "hash_count": hashes.len(),
            "file_signature_md5": file_signature,
            "sample_hashes": sample_hashes,
        }),
        response_preview: pcommon::capture_json(&last_reply.capture),
        target_updates,
        new_credentials: None,
    })
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_lowercase();
    lower.contains("email")
        || lower.contains("phone")
        || lower.contains("password")
        || lower.contains("token")
        || lower.contains("secret")
}

fn prop_str(ev: &EventItem, key: &str) -> Option<String> {
    ev.properties
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .or_else(|| {
            ev.extra
                .get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
        })
}

fn build_event_body(ev: &EventItem, pixel_code: &str, target: &Value) -> Value {
    let mut user_obj = Map::new();
    if let Some(user) = &ev.user {
        if let Some(email) = user.email.as_deref().filter(|e| !e.trim().is_empty()) {
            user_obj.insert(
                "email".to_string(),
                Value::String(pcommon::sha256_hex(&pcommon::normalize_email(email))),
            );
        }
        if let Some(phone) = user
            .phone
            .as_deref()
            .map(pcommon::normalize_phone_digits)
            .filter(|d| !d.is_empty())
        {
            user_obj.insert(
                "phone_number".to_string(),
                Value::String(pcommon::sha256_hex(&phone)),
            );
        }
        if let Some(ext) = user.external_id.as_deref().filter(|e| !e.trim().is_empty()) {
            user_obj.insert(
                "external_id".to_string(),
                Value::String(pcommon::sha256_hex(ext.trim())),
            );
        }
    }
    if let Some(ttp) = prop_str(ev, "ttp") {
        user_obj.insert("ttp".to_string(), Value::String(ttp));
    }

    let mut props = Map::new();
    if let Some(mapping) = target.get("param_mapping").and_then(Value::as_object) {
        for (from, to) in mapping {
            let Some(to_str) = to.as_str().filter(|s| !s.trim().is_empty()) else {
                continue;
            };
            if is_sensitive_key(from) || is_sensitive_key(to_str) {
                continue;
            }
            if let Some(v @ (Value::String(_) | Value::Number(_) | Value::Bool(_))) =
                ev.properties.get(from)
            {
                props.insert(to_str.to_string(), v.clone());
            }
        }
    }
    if !props.contains_key("value") {
        match ev.properties.get("value") {
            Some(Value::Number(n)) => {
                props.insert("value".to_string(), Value::Number(n.clone()));
            }
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if let Ok(parsed) = trimmed.parse::<f64>() {
                    if let Some(num) = serde_json::Number::from_f64(parsed) {
                        props.insert("value".to_string(), Value::Number(num));
                    }
                } else if !trimmed.is_empty() {
                    props.insert("value".to_string(), Value::String(s.clone()));
                }
            }
            _ => {}
        }
    }
    if !props.contains_key("currency") {
        if let Some(currency) = ev
            .properties
            .get("currency")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            props.insert("currency".to_string(), Value::String(currency.to_string()));
        }
    }

    let mut body = Map::new();
    body.insert(
        "pixel_code".to_string(),
        Value::String(pixel_code.to_string()),
    );
    body.insert("event".to_string(), Value::String(ev.event_name.clone()));
    body.insert("event_id".to_string(), Value::String(ev.event_id.clone()));
    body.insert(
        "timestamp".to_string(),
        Value::String(ev.occurred_at.to_rfc3339()),
    );
    if !user_obj.is_empty() {
        let mut context = Map::new();
        context.insert("user".to_string(), Value::Object(user_obj));
        body.insert("context".to_string(), Value::Object(context));
    }
    if !props.is_empty() {
        body.insert("properties".to_string(), Value::Object(props));
    }
    Value::Object(body)
}

/// Short stable `(reason_tag, retriable)` for `failure_summary` buckets.
fn failure_tag(err: &ProviderError) -> (String, bool) {
    match err {
        ProviderError::Retryable { message, .. } => {
            let lower = message.to_lowercase();
            if lower.contains("rate limit") || lower.contains("too many") {
                ("rate_limited".to_string(), true)
            } else {
                ("retryable_error".to_string(), true)
            }
        }
        ProviderError::Permanent { reason, .. } => {
            if reason.trim().is_empty() {
                ("provider_error".to_string(), false)
            } else {
                (reason.clone(), false)
            }
        }
        ProviderError::Config(_) => ("config_error".to_string(), false),
        ProviderError::Ambiguous(_) => ("ambiguous_error".to_string(), true),
    }
}

pub async fn send_events(
    client: &reqwest::Client,
    batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    let target = &batch.target;
    let conn_config = &batch.conn_config;
    let access_token = resolve_access_token(&batch.credentials)?;
    let Some(pixel_code) =
        cfg_str(target, "pixel_code").or_else(|| cfg_str(conn_config, "pixel_code"))
    else {
        return Err(ProviderError::Config(
            "pixel_code is required for TikTok event_forward".to_string(),
        ));
    };

    let base = base_url();
    let url = format!("{base}/v1.3/pixel/track/");
    let mut buckets: BTreeMap<(String, bool), i64> = BTreeMap::new();
    let mut success_count: i64 = 0;
    let mut failed_count: i64 = 0;
    let mut last_status: u16 = 0;
    let mut last_url = url.clone();
    let mut last_reply: Option<HttpReply> = None;
    let mut first_body: Option<Value> = None;
    let mut first_request_id: Option<String> = None;

    for ev in &batch.events {
        let body = build_event_body(ev, &pixel_code, target);
        if first_body.is_none() {
            first_body = Some(body.clone());
        }
        let spec = HttpRequestSpec {
            method: reqwest::Method::POST,
            url: url.clone(),
            headers: vec![
                ("Access-Token".to_string(), access_token.to_string()),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            body: Some(serde_json::to_vec(&body).unwrap_or_default()),
            content_type: None,
        };
        last_url = url.clone();
        match pcommon::execute_request(client, &spec, &[&access_token]).await {
            Ok(reply) => {
                last_status = reply.status;
                if let Some(err) = tiktok_envelope_error(&reply, &access_token) {
                    if err.is_auth_invalid() {
                        return Err(err);
                    }
                    let tag = failure_tag(&err);
                    *buckets.entry(tag).or_insert(0) += 1;
                    failed_count += 1;
                } else {
                    success_count += 1;
                    if first_request_id.is_none() {
                        first_request_id = parse_reply(&reply)
                            .and_then(|v| {
                                v.get("request_id")
                                    .and_then(Value::as_str)
                                    .map(str::to_string)
                            })
                            .filter(|s| !s.trim().is_empty());
                    }
                }
                last_reply = Some(reply);
            }
            Err(err) => {
                if err.is_auth_invalid() {
                    return Err(err);
                }
                if let Some(s) = err.status_code() {
                    last_status = s;
                }
                let tag = failure_tag(&err);
                *buckets.entry(tag).or_insert(0) += 1;
                failed_count += 1;
            }
        }
    }

    let failure_summary = Value::Array(
        buckets
            .into_iter()
            .map(|((reason, retriable), count)| {
                json!({"reason": reason, "count": count, "retriable": retriable})
            })
            .collect(),
    );
    let item_count = i32::try_from(batch.events.len()).unwrap_or(i32::MAX);
    let status_code = if last_status == 0 { 200 } else { last_status };
    let response_preview = match &last_reply {
        Some(reply) => pcommon::capture_json(&reply.capture),
        None => json!({}),
    };

    Ok(BatchOutcome {
        status_code,
        provider_ref: first_request_id,
        item_count,
        success_count: i32::try_from(success_count).unwrap_or(i32::MAX),
        failed_count: i32::try_from(failed_count).unwrap_or(i32::MAX),
        failure_summary,
        request_preview: json!({
            "endpoint": pcommon::safe_url_no_query(&last_url),
            "event_count": batch.events.len(),
            "sample_event": first_body.unwrap_or_else(|| json!({})),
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
        "unsupported_capability:record_sync".to_string(),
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
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::ProviderResponseCapture;

    fn reply_with(status: u16, body: &str, ok: bool) -> HttpReply {
        HttpReply {
            status,
            ok,
            body: body.to_string(),
            capture: ProviderResponseCapture {
                status_code: status,
                headers: Default::default(),
                body: body.to_string(),
                truncated: false,
            },
            retry_after: None,
        }
    }

    fn user(email: Option<&str>, phone: Option<&str>) -> UserIdentifiers {
        UserIdentifiers {
            user_id: "u1".to_string(),
            email: email.map(str::to_string),
            phone: phone.map(str::to_string),
            external_id: None,
            attributes: Value::Null,
        }
    }

    #[test]
    fn envelope_auth_code_is_auth_invalid() {
        let reply = reply_with(200, "{\"code\":40105,\"message\":\"token invalid\"}", true);
        let err = tiktok_envelope_error(&reply, "tok12345").unwrap();
        assert!(err.is_auth_invalid());
        assert_eq!(err.status_code(), Some(200));
    }

    #[test]
    fn envelope_rate_limit_code_is_retryable() {
        let reply = reply_with(200, "{\"code\":40100,\"message\":\"slow down\"}", true);
        let err = tiktok_envelope_error(&reply, "tok12345").unwrap();
        assert_eq!(err.status_code(), Some(200));
        assert_eq!(err.retry_after_secs(), None);
        match err {
            ProviderError::Retryable { .. } => {}
            other => panic!("expected retryable, got {other:?}"),
        }
    }

    #[test]
    fn envelope_min_size_is_audience_min_size() {
        let reply = reply_with(
            200,
            "{\"code\":40000,\"message\":\"audience size must be at least 1,000\"}",
            true,
        );
        let err = tiktok_envelope_error(&reply, "tok12345").unwrap();
        match err {
            ProviderError::Permanent { reason, .. } => {
                assert_eq!(reason, "audience_min_size");
            }
            other => panic!("expected permanent, got {other:?}"),
        }
    }

    #[test]
    fn envelope_success_code_zero_is_none() {
        let reply = reply_with(200, "{\"code\":0,\"message\":\"OK\",\"data\":{}}", true);
        assert!(tiktok_envelope_error(&reply, "tok12345").is_none());
    }

    #[test]
    fn envelope_unparseable_body_is_invalid_response() {
        let reply = reply_with(200, "not json", true);
        let err = tiktok_envelope_error(&reply, "tok12345").unwrap();
        match err {
            ProviderError::Permanent { reason, .. } => {
                assert_eq!(reason, "invalid_response");
            }
            other => panic!("expected permanent, got {other:?}"),
        }
    }

    #[test]
    fn hash_building_dedupes_and_skips_missing() {
        let users = vec![
            user(Some(" A@Example.com "), None),
            user(Some("a@example.com"), None),
            user(None, None),
        ];
        let (hashes, submitted, skipped) = build_hashes(&users, "EMAIL_SHA256");
        assert_eq!(submitted, 2);
        assert_eq!(skipped, 1);
        assert_eq!(hashes.len(), 1);
        let expected = pcommon::sha256_hex("a@example.com");
        assert!(hashes.contains(&expected));
    }

    #[test]
    fn phone_hash_building_uses_digits() {
        let users = vec![user(None, Some("+44 20 7946 0018"))];
        let (hashes, submitted, skipped) = build_hashes(&users, "PHONE_SHA256");
        assert_eq!(submitted, 1);
        assert_eq!(skipped, 0);
        let expected = pcommon::sha256_hex("442079460018");
        assert!(hashes.contains(&expected));
    }

    #[test]
    fn calculate_type_prefers_phone_priority() {
        let target = json!({"identifier_priority": ["phone", "email"]});
        assert_eq!(calculate_type_for(&target), "PHONE_SHA256");
        let target = json!({"calculate_type": "EMAIL_SHA256", "identifier_priority": ["phone"]});
        assert_eq!(calculate_type_for(&target), "EMAIL_SHA256");
    }

    #[test]
    fn event_body_hashes_user_and_maps_props() {
        let ev = EventItem {
            event_id: "evt-1".to_string(),
            event_name: "Purchase".to_string(),
            occurred_at: chrono::Utc::now(),
            user: Some(UserIdentifiers {
                user_id: "u1".to_string(),
                email: Some("A@Example.com".to_string()),
                phone: Some("+1 555 0100".to_string()),
                external_id: Some("ext-9".to_string()),
                attributes: Value::Null,
            }),
            properties: json!({"order_total": 42, "email": "leak@example.com", "currency": "USD"}),
            event_source_url: None,
            ip_address: None,
            user_agent: None,
            extra: json!({"ttp": "cookie-ttp"}),
        };
        let target = json!({"param_mapping": {"order_total": "value", "email": "email"}});
        let body = build_event_body(&ev, "PIXEL1", &target);
        assert_eq!(body["pixel_code"], "PIXEL1");
        assert_eq!(body["event"], "Purchase");
        let user_obj = &body["context"]["user"];
        assert_eq!(user_obj["email"], pcommon::sha256_hex("a@example.com"));
        assert_eq!(user_obj["ttp"], "cookie-ttp");
        assert_eq!(body["properties"]["value"], 42);
        assert_eq!(body["properties"]["currency"], "USD");
        assert!(body["properties"].get("email").is_none());
    }
}

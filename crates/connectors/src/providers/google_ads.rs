//! Google Ads Customer Match adapter via Offline User Data Jobs.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use super::common::{
    self, AudienceBatch, AudienceOp, BatchOutcome, EventBatch, HttpReply, HttpRequestSpec,
    NotificationBatch, ProviderError, RecordBatch, TestOutcome, UserIdentifiers,
};
use super::oauth;

fn base_url() -> String {
    common::env_base_url(
        "OPENENGAGE_GOOGLE_ADS_BASE_URL",
        "https://googleads.googleapis.com/v26",
    )
}

fn get_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn clean_customer_id(raw: &str) -> String {
    raw.chars().filter(|c| c.is_ascii_digit()).collect()
}

fn resolve_customer_id(target: &Value, conn_config: &Value) -> Result<String, ProviderError> {
    let raw = get_str(target, "customer_id")
        .or_else(|| get_str(conn_config, "customer_id"))
        .unwrap_or_default();
    let cleaned = clean_customer_id(&raw);
    if cleaned.is_empty() {
        return Err(ProviderError::Config(
            "customer_id is required for Google Ads Customer Match (set on connection or flow target)"
                .to_string(),
        ));
    }
    Ok(cleaned)
}

fn optional_customer_id(conn_config: &Value) -> String {
    get_str(conn_config, "customer_id")
        .map(|s| clean_customer_id(&s))
        .unwrap_or_default()
}

fn resolve_login_customer_id(conn_config: &Value, target: Option<&Value>) -> String {
    let raw = get_str(conn_config, "login_customer_id")
        .or_else(|| target.and_then(|t| get_str(t, "login_customer_id")))
        .unwrap_or_default();
    clean_customer_id(&raw)
}

fn resolve_developer_token(credentials: &Value) -> Result<String, ProviderError> {
    if let Some(token) = get_str(credentials, "developer_token") {
        return Ok(token);
    }
    if let Ok(token) = std::env::var("OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN") {
        let trimmed = token.trim().to_string();
        if !trimmed.is_empty() {
            return Ok(trimmed);
        }
    }
    Err(ProviderError::Config(
        "Google Ads developer token missing — set OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN or provide developer_token"
            .to_string(),
    ))
}

fn google_headers(
    access_token: &str,
    developer_token: &str,
    login_customer_id: &str,
    include_content_type: bool,
) -> Vec<(String, String)> {
    let mut headers = vec![
        (
            "Authorization".to_string(),
            format!("Bearer {access_token}"),
        ),
        ("developer-token".to_string(), developer_token.to_string()),
    ];
    if !login_customer_id.is_empty() {
        headers.push((
            "login-customer-id".to_string(),
            login_customer_id.to_string(),
        ));
    }
    if include_content_type {
        headers.push(("Content-Type".to_string(), "application/json".to_string()));
    }
    headers
}

fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn find_string_by_key(v: &Value, key: &str) -> Option<String> {
    match v {
        Value::Object(map) => {
            if let Some(found) = map.get(key).and_then(Value::as_str) {
                return Some(found.to_string());
            }
            for value in map.values() {
                if let Some(found) = find_string_by_key(value, key) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(items) => {
            for item in items {
                if let Some(found) = find_string_by_key(item, key) {
                    return Some(found);
                }
            }
            None
        }
        _ => None,
    }
}

fn first_detail_hint(details: &Value) -> Option<String> {
    match details {
        Value::Array(items) => {
            for item in items {
                if let Some(hint) = first_detail_hint(item) {
                    return Some(hint);
                }
            }
            None
        }
        Value::Object(map) => {
            if let Some(reason) = map.get("reason").and_then(Value::as_str) {
                if !reason.is_empty() {
                    return Some(reason.to_string());
                }
            }
            match map.get("errorCode") {
                Some(Value::String(s)) => {
                    if !s.is_empty() {
                        return Some(s.clone());
                    }
                }
                Some(Value::Number(n)) => return Some(n.to_string()),
                Some(Value::Object(code_map)) => {
                    for value in code_map.values() {
                        match value {
                            Value::String(s) => {
                                if !s.is_empty() {
                                    return Some(s.clone());
                                }
                            }
                            Value::Number(n) => return Some(n.to_string()),
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
            for value in map.values() {
                if let Some(hint) = first_detail_hint(value) {
                    return Some(hint);
                }
            }
            None
        }
        _ => None,
    }
}

fn parse_duration_secs(raw: &str) -> Option<u64> {
    let digits: String = raw
        .trim()
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse::<u64>().ok()
    }
}

fn retry_after_secs(reply: &HttpReply, parsed: Option<&Value>) -> Option<u64> {
    if let Some(raw) = &reply.retry_after {
        if let Some(secs) = parse_duration_secs(raw) {
            return Some(secs);
        }
    }
    parsed
        .and_then(|v| find_string_by_key(v, "retryDelay"))
        .and_then(|s| parse_duration_secs(&s))
}

fn map_google_ads_error(reply: &HttpReply, secrets: &[&str]) -> ProviderError {
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let error_value: Option<&Value> = parsed.as_ref().and_then(|v| v.get("error").or(Some(v)));
    let status_str = error_value
        .and_then(|e| e.get("status"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let code_num = error_value
        .and_then(|e| e.get("code"))
        .and_then(|c| c.as_i64().or_else(|| c.as_u64().map(|u| u as i64)));
    let raw_message = error_value
        .and_then(|e| e.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            parsed
                .as_ref()
                .and_then(|v| v.get("message"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| reply.body.chars().take(300).collect());
    let hint = error_value
        .and_then(|e| e.get("details"))
        .and_then(first_detail_hint);
    let base_message = truncate_chars(&common::redact_secrets(&raw_message, secrets), 400);
    let message = match &hint {
        Some(hint_text) if !base_message.contains(hint_text.as_str()) => {
            truncate_chars(&format!("{base_message} ({hint_text})"), 400)
        }
        _ => base_message,
    };
    let upper_body = reply.body.to_ascii_uppercase();
    let upper_status = status_str.to_ascii_uppercase();
    let retry_secs = retry_after_secs(reply, parsed.as_ref());

    if reply.status == 429
        || upper_status == "RESOURCE_EXHAUSTED"
        || code_num == Some(429)
        || upper_body.contains("RESOURCE_EXHAUSTED")
    {
        return ProviderError::Retryable {
            status: Some(reply.status),
            message,
            retry_after_secs: retry_secs,
        };
    }
    if reply.status == 401
        || upper_status == "UNAUTHENTICATED"
        || upper_body.contains("INVALID_GRANT")
    {
        return ProviderError::Permanent {
            status: Some(reply.status),
            reason: "auth_invalid".to_string(),
            message,
            auth_invalid: true,
        };
    }
    if upper_body.contains("DEVELOPER_TOKEN") {
        return ProviderError::Permanent {
            status: Some(reply.status),
            reason: "developer_token_invalid".to_string(),
            message: truncate_chars(
                &format!("Google Ads developer token invalid or not approved: {message}"),
                400,
            ),
            auth_invalid: false,
        };
    }
    if upper_body.contains("CUSTOMER_NOT_FOUND") || reply.status == 404 {
        return ProviderError::Permanent {
            status: Some(reply.status),
            reason: "customer_not_found".to_string(),
            message: truncate_chars(&format!("Google Ads customer not found: {message}"), 400),
            auth_invalid: false,
        };
    }
    if reply.status == 403 || upper_status == "PERMISSION_DENIED" {
        return ProviderError::Permanent {
            status: Some(reply.status),
            reason: "permission_denied".to_string(),
            message,
            auth_invalid: true,
        };
    }
    if reply.status == 408 || (500..=599).contains(&reply.status) {
        return ProviderError::Retryable {
            status: Some(reply.status),
            message,
            retry_after_secs: retry_secs,
        };
    }
    ProviderError::Permanent {
        status: Some(reply.status),
        reason: "invalid_request".to_string(),
        message,
        auth_invalid: false,
    }
}

fn secret_refs(secrets: &[String]) -> Vec<&str> {
    secrets.iter().map(String::as_str).collect()
}

fn owned_secrets(access_token: &str, credentials: &Value, developer_token: &str) -> Vec<String> {
    vec![
        access_token.to_string(),
        get_str(credentials, "refresh_token").unwrap_or_default(),
        developer_token.to_string(),
    ]
}

fn user_identifier_json(user: &UserIdentifiers, priority: &[String]) -> Option<Value> {
    let default_priority: [&str; 2] = ["email", "phone"];
    let keys: Vec<String> = if priority.is_empty() {
        default_priority.iter().map(|s| s.to_string()).collect()
    } else {
        priority.to_vec()
    };
    for kind in keys {
        match kind.as_str() {
            "email" => {
                if let Some(email) = user.email.as_deref() {
                    let normalized = common::normalize_email_google(email);
                    if !normalized.is_empty() {
                        let hashed = common::sha256_hex(&normalized);
                        return Some(json!({"userIdentifiers": [{"hashedEmail": hashed}]}));
                    }
                }
            }
            "phone" => {
                if let Some(phone) = user.phone.as_deref() {
                    let digits = common::normalize_phone_digits(phone);
                    if !digits.is_empty() {
                        let hashed = common::sha256_hex(&digits);
                        return Some(json!({"userIdentifiers": [{"hashedPhoneNumber": hashed}]}));
                    }
                }
            }
            _ => {}
        }
    }
    None
}

fn build_operation(op: AudienceOp, user_data: Value) -> Value {
    match op {
        AudienceOp::Remove => json!({"remove": user_data}),
        AudienceOp::Add | AudienceOp::Replace => json!({"create": user_data}),
    }
}

fn identifier_priority(target: &Value) -> Vec<String> {
    let parsed: Vec<String> = target
        .get("identifier_priority")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if parsed.is_empty() {
        vec!["email".to_string(), "phone".to_string()]
    } else {
        parsed
    }
}

fn sanitize_gaql_resource_name(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '-'))
        .collect()
}

fn search_results(body: &str) -> Vec<Value> {
    let Ok(parsed) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    match &parsed {
        Value::Array(items) => {
            let mut out = Vec::new();
            for item in items {
                match item.get("results").and_then(Value::as_array) {
                    Some(results) => out.extend(results.iter().cloned()),
                    None => out.push(item.clone()),
                }
            }
            out
        }
        Value::Object(_) => match parsed.get("results").and_then(Value::as_array) {
            Some(results) => results.to_vec(),
            None => Vec::new(),
        },
        _ => Vec::new(),
    }
}

fn nested_label(result: &Value, outer: &str, keys: &[&str]) -> Option<String> {
    let inner = result.get(outer)?;
    for key in keys {
        match inner.get(*key) {
            Some(Value::String(s)) => {
                let trimmed = s.trim().to_string();
                if !trimmed.is_empty() {
                    return Some(trimmed);
                }
            }
            Some(Value::Number(n)) => return Some(n.to_string()),
            _ => {}
        }
    }
    None
}

fn clamp_membership_life_span(target: &Value) -> u64 {
    let parsed = match target.get("membership_life_span") {
        Some(Value::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_i64().map(|i| if i < 0 { 0 } else { i as u64 })),
        Some(Value::String(s)) => s.trim().parse::<u64>().ok(),
        _ => None,
    };
    match parsed {
        Some(value) if value <= 540 => value,
        Some(_) => 540,
        None => 30,
    }
}

fn consent_value(target: &Value, key: &str) -> String {
    match get_str(target, key).as_deref() {
        Some("GRANTED") => "GRANTED".to_string(),
        Some("DENIED") => "DENIED".to_string(),
        _ => "UNSPECIFIED".to_string(),
    }
}

/// Prehashed identifiers for an erasure removal. All available hashes for the
/// configured identifier priority are removed; raw identifiers are never
/// required or accepted here.
fn removal_identifier_jsons(user: &UserIdentifiers, priority: &[String]) -> Vec<Value> {
    let Some(hashes) = user.removal_hashes() else {
        return Vec::new();
    };
    let default_priority: [&str; 2] = ["email", "phone"];
    let kinds: Vec<&str> = if priority.is_empty() {
        default_priority.to_vec()
    } else {
        priority.iter().map(String::as_str).collect()
    };
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for kind in kinds {
        if !seen.insert(kind) {
            continue;
        }
        match kind {
            "email" => {
                if let Some(hash) = hashes.get("google_email_sha256").and_then(Value::as_str) {
                    out.push(json!({"userIdentifiers": [{"hashedEmail": hash}]}));
                }
            }
            "phone" => {
                if let Some(hash) = hashes.get("google_phone_sha256").and_then(Value::as_str) {
                    out.push(json!({"userIdentifiers": [{"hashedPhoneNumber": hash}]}));
                }
            }
            _ => {}
        }
    }
    out
}

fn parse_partial_failure(pf: &Value, secrets: &[&str]) -> (i32, String, bool) {
    let mut count: i32 = 0;
    let mut messages: Vec<String> = Vec::new();
    if let Some(details) = pf.get("details").and_then(Value::as_array) {
        for detail in details {
            if let Some(errors) = detail.get("errors").and_then(Value::as_array) {
                for err in errors {
                    count += 1;
                    if messages.len() < 3 {
                        if let Some(message) = err.get("message").and_then(Value::as_str) {
                            if !message.is_empty() {
                                messages.push(truncate_chars(
                                    &common::redact_secrets(message, secrets),
                                    200,
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    if count <= 0 {
        count = 1;
    }
    let top_message = pf
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let reason_source = if messages.is_empty() {
        truncate_chars(&common::redact_secrets(&top_message, secrets), 400)
    } else {
        truncate_chars(&messages.join("; "), 400)
    };
    let haystack = format!("{top_message} {reason_source}").to_ascii_lowercase();
    let retriable = haystack.contains("quota")
        || haystack.contains("rate")
        || haystack.contains("internal")
        || haystack.contains("resource_exhausted")
        || haystack.contains("unavailable");
    (count, reason_source, retriable)
}

fn elapsed_ms(start: std::time::Instant) -> i64 {
    i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX)
}

pub async fn test_connection(
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let start = std::time::Instant::now();
    let (access_token, new_credentials) = oauth::google_access_token(client, credentials).await?;
    let developer_token = resolve_developer_token(credentials)?;
    let login_customer_id = resolve_login_customer_id(conn_config, None);
    let secrets_owned = owned_secrets(&access_token, credentials, &developer_token);
    let secrets = secret_refs(&secrets_owned);
    let base = base_url();
    let customer_id = optional_customer_id(conn_config);

    if !customer_id.is_empty() {
        let url = format!("{base}/customers/{customer_id}/googleAds:searchStream");
        let body = serde_json::to_vec(&json!({
            "query": "SELECT customer.id, customer.descriptive_name FROM customer LIMIT 1"
        }))
        .map_err(|_| ProviderError::Config("google_ads request invalid".to_string()))?;
        let reply = common::execute_request(
            client,
            &HttpRequestSpec {
                method: reqwest::Method::POST,
                url,
                headers: google_headers(&access_token, &developer_token, &login_customer_id, true),
                body: Some(body),
                content_type: Some("application/json".to_string()),
            },
            &secrets,
        )
        .await?;
        if !reply.ok {
            return Err(map_google_ads_error(&reply, &secrets));
        }
        let results = search_results(&reply.body);
        let name = results
            .first()
            .and_then(|r| {
                nested_label(
                    r,
                    "customer",
                    &["descriptiveName", "descriptive_name", "name"],
                )
            })
            .unwrap_or_default();
        let detail = if name.is_empty() {
            format!("Customer {customer_id} accessible")
        } else {
            format!("Customer {customer_id} accessible ({name})")
        };
        return Ok(TestOutcome {
            ok: true,
            latency_ms: elapsed_ms(start),
            detail,
            provider_ref: Some(format!("customer:{customer_id}")),
            new_credentials,
        });
    }

    let url = format!("{base}/customers:listAccessibleCustomers");
    let reply = common::execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::GET,
            url,
            headers: google_headers(&access_token, &developer_token, &login_customer_id, false),
            body: None,
            content_type: None,
        },
        &secrets,
    )
    .await?;
    if !reply.ok {
        return Err(map_google_ads_error(&reply, &secrets));
    }
    let count = serde_json::from_str::<Value>(&reply.body)
        .ok()
        .and_then(|v| {
            v.get("resourceNames")
                .and_then(Value::as_array)
                .map(|arr| arr.len())
        })
        .unwrap_or_default();
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(start),
        detail: format!(
            "Token valid — {count} accessible customer(s); set customer_id for Customer Match"
        ),
        provider_ref: None,
        new_credentials,
    })
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let start = std::time::Instant::now();
    let (access_token, new_credentials) = oauth::google_access_token(client, credentials).await?;
    let developer_token = resolve_developer_token(credentials)?;
    let customer_id = resolve_customer_id(target, conn_config)?;
    let login_customer_id = resolve_login_customer_id(conn_config, Some(target));
    let secrets_owned = owned_secrets(&access_token, credentials, &developer_token);
    let secrets = secret_refs(&secrets_owned);
    let base = base_url();
    let user_list_resource_name = get_str(target, "user_list_resource_name").unwrap_or_default();

    let query = if user_list_resource_name.is_empty() {
        "SELECT user_list.id, user_list.name FROM user_list LIMIT 5".to_string()
    } else {
        let sanitized = sanitize_gaql_resource_name(&user_list_resource_name);
        format!("SELECT user_list.id, user_list.name, user_list.resource_name FROM user_list WHERE user_list.resource_name = '{sanitized}'")
    };
    let url = format!("{base}/customers/{customer_id}/googleAds:searchStream");
    let body = serde_json::to_vec(&json!({"query": query}))
        .map_err(|_| ProviderError::Config("google_ads request invalid".to_string()))?;
    let reply = common::execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::POST,
            url,
            headers: google_headers(&access_token, &developer_token, &login_customer_id, true),
            body: Some(body),
            content_type: Some("application/json".to_string()),
        },
        &secrets,
    )
    .await?;
    if !reply.ok {
        return Err(map_google_ads_error(&reply, &secrets));
    }
    let results = search_results(&reply.body);

    if user_list_resource_name.is_empty() {
        return Ok(TestOutcome {
            ok: true,
            latency_ms: elapsed_ms(start),
            detail: format!(
                "Customer Match accessible for customer {customer_id} ({} user list(s) visible)",
                results.len()
            ),
            provider_ref: Some(format!("customer:{customer_id}")),
            new_credentials,
        });
    }

    match results.first() {
        Some(first) => {
            let label = nested_label(first, "userList", &["name", "id", "resourceName"])
                .or_else(|| nested_label(first, "user_list", &["name", "id", "resource_name"]))
                .unwrap_or_else(|| user_list_resource_name.clone());
            Ok(TestOutcome {
                ok: true,
                latency_ms: elapsed_ms(start),
                detail: format!("Customer Match user list verified: {label}"),
                provider_ref: Some(user_list_resource_name),
                new_credentials,
            })
        }
        None => Err(ProviderError::Permanent {
            status: Some(200),
            reason: "user_list_not_found".to_string(),
            message: format!(
                "User list {user_list_resource_name} not found in customer {customer_id}"
            ),
            auth_invalid: false,
        }),
    }
}

pub async fn send_audience(
    client: &reqwest::Client,
    batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    let (access_token, new_credentials) =
        oauth::google_access_token(client, &batch.credentials).await?;
    let developer_token = resolve_developer_token(&batch.credentials)?;
    let customer_id = resolve_customer_id(&batch.target, &batch.conn_config)?;
    let login_customer_id = resolve_login_customer_id(&batch.conn_config, Some(&batch.target));
    let secrets_owned = owned_secrets(&access_token, &batch.credentials, &developer_token);
    let secrets = secret_refs(&secrets_owned);
    let base = base_url();
    let validate_only = batch
        .target
        .get("validate_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let existing_list = get_str(&batch.target, "user_list_resource_name");
    let resolved_user_list = match existing_list {
        Some(name) => name,
        None => {
            let list_name = get_str(&batch.target, "user_list_name").unwrap_or_else(|| {
                let stamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or_default();
                format!("Open-Engage Customer Match {stamp}")
            });
            let membership = clamp_membership_life_span(&batch.target);
            let url = format!("{base}/customers/{customer_id}/userLists:mutate");
            let body = serde_json::to_vec(&json!({
                "operations": [{
                    "create": {
                        "name": list_name,
                        "membershipLifeSpan": membership,
                        "crmBasedUserList": {"uploadKeyType": "CONTACT_INFO"}
                    }
                }]
            }))
            .map_err(|_| ProviderError::Config("google_ads request invalid".to_string()))?;
            let reply = common::execute_request(
                client,
                &HttpRequestSpec {
                    method: reqwest::Method::POST,
                    url,
                    headers: google_headers(
                        &access_token,
                        &developer_token,
                        &login_customer_id,
                        true,
                    ),
                    body: Some(body),
                    content_type: Some("application/json".to_string()),
                },
                &secrets,
            )
            .await?;
            if !reply.ok {
                return Err(map_google_ads_error(&reply, &secrets));
            }
            let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
            let created = parsed
                .get("results")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|r| r.get("resourceName"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .filter(|s| !s.is_empty());
            match created {
                Some(name) => name,
                None => {
                    return Err(ProviderError::Permanent {
                        status: Some(reply.status),
                        reason: "user_list_create_failed".to_string(),
                        message: "Google Ads user list create returned no resourceName".to_string(),
                        auth_invalid: false,
                    });
                }
            }
        }
    };
    let target_updates = json!({"user_list_resource_name": resolved_user_list});

    let priority = identifier_priority(&batch.target);
    let mut user_operations: Vec<Value> = Vec::new();
    let mut skipped_no_id: i32 = 0;
    for user in &batch.users {
        if batch.op == AudienceOp::Remove && user.removal_hashes().is_some() {
            let removals = removal_identifier_jsons(user, &priority);
            if removals.is_empty() {
                skipped_no_id += 1;
            } else {
                for user_data in removals {
                    user_operations.push(build_operation(batch.op, user_data));
                }
            }
            continue;
        }
        match user_identifier_json(user, &priority) {
            Some(user_data) => user_operations.push(build_operation(batch.op, user_data)),
            None => skipped_no_id += 1,
        }
    }
    let item_count = batch.users.len() as i32;

    if user_operations.is_empty() {
        let endpoint = format!("{base}/customers/{customer_id}/offlineUserDataJobs:create");
        return Ok(BatchOutcome {
            status_code: 200,
            provider_ref: None,
            item_count,
            success_count: 0,
            failed_count: 0,
            failure_summary: json!([{
                "reason": "no_matching_identifier",
                "count": skipped_no_id,
                "retriable": false
            }]),
            request_preview: json!({
                "method": "POST",
                "endpoint": common::safe_url_no_query(&endpoint),
                "user_list": resolved_user_list,
                "operation_count": 0
            }),
            response_preview: json!({}),
            target_updates,
            new_credentials,
        });
    }

    let mut operations: Vec<Value> = Vec::new();
    if batch.op == AudienceOp::Replace && batch.is_first_batch {
        operations.push(json!({"removeAll": true}));
    }
    operations.extend(user_operations);

    let ad_user_data = consent_value(&batch.target, "ad_user_data_consent");
    let ad_personalization = consent_value(&batch.target, "ad_personalization_consent");
    let mut job_body = json!({
        "job": {
            "type": "CUSTOMER_MATCH_USER_LIST",
            "customerMatchUserListMetadata": {
                "userList": resolved_user_list,
                "consent": {
                    "adUserData": ad_user_data,
                    "adPersonalization": ad_personalization
                }
            }
        }
    });
    if validate_only {
        if let Some(obj) = job_body.as_object_mut() {
            obj.insert("validateOnly".to_string(), json!(true));
        }
    }
    let create_url = format!("{base}/customers/{customer_id}/offlineUserDataJobs:create");
    let body = serde_json::to_vec(&job_body)
        .map_err(|_| ProviderError::Config("google_ads request invalid".to_string()))?;
    let create_reply = common::execute_request(
        client,
        &HttpRequestSpec {
            method: reqwest::Method::POST,
            url: create_url.clone(),
            headers: google_headers(&access_token, &developer_token, &login_customer_id, true),
            body: Some(body),
            content_type: Some("application/json".to_string()),
        },
        &secrets,
    )
    .await?;
    if !create_reply.ok {
        return Err(map_google_ads_error(&create_reply, &secrets));
    }
    let job_parsed: Value = serde_json::from_str(&create_reply.body).unwrap_or(Value::Null);
    let job_resource_name = match job_parsed
        .get("resourceName")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|s| !s.is_empty())
    {
        Some(name) => name,
        None => {
            return Err(ProviderError::Permanent {
                status: Some(create_reply.status),
                reason: "job_create_failed".to_string(),
                message: "Google Ads offline user data job create returned no resourceName"
                    .to_string(),
                auth_invalid: false,
            });
        }
    };

    let mut last_status = create_reply.status;
    let mut last_capture = create_reply.capture.clone();
    let mut partial_failed_count: i32 = 0;
    let mut failure_entries: Vec<Value> = Vec::new();
    let mut add_url = String::new();

    for chunk in operations.chunks(5000) {
        add_url = format!("{base}/{job_resource_name}:addOperations");
        let chunk_body = serde_json::to_vec(&json!({
            "resourceName": job_resource_name,
            "operations": chunk.to_vec(),
            "enablePartialFailure": true
        }))
        .map_err(|_| ProviderError::Config("google_ads request invalid".to_string()))?;
        let reply = common::execute_request(
            client,
            &HttpRequestSpec {
                method: reqwest::Method::POST,
                url: add_url.clone(),
                headers: google_headers(&access_token, &developer_token, &login_customer_id, true),
                body: Some(chunk_body),
                content_type: Some("application/json".to_string()),
            },
            &secrets,
        )
        .await?;
        if !reply.ok {
            return Err(map_google_ads_error(&reply, &secrets));
        }
        last_status = reply.status;
        last_capture = reply.capture.clone();
        let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
        let partial = parsed.get("partialFailureError").filter(|v| !v.is_null());
        if let Some(pf) = partial {
            let code = pf
                .get("code")
                .and_then(|c| c.as_i64().or_else(|| c.as_u64().map(|u| u as i64)))
                .unwrap_or_default();
            let has_details = pf
                .get("details")
                .and_then(Value::as_array)
                .map(|arr| !arr.is_empty())
                .unwrap_or(false);
            if code != 0 || has_details {
                let (count, reason_text, retriable) = parse_partial_failure(pf, &secrets);
                partial_failed_count += count;
                let reason = if reason_text.is_empty() {
                    "partial_failure_error".to_string()
                } else {
                    truncate_chars(&format!("partial_failure_error: {reason_text}"), 400)
                };
                failure_entries.push(json!({
                    "reason": reason,
                    "count": count,
                    "retriable": retriable
                }));
            }
        }
    }

    let mut endpoint_url = if add_url.is_empty() {
        create_url
    } else {
        add_url
    };
    let mut response_preview = common::capture_json(&last_capture);
    let mut status_code = last_status;

    if !validate_only {
        endpoint_url = format!("{base}/{job_resource_name}:run");
        let run_body = serde_json::to_vec(&json!({"resourceName": job_resource_name}))
            .map_err(|_| ProviderError::Config("google_ads request invalid".to_string()))?;
        let run_reply = common::execute_request(
            client,
            &HttpRequestSpec {
                method: reqwest::Method::POST,
                url: endpoint_url.clone(),
                headers: google_headers(&access_token, &developer_token, &login_customer_id, true),
                body: Some(run_body),
                content_type: Some("application/json".to_string()),
            },
            &secrets,
        )
        .await?;
        if !run_reply.ok {
            return Err(map_google_ads_error(&run_reply, &secrets));
        }
        status_code = run_reply.status;
        response_preview = common::capture_json(&run_reply.capture);
    }

    if skipped_no_id > 0 {
        failure_entries.push(json!({
            "reason": "missing_identifier",
            "count": skipped_no_id,
            "retriable": false
        }));
    }
    let failed_count = skipped_no_id + partial_failed_count;
    let success_count = (item_count - failed_count).max(0);
    let sample_operation = operations.first().cloned().unwrap_or_else(|| json!({}));
    let failure_summary = Value::Array(failure_entries);

    Ok(BatchOutcome {
        status_code,
        provider_ref: Some(job_resource_name.clone()),
        item_count,
        success_count,
        failed_count,
        failure_summary,
        request_preview: json!({
            "method": "POST",
            "endpoint": common::safe_url_no_query(&endpoint_url),
            "user_list": resolved_user_list,
            "job_resource_name": job_resource_name,
            "operation_count": operations.len(),
            "sample_operation": sample_operation
        }),
        response_preview,
        target_updates,
        new_credentials,
    })
}

pub async fn send_events(
    _client: &reqwest::Client,
    _batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    Err(ProviderError::Config(
        "unsupported_capability:event_forward".to_string(),
    ))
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
mod tests {
    use super::*;
    use crate::ProviderResponseCapture;

    fn sample_user(email: Option<&str>, phone: Option<&str>) -> UserIdentifiers {
        UserIdentifiers {
            user_id: "u1".to_string(),
            email: email.map(str::to_string),
            phone: phone.map(str::to_string),
            external_id: None,
            attributes: Value::Null,
        }
    }

    fn reply_with(status: u16, body: &str) -> HttpReply {
        HttpReply {
            status,
            ok: (200..=299).contains(&status),
            body: body.to_string(),
            capture: ProviderResponseCapture::default(),
            retry_after: None,
        }
    }

    #[test]
    fn customer_id_cleaning() {
        assert_eq!(clean_customer_id("123-456 7890"), "1234567890");
        assert_eq!(clean_customer_id("+1 (234)"), "1234");
        assert_eq!(clean_customer_id("abc"), "");
    }

    #[test]
    fn gaql_sanitize_strips_quotes() {
        assert_eq!(
            sanitize_gaql_resource_name("customers/123/userLists/456'; DROP"),
            "customers/123/userLists/456DROP"
        );
    }

    #[test]
    fn identifier_priority_email_first() {
        let user = sample_user(Some("John.Doe+tag@googlemail.com"), Some("+1 555 0100"));
        let priority = vec!["phone".to_string(), "email".to_string()];
        let got = user_identifier_json(&user, &priority);
        let expected_phone = common::sha256_hex("15550100");
        assert_eq!(
            got,
            Some(json!({"userIdentifiers": [{"hashedPhoneNumber": expected_phone}]}))
        );
        let email_first = user_identifier_json(&user, &["email".to_string()]);
        let expected = common::sha256_hex("johndoe@gmail.com");
        assert_eq!(
            email_first,
            Some(json!({"userIdentifiers": [{"hashedEmail": expected}]}))
        );
        let empty_user = sample_user(None, None);
        assert_eq!(user_identifier_json(&empty_user, &[]), None);
    }

    #[test]
    fn operation_shapes() {
        let user_data = json!({"userIdentifiers": [{"hashedEmail": "abc"}]});
        assert_eq!(
            build_operation(AudienceOp::Add, user_data.clone()),
            json!({"create": user_data})
        );
        assert_eq!(
            build_operation(AudienceOp::Remove, user_data.clone()),
            json!({"remove": user_data})
        );
        assert_eq!(
            build_operation(AudienceOp::Replace, user_data.clone()),
            json!({"create": user_data})
        );
    }

    #[test]
    fn membership_clamp() {
        assert_eq!(clamp_membership_life_span(&json!({})), 30);
        assert_eq!(
            clamp_membership_life_span(&json!({"membership_life_span": 90})),
            90
        );
        assert_eq!(
            clamp_membership_life_span(&json!({"membership_life_span": 9999})),
            540
        );
        assert_eq!(
            clamp_membership_life_span(&json!({"membership_life_span": "45"})),
            45
        );
    }

    #[test]
    fn error_mapping_auth_vs_customer() {
        let secrets: [&str; 1] = ["toksecret"];
        let auth = map_google_ads_error(
            &reply_with(
                401,
                "{\"error\":{\"code\":401,\"message\":\"bad toksecret\",\"status\":\"UNAUTHENTICATED\"}}",
            ),
            &secrets,
        );
        assert!(auth.is_auth_invalid());
        assert!(
            auth.safe_message().contains("[redacted]")
                || !auth.safe_message().contains("toksecret")
        );

        let customer = map_google_ads_error(
            &reply_with(
                404,
                "{\"error\":{\"code\":404,\"message\":\"not found\",\"status\":\"NOT_FOUND\",\"details\":[{\"errorCode\":{\"customerError\":\"CUSTOMER_NOT_FOUND\"}}]}}",
            ),
            &secrets,
        );
        assert!(!customer.is_auth_invalid());
        let reason = match customer {
            ProviderError::Permanent { reason, .. } => reason,
            _ => String::new(),
        };
        assert_eq!(reason, "customer_not_found");
    }

    #[test]
    fn error_mapping_rate_limit_and_developer_token() {
        let rate = map_google_ads_error(
            &reply_with(
                429,
                "{\"error\":{\"code\":429,\"message\":\"quota\",\"status\":\"RESOURCE_EXHAUSTED\",\"details\":[{\"retryDelay\":\"30s\"}]}}",
            ),
            &[],
        );
        assert_eq!(rate.retry_after_secs(), Some(30));

        let dev = map_google_ads_error(
            &reply_with(
                403,
                "{\"error\":{\"code\":403,\"message\":\"developer token not approved DEVELOPER_TOKEN_NOT_APPROVED\",\"status\":\"PERMISSION_DENIED\"}}",
            ),
            &[],
        );
        assert!(!dev.is_auth_invalid());
        let dev_reason = match dev {
            ProviderError::Permanent { reason, .. } => reason,
            _ => String::new(),
        };
        assert_eq!(dev_reason, "developer_token_invalid");
    }

    #[test]
    fn partial_failure_parse() {
        let pf = json!({
            "code": 3,
            "message": "some failed",
            "details": [{
                "@type": "type.googleapis.com/google.ads.googleads.v26.errors.GoogleAdsFailure",
                "errors": [{"message": "invalid email"}, {"message": "bad phone"}]
            }]
        });
        let (count, reason, retriable) = parse_partial_failure(&pf, &[]);
        assert_eq!(count, 2);
        assert!(reason.contains("invalid email"));
        assert!(!retriable);
    }
}

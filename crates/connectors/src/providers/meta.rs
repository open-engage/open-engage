//! Meta (Facebook & Instagram) adapter: Custom Audiences (Marketing API)
//! and Conversions API (CAPI) event forwarding.
//!
//! Auth is `Authorization: Bearer <access_token>` on every Graph call
//! (query strings are never persisted); when `credentials.app_secret`
//! is set, an `appsecret_proof` query param is also appended.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use serde_json::{json, Map, Value};
use sha2::Sha256;

use super::common::{
    self as pcommon, AudienceBatch, AudienceOp, BatchOutcome, EventBatch, EventItem,
    NotificationBatch, ProviderError, RecordBatch, TestOutcome, UserIdentifiers,
};

// ---------------------------------------------------------------------------
// Small config / URL helpers
// ---------------------------------------------------------------------------

fn val_str(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string()
}

fn graph_base() -> String {
    pcommon::env_base_url("OPENENGAGE_META_BASE_URL", "https://graph.facebook.com")
}

fn graph_version(target: &Value, conn_config: &Value) -> String {
    let raw = [target, conn_config].iter().find_map(|v| {
        let s = val_str(v, "graph_api_version");
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    });
    let cleaned = raw
        .unwrap_or_else(|| pcommon::GRAPH_API_VERSION_DEFAULT.to_string())
        .trim()
        .trim_matches('/')
        .to_string();
    if cleaned.is_empty() {
        pcommon::GRAPH_API_VERSION_DEFAULT.to_string()
    } else {
        cleaned
    }
}

fn graph_url(base: &str, ver: &str, path: &str) -> String {
    format!(
        "{}/{}/{}",
        base.trim_end_matches('/'),
        ver.trim_matches('/'),
        path.trim_start_matches('/')
    )
}

fn normalize_ad_account_id(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() || s.starts_with("act_") {
        return s.to_string();
    }
    if s.chars().all(|c| c.is_ascii_digit()) {
        format!("act_{s}")
    } else {
        s.to_string()
    }
}

fn value_to_string(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

fn body_id(body: &str) -> String {
    match serde_json::from_str::<Value>(body) {
        Ok(parsed) => value_to_string(parsed.get("id")),
        Err(_) => String::new(),
    }
}

fn trunc(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

fn elapsed_ms(start: Instant) -> i64 {
    start.elapsed().as_millis().min(86_400_000) as i64
}

fn json_body(body: &Value) -> Result<Vec<u8>, ProviderError> {
    serde_json::to_vec(body)
        .map_err(|_| ProviderError::Config("failed to serialize meta request body".to_string()))
}

// ---------------------------------------------------------------------------
// Auth context
// ---------------------------------------------------------------------------

struct MetaAuth {
    token: String,
    proof: String,
    secrets: Vec<String>,
}

fn appsecret_proof(token: &str, app_secret: &str) -> String {
    if app_secret.is_empty() {
        return String::new();
    }
    match Hmac::<Sha256>::new_from_slice(app_secret.as_bytes()) {
        Ok(mut mac) => {
            mac.update(token.as_bytes());
            hex::encode(mac.finalize().into_bytes())
        }
        Err(_) => String::new(),
    }
}

impl MetaAuth {
    fn from_credentials(credentials: &Value) -> Result<MetaAuth, ProviderError> {
        let token = val_str(credentials, "access_token");
        let token = if token.is_empty() {
            val_str(credentials, "token")
        } else {
            token
        };
        if token.is_empty() {
            return Err(ProviderError::Config(
                "meta access_token is required".to_string(),
            ));
        }
        let app_secret = val_str(credentials, "app_secret");
        let proof = appsecret_proof(&token, &app_secret);
        let mut secrets = vec![token.clone()];
        if !app_secret.is_empty() {
            secrets.push(app_secret);
        }
        if !proof.is_empty() {
            secrets.push(proof.clone());
        }
        Ok(MetaAuth {
            token,
            proof,
            secrets,
        })
    }

    fn secret_refs(&self) -> Vec<&str> {
        self.secrets.iter().map(String::as_str).collect()
    }

    fn headers(&self) -> Vec<(String, String)> {
        vec![(
            "Authorization".to_string(),
            format!("Bearer {}", self.token),
        )]
    }

    fn url(&self, url: String) -> String {
        if self.proof.is_empty() {
            return url;
        }
        let sep = if url.contains('?') { '&' } else { '?' };
        format!("{url}{sep}appsecret_proof={}", self.proof)
    }
}

// ---------------------------------------------------------------------------
// HTTP helpers + Meta error classification
// ---------------------------------------------------------------------------

async fn meta_get(
    client: &reqwest::Client,
    auth: &MetaAuth,
    url: String,
) -> Result<pcommon::HttpReply, ProviderError> {
    let spec = pcommon::HttpRequestSpec {
        method: reqwest::Method::GET,
        url: auth.url(url),
        headers: auth.headers(),
        body: None,
        content_type: None,
    };
    pcommon::execute_request(client, &spec, &auth.secret_refs()).await
}

async fn meta_send_json(
    client: &reqwest::Client,
    auth: &MetaAuth,
    method: reqwest::Method,
    url: String,
    body: &Value,
) -> Result<pcommon::HttpReply, ProviderError> {
    let spec = pcommon::HttpRequestSpec {
        method,
        url: auth.url(url),
        headers: auth.headers(),
        body: Some(json_body(body)?),
        content_type: Some("application/json".to_string()),
    };
    pcommon::execute_request(client, &spec, &auth.secret_refs()).await
}

/// Pure Meta error-code classification shared by every endpoint.
fn classify_meta_error(
    status: u16,
    code: Option<i64>,
    err_type: &str,
    message: String,
    retry_after_secs: Option<u64>,
) -> ProviderError {
    let is_auth =
        status == 401 || status == 403 || code == Some(190) || err_type == "OAuthException";
    if is_auth {
        return ProviderError::Permanent {
            status: Some(status),
            reason: "auth_invalid".to_string(),
            message,
            auth_invalid: true,
        };
    }
    let is_rate = status == 429 || matches!(code, Some(4 | 17 | 32 | 613 | 1 | 2));
    let is_transient = matches!(status, 408 | 409 | 425 | 500..=599);
    if is_rate || is_transient {
        return ProviderError::Retryable {
            status: Some(status),
            message,
            retry_after_secs,
        };
    }
    ProviderError::Permanent {
        status: Some(status),
        reason: "invalid_request".to_string(),
        message,
        auth_invalid: false,
    }
}

fn parse_error_code(err: Option<&Value>) -> Option<i64> {
    let raw = err?.get("code")?;
    match raw {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn map_meta_error(reply: &pcommon::HttpReply, secrets: &[&str]) -> ProviderError {
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let err: Option<Value> = parsed
        .as_ref()
        .and_then(|v| v.get("error"))
        .cloned()
        .filter(|e| e.is_object());
    let code = parse_error_code(err.as_ref());
    let err_type = err
        .as_ref()
        .and_then(|e| e.get("type"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let raw_message = err
        .as_ref()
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
        .or_else(|| {
            parsed
                .as_ref()
                .and_then(|v| v.get("error"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .or_else(|| {
            parsed
                .as_ref()
                .and_then(|v| v.get("error_message"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| reply.body.chars().take(300).collect());
    let fbtrace = err
        .as_ref()
        .and_then(|e| e.get("fbtrace_id"))
        .map(|v| value_to_string(Some(v)))
        .unwrap_or_default();
    let joined = if fbtrace.is_empty() {
        raw_message
    } else {
        format!("{raw_message} (fbtrace_id: {fbtrace})")
    };
    let message = trunc(&pcommon::redact_secrets(&joined, secrets), 400);
    let retry_after_secs = reply
        .retry_after
        .as_deref()
        .and_then(|s| s.trim().parse::<u64>().ok());
    classify_meta_error(reply.status, code, &err_type, message, retry_after_secs)
}

/// Hard auth failure (never masked by fallbacks): HTTP 401, Meta code 190,
/// or `OAuthException`. Deliberately narrower than `map_meta_error`
/// (which also treats 403 as auth_invalid) for the pixel-read fallback.
fn is_hard_auth_failure(reply: &pcommon::HttpReply) -> bool {
    if reply.status == 401 {
        return true;
    }
    let parsed: Option<Value> = serde_json::from_str(&reply.body).ok();
    let err = parsed.as_ref().and_then(|v| v.get("error"));
    if parse_error_code(err) == Some(190) {
        return true;
    }
    err.and_then(|e| e.get("type"))
        .and_then(Value::as_str)
        .map(|t| t == "OAuthException")
        .unwrap_or(false)
}

fn error_reason_retriable(e: &ProviderError) -> (String, bool) {
    match e {
        ProviderError::Permanent {
            reason,
            auth_invalid,
            ..
        } => {
            if *auth_invalid {
                ("auth_invalid".to_string(), false)
            } else {
                (reason.clone(), false)
            }
        }
        ProviderError::Retryable { .. } => ("retryable_error".to_string(), true),
        ProviderError::Ambiguous(_) => ("ambiguous_error".to_string(), true),
        ProviderError::Config(_) => ("config_error".to_string(), false),
    }
}

fn push_failure(failures: &mut Vec<Value>, reason: &str, count: i32, retriable: bool) {
    for item in failures.iter_mut() {
        let same_reason = item.get("reason").and_then(Value::as_str) == Some(reason);
        let same_retriable = item.get("retriable").and_then(Value::as_bool) == Some(retriable);
        if same_reason && same_retriable {
            let cur = item.get("count").and_then(Value::as_i64).unwrap_or(0);
            item["count"] = json!(cur + i64::from(count));
            return;
        }
    }
    failures.push(json!({"reason": reason, "count": count, "retriable": retriable}));
}

// ---------------------------------------------------------------------------
// Hashing & audience grouping (pure)
// ---------------------------------------------------------------------------

fn hash_identifier(kind: &str, raw: &str) -> Option<String> {
    match kind {
        "email" => {
            let normalized = pcommon::normalize_email(raw);
            if normalized.is_empty() {
                None
            } else {
                Some(pcommon::sha256_hex(&normalized))
            }
        }
        "phone" => {
            let digits = pcommon::normalize_phone_digits(raw);
            if digits.is_empty() {
                None
            } else {
                Some(pcommon::sha256_hex(&digits))
            }
        }
        "external_id" => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(pcommon::sha256_hex(trimmed))
            }
        }
        _ => None,
    }
}

fn audience_schema(kind: &str) -> &'static str {
    match kind {
        "email" => "EMAIL_SHA256",
        "phone" => "PHONE_SHA256",
        _ => "EXTERN_ID",
    }
}

fn identifier_priority(target: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Some(arr) = target.get("identifier_priority").and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str() {
                let kind = s.trim();
                let known = matches!(kind, "email" | "phone" | "external_id");
                if known && !out.iter().any(|k| k == kind) {
                    out.push(kind.to_string());
                }
            }
        }
    }
    if out.is_empty() {
        vec![
            "email".to_string(),
            "phone".to_string(),
            "external_id".to_string(),
        ]
    } else {
        out
    }
}

struct AudienceGroup {
    schema: String,
    hashes: Vec<String>,
}

/// Assign each user their best identifier (in priority order) and group by
/// schema. Returns `(non-empty groups in priority order, skipped count)`.
fn group_audience_users(
    users: &[UserIdentifiers],
    priority: &[String],
) -> (Vec<AudienceGroup>, usize) {
    let mut buckets: Vec<(String, Vec<String>)> =
        priority.iter().map(|k| (k.clone(), Vec::new())).collect();
    let mut assigned: usize = 0;
    for user in users {
        if let Some(removal_hashes) = user.removal_hashes() {
            for (kind, hashes) in buckets.iter_mut() {
                let key = match kind.as_str() {
                    "email" => "email_sha256",
                    "phone" => "phone_sha256",
                    _ => "external_id_sha256",
                };
                if let Some(hash) = removal_hashes.get(key).and_then(Value::as_str) {
                    hashes.push(hash.to_string());
                    assigned += 1;
                    break;
                }
            }
            continue;
        }
        for (kind, hashes) in buckets.iter_mut() {
            let raw = match kind.as_str() {
                "email" => user.email.as_deref(),
                "phone" => user.phone.as_deref(),
                _ => user.external_id.as_deref(),
            };
            let hashed = raw.and_then(|r| hash_identifier(kind, r));
            if let Some(h) = hashed {
                hashes.push(h);
                assigned += 1;
                break;
            }
        }
    }
    let skipped = users.len().saturating_sub(assigned);
    let groups: Vec<AudienceGroup> = buckets
        .into_iter()
        .filter(|(_, hashes)| !hashes.is_empty())
        .map(|(kind, hashes)| AudienceGroup {
            schema: audience_schema(&kind).to_string(),
            hashes,
        })
        .collect();
    (groups, skipped)
}

fn resolve_session_id(batch: &AudienceBatch) -> i64 {
    if let Some(id) = batch.session_id {
        if id > 0 {
            return id;
        }
    }
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let v = (ms % 9_007_199_254_740_993) as i64;
    if v > 0 {
        v
    } else {
        1
    }
}

// ---------------------------------------------------------------------------
// Conversions API payload builders (pure)
// ---------------------------------------------------------------------------

fn ev_prop_str(ev: &EventItem, key: &str) -> String {
    let from = |v: &Value| {
        v.get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    from(&ev.properties)
        .or_else(|| from(&ev.extra))
        .unwrap_or_default()
}

fn ev_prop_value(ev: &EventItem, key: &str) -> Option<Value> {
    ev.properties
        .get(key)
        .cloned()
        .or_else(|| ev.extra.get(key).cloned())
}

fn build_user_data(ev: &EventItem) -> Map<String, Value> {
    let mut ud = Map::new();
    if let Some(user) = &ev.user {
        if let Some(email) = &user.email {
            if let Some(h) = hash_identifier("email", email) {
                ud.insert("em".to_string(), json!([h]));
            }
        }
        if let Some(phone) = &user.phone {
            if let Some(h) = hash_identifier("phone", phone) {
                ud.insert("ph".to_string(), json!([h]));
            }
        }
        if let Some(external_id) = &user.external_id {
            if let Some(h) = hash_identifier("external_id", external_id) {
                ud.insert("external_id".to_string(), json!([h]));
            }
        }
    }
    for key in ["fbc", "fbp"] {
        let v = ev_prop_str(ev, key);
        if !v.is_empty() {
            ud.insert(key.to_string(), Value::String(v));
        }
    }
    let ip = match &ev.ip_address {
        Some(s) if !s.is_empty() => s.clone(),
        _ => ev_prop_str(ev, "ip_address"),
    };
    if !ip.is_empty() {
        ud.insert("client_ip_address".to_string(), Value::String(ip));
    }
    let ua = match &ev.user_agent {
        Some(s) if !s.is_empty() => s.clone(),
        _ => ev_prop_str(ev, "user_agent"),
    };
    if !ua.is_empty() {
        ud.insert("client_user_agent".to_string(), Value::String(ua));
    }
    ud
}

fn is_pii_key(key: &str) -> bool {
    let lower = key.to_lowercase();
    lower.contains("email")
        || lower.contains("phone")
        || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
}

fn build_custom_data(ev: &EventItem, target: &Value) -> Map<String, Value> {
    let mut cd = Map::new();
    let mapping = target.get("param_mapping").and_then(Value::as_object);
    let has_mapping = mapping.map(|m| !m.is_empty()).unwrap_or(false);
    if has_mapping {
        if let Some(map) = mapping {
            for (from, to) in map {
                let Some(to_key) = to.as_str() else {
                    continue;
                };
                if to_key.is_empty() || is_pii_key(from) || is_pii_key(to_key) {
                    continue;
                }
                if let Some(v) = ev.properties.get(from) {
                    if matches!(v, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
                        cd.insert(to_key.to_string(), v.clone());
                    }
                }
            }
        }
        return cd;
    }
    // Default pass-through when no param_mapping is configured.
    if let Some(v) = ev_prop_value(ev, "value") {
        match v {
            Value::Number(n) => {
                cd.insert("value".to_string(), Value::Number(n));
            }
            Value::String(s) => {
                if let Ok(f) = s.trim().parse::<f64>() {
                    if let Some(n) = serde_json::Number::from_f64(f) {
                        cd.insert("value".to_string(), Value::Number(n));
                    }
                }
            }
            _ => {}
        }
    }
    let currency = ev_prop_str(ev, "currency");
    if !currency.is_empty() {
        let normalized = if currency.chars().count() == 3 {
            currency.to_uppercase()
        } else {
            currency
        };
        cd.insert("currency".to_string(), Value::String(normalized));
    }
    if let Some(v) = ev_prop_value(ev, "content_ids") {
        if matches!(v, Value::String(_) | Value::Array(_)) {
            cd.insert("content_ids".to_string(), v);
        }
    }
    let content_type = ev_prop_str(ev, "content_type");
    if !content_type.is_empty() {
        cd.insert("content_type".to_string(), Value::String(content_type));
    }
    if let Some(v) = ev_prop_value(ev, "order_id") {
        match v {
            Value::String(s) if !s.is_empty() => {
                cd.insert("order_id".to_string(), Value::String(s));
            }
            Value::Number(n) => {
                cd.insert("order_id".to_string(), Value::String(n.to_string()));
            }
            _ => {}
        }
    }
    cd
}

/// Returns `None` when the event has no usable `user_data` at all (Meta
/// rejects such events and one bad event fails the whole batch), so the
/// caller can pre-filter instead of sending an invalid event.
fn build_capi_event(ev: &EventItem, target: &Value, action_source: &str) -> Option<Value> {
    let user_data = build_user_data(ev);
    if user_data.is_empty() {
        return None;
    }
    let mut obj = Map::new();
    obj.insert(
        "event_name".to_string(),
        Value::String(ev.event_name.clone()),
    );
    obj.insert("event_time".to_string(), json!(ev.occurred_at.timestamp()));
    obj.insert("event_id".to_string(), Value::String(ev.event_id.clone()));
    let source = if action_source.is_empty() {
        "website".to_string()
    } else {
        action_source.to_string()
    };
    obj.insert("action_source".to_string(), Value::String(source));
    let esu = match &ev.event_source_url {
        Some(s) if !s.is_empty() => s.clone(),
        _ => ev_prop_str(ev, "event_source_url"),
    };
    if !esu.is_empty() {
        obj.insert("event_source_url".to_string(), Value::String(esu));
    }
    obj.insert("user_data".to_string(), Value::Object(user_data));
    let custom_data = build_custom_data(ev, target);
    if !custom_data.is_empty() {
        obj.insert("custom_data".to_string(), Value::Object(custom_data));
    }
    Some(Value::Object(obj))
}

// ---------------------------------------------------------------------------
// Connection / target tests (non-destructive GETs only)
// ---------------------------------------------------------------------------

pub async fn test_connection(
    client: &reqwest::Client,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let started = Instant::now();
    let auth = MetaAuth::from_credentials(credentials)?;
    let base = graph_base();
    let ver = graph_version(conn_config, conn_config);
    let ad_raw = val_str(conn_config, "ad_account_id");
    let (url, ad_id) = if ad_raw.is_empty() {
        (graph_url(&base, &ver, "me?fields=id,name"), String::new())
    } else {
        let ad = normalize_ad_account_id(&ad_raw);
        (graph_url(&base, &ver, &format!("{ad}?fields=id,name")), ad)
    };
    let reply = meta_get(client, &auth, url).await?;
    if !reply.ok {
        return Err(map_meta_error(&reply, &auth.secret_refs()));
    }
    let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
    let id = value_to_string(parsed.get("id"));
    let name = parsed
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string();
    let secrets = auth.secret_refs();
    let (detail, provider_ref) = if ad_id.is_empty() {
        let mut d = "Token valid (me endpoint reachable)".to_string();
        if !name.is_empty() {
            d = format!("Token valid (me endpoint reachable) as {name}");
        }
        d.push_str("; no ad account configured — add ad_account_id for audience flows");
        let r = if id.is_empty() { None } else { Some(id) };
        (pcommon::redact_secrets(&d, &secrets), r)
    } else {
        let d = if name.is_empty() {
            format!("Ad account {ad_id} reachable")
        } else {
            format!("Ad account {name} ({ad_id}) reachable")
        };
        let r = if id.is_empty() {
            Some(ad_id.clone())
        } else {
            Some(id)
        };
        (pcommon::redact_secrets(&d, &secrets), r)
    };
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail: trunc(&detail, 300),
        provider_ref,
        new_credentials: None,
    })
}

pub async fn test_target(
    client: &reqwest::Client,
    target: &Value,
    conn_config: &Value,
    credentials: &Value,
) -> Result<TestOutcome, ProviderError> {
    let started = Instant::now();
    let auth = MetaAuth::from_credentials(credentials)?;
    let base = graph_base();
    let ver = graph_version(target, conn_config);
    let t_pixel = val_str(target, "pixel_id");
    let c_pixel = val_str(conn_config, "pixel_id");
    let t_audience = val_str(target, "audience_id");
    let t_audience_name = val_str(target, "audience_name");
    let is_capi = !t_pixel.is_empty()
        || (t_audience.is_empty() && !c_pixel.is_empty() && t_audience_name.is_empty());

    if is_capi {
        let pixel_id = if t_pixel.is_empty() {
            c_pixel.clone()
        } else {
            t_pixel.clone()
        };
        let url = graph_url(&base, &ver, &format!("{pixel_id}?fields=id,name"));
        let reply = meta_get(client, &auth, url).await?;
        if reply.ok {
            let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
            let id = value_to_string(parsed.get("id"));
            let name = parsed
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string();
            let detail = if name.is_empty() {
                format!("Pixel {pixel_id} reachable")
            } else {
                format!("Pixel {name} ({pixel_id}) reachable")
            };
            let secrets = auth.secret_refs();
            return Ok(TestOutcome {
                ok: true,
                latency_ms: elapsed_ms(started),
                detail: trunc(&pcommon::redact_secrets(&detail, &secrets), 300),
                provider_ref: Some(if id.is_empty() { pixel_id.clone() } else { id }),
                new_credentials: None,
            });
        }
        // Restricted pixel reads (#200) must not mask a truly dead token.
        if is_hard_auth_failure(&reply) {
            return Err(map_meta_error(&reply, &auth.secret_refs()));
        }
        let me_url = graph_url(&base, &ver, "me?fields=id");
        let me_reply = meta_get(client, &auth, me_url).await?;
        if !me_reply.ok {
            return Err(map_meta_error(&me_reply, &auth.secret_refs()));
        }
        let detail =
            format!("Token valid; pixel {pixel_id} configured (pixel metadata read restricted)");
        let secrets = auth.secret_refs();
        return Ok(TestOutcome {
            ok: true,
            latency_ms: elapsed_ms(started),
            detail: trunc(&pcommon::redact_secrets(&detail, &secrets), 300),
            provider_ref: Some(pixel_id),
            new_credentials: None,
        });
    }

    if !t_audience.is_empty() {
        let url = graph_url(
            &base,
            &ver,
            &format!("{t_audience}?fields=id,name,approximate_count_lower_bound"),
        );
        let reply = meta_get(client, &auth, url).await?;
        if !reply.ok {
            return Err(map_meta_error(&reply, &auth.secret_refs()));
        }
        let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
        let name = parsed
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        let count = parsed
            .get("approximate_count_lower_bound")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let detail = if name.is_empty() {
            format!("Audience {t_audience} reachable, approximate count >= {count}")
        } else {
            format!("Audience {name} ({t_audience}) reachable, approximate count >= {count}")
        };
        let secrets = auth.secret_refs();
        return Ok(TestOutcome {
            ok: true,
            latency_ms: elapsed_ms(started),
            detail: trunc(&pcommon::redact_secrets(&detail, &secrets), 300),
            provider_ref: Some(t_audience),
            new_credentials: None,
        });
    }

    let ad_raw = {
        let t = val_str(target, "ad_account_id");
        if t.is_empty() {
            val_str(conn_config, "ad_account_id")
        } else {
            t
        }
    };
    let (url, detail) = if ad_raw.is_empty() {
        (
            graph_url(&base, &ver, "me?fields=id,name"),
            "Token valid — a new Custom Audience will be created on first sync \
             (set ad_account_id to verify the ad account)"
                .to_string(),
        )
    } else {
        let ad = normalize_ad_account_id(&ad_raw);
        (
            graph_url(&base, &ver, &format!("{ad}?fields=id,name")),
            "Ad account reachable — a new Custom Audience will be created on first sync"
                .to_string(),
        )
    };
    let reply = meta_get(client, &auth, url).await?;
    if !reply.ok {
        return Err(map_meta_error(&reply, &auth.secret_refs()));
    }
    let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
    let id = value_to_string(parsed.get("id"));
    let secrets = auth.secret_refs();
    Ok(TestOutcome {
        ok: true,
        latency_ms: elapsed_ms(started),
        detail: trunc(&pcommon::redact_secrets(&detail, &secrets), 300),
        provider_ref: if id.is_empty() { None } else { Some(id) },
        new_credentials: None,
    })
}

// ---------------------------------------------------------------------------
// Custom Audiences
// ---------------------------------------------------------------------------

async fn create_audience(
    client: &reqwest::Client,
    auth: &MetaAuth,
    base: &str,
    ver: &str,
    ad_id: &str,
    name: &str,
) -> Result<String, ProviderError> {
    let url = graph_url(base, ver, &format!("{ad_id}/customaudiences"));
    let body = json!({
        "name": name,
        "subtype": "CUSTOM",
        "customer_file_source": "USER_PROVIDED_ONLY",
    });
    let reply = meta_send_json(client, auth, reqwest::Method::POST, url, &body).await?;
    if !reply.ok {
        return Err(map_meta_error(&reply, &auth.secret_refs()));
    }
    let id = body_id(&reply.body);
    if id.is_empty() {
        return Err(ProviderError::Permanent {
            status: Some(reply.status),
            reason: "audience_create_failed".to_string(),
            message: "Meta did not return an audience id".to_string(),
            auth_invalid: false,
        });
    }
    Ok(id)
}

pub async fn send_audience(
    client: &reqwest::Client,
    batch: &AudienceBatch,
) -> Result<BatchOutcome, ProviderError> {
    let auth = MetaAuth::from_credentials(&batch.credentials)?;
    let item_count = batch.users.len() as i32;
    if batch.users.is_empty() {
        return Ok(BatchOutcome {
            status_code: 200,
            provider_ref: None,
            item_count: 0,
            success_count: 0,
            failed_count: 0,
            failure_summary: json!([]),
            request_preview: json!({"method": "", "endpoint": "", "rows_in_batch": 0}),
            response_preview: json!({}),
            target_updates: json!({}),
            new_credentials: None,
        });
    }
    let base = graph_base();
    let ver = graph_version(&batch.target, &batch.conn_config);
    let session_id = resolve_session_id(batch);

    let mut target_updates = json!({});
    let mut audience_id = val_str(&batch.target, "audience_id");
    if audience_id.is_empty() {
        let ad_raw = {
            let t = val_str(&batch.target, "ad_account_id");
            if t.is_empty() {
                val_str(&batch.conn_config, "ad_account_id")
            } else {
                t
            }
        };
        let ad_id = normalize_ad_account_id(&ad_raw);
        if ad_id.is_empty() {
            return Err(ProviderError::Config(
                "meta ad_account_id is required to create a Custom Audience".to_string(),
            ));
        }
        let name = {
            let n = val_str(&batch.target, "audience_name");
            if n.is_empty() {
                "Open-Engage Audience".to_string()
            } else {
                n
            }
        };
        audience_id = create_audience(client, &auth, &base, &ver, &ad_id, &name).await?;
        target_updates["audience_id"] = json!(audience_id);
    }

    let priority = identifier_priority(&batch.target);
    let (mut groups, skipped) = group_audience_users(&batch.users, &priority);
    let mut failures: Vec<Value> = Vec::new();
    if skipped > 0 {
        push_failure(&mut failures, "no_user_identifier", skipped as i32, false);
    }
    // `usersreplace` replaces the whole audience, so only the first
    // (highest-priority) schema group may be sent — a second replace
    // would wipe the first group.
    if batch.op == AudienceOp::Replace && groups.len() > 1 {
        let dropped: i32 = groups[1..].iter().map(|g| g.hashes.len() as i32).sum();
        push_failure(&mut failures, "replace_single_schema", dropped, false);
        groups.truncate(1);
    }

    let first_schema = groups.first().map(|g| g.schema.clone()).unwrap_or_default();
    let sample_hashes: Vec<String> = groups
        .first()
        .map(|g| {
            g.hashes
                .iter()
                .take(2)
                .map(|h| format!("{}…", trunc(h, 16)))
                .collect()
        })
        .unwrap_or_default();

    if groups.is_empty() {
        return Ok(BatchOutcome {
            status_code: 200,
            provider_ref: Some(format!("session:{session_id}")),
            item_count,
            success_count: 0,
            failed_count: item_count,
            failure_summary: Value::Array(failures),
            request_preview: json!({
                "method": "",
                "endpoint": "",
                "schema": first_schema,
                "rows_in_batch": item_count,
                "sample_hashes": sample_hashes,
            }),
            response_preview: json!({}),
            target_updates,
            new_credentials: None,
        });
    }

    let total_rows: i64 = groups.iter().map(|g| g.hashes.len() as i64).sum();
    let estimated = if batch.estimated_total > 0 {
        batch.estimated_total
    } else {
        total_rows
    };
    let method_str = match batch.op {
        AudienceOp::Remove => "DELETE",
        _ => "POST",
    };
    let group_total = groups.len();
    let mut success_count: i32 = 0;
    let mut last_status: u16 = 200;
    let mut last_preview = json!({});
    let mut last_endpoint = String::new();
    let mut last_retryable: Option<ProviderError> = None;

    for (idx, group) in groups.iter().enumerate() {
        let is_last_group = idx + 1 == group_total;
        let seq = batch.batch_seq.max(1) + idx as i64;
        let last_flag = is_last_group && batch.last_batch_flag;
        let path = match batch.op {
            AudienceOp::Replace => format!("{audience_id}/usersreplace"),
            _ => format!("{audience_id}/users"),
        };
        let url = graph_url(&base, &ver, &path);
        last_endpoint = pcommon::safe_url_no_query(&url);
        let rows: Vec<Value> = group.hashes.iter().map(|h| json!([h])).collect();
        let payload = json!({"schema": group.schema, "data": rows});
        let session = json!({
            "session_id": session_id,
            "estimated_num_total": estimated,
            "batch_seq": seq,
            "last_batch_flag": last_flag,
        });
        let body = match batch.op {
            AudienceOp::Remove => json!({"payload": payload}),
            AudienceOp::Replace => json!({"session": session, "payload": payload}),
            AudienceOp::Add => json!({"payload": payload, "session": session}),
        };
        let method = match batch.op {
            AudienceOp::Remove => reqwest::Method::DELETE,
            _ => reqwest::Method::POST,
        };
        let reply = match meta_send_json(client, &auth, method, url, &body).await {
            Ok(r) => r,
            Err(e) => {
                if e.is_auth_invalid() {
                    return Err(e);
                }
                let (reason, retriable) = error_reason_retriable(&e);
                push_failure(&mut failures, &reason, group.hashes.len() as i32, retriable);
                if matches!(
                    e,
                    ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)
                ) {
                    last_retryable = Some(e);
                }
                continue;
            }
        };
        last_status = reply.status;
        last_preview = pcommon::capture_json(&reply.capture);
        if reply.ok {
            success_count += group.hashes.len() as i32;
        } else {
            let e = map_meta_error(&reply, &auth.secret_refs());
            if e.is_auth_invalid() {
                return Err(e);
            }
            let (reason, retriable) = error_reason_retriable(&e);
            push_failure(&mut failures, &reason, group.hashes.len() as i32, retriable);
            if matches!(
                e,
                ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)
            ) {
                last_retryable = Some(e);
            }
        }
    }

    if success_count == 0 {
        if let Some(e) = last_retryable {
            return Err(e);
        }
    }
    let failed_count = item_count - success_count;
    Ok(BatchOutcome {
        status_code: last_status,
        provider_ref: Some(format!("session:{session_id}")),
        item_count,
        success_count,
        failed_count,
        failure_summary: Value::Array(failures),
        request_preview: json!({
            "method": method_str,
            "endpoint": last_endpoint,
            "schema": first_schema,
            "rows_in_batch": item_count,
            "sample_hashes": sample_hashes,
        }),
        response_preview: last_preview,
        target_updates,
        new_credentials: None,
    })
}

// ---------------------------------------------------------------------------
// Conversions API
// ---------------------------------------------------------------------------

pub async fn send_events(
    client: &reqwest::Client,
    batch: &EventBatch,
) -> Result<BatchOutcome, ProviderError> {
    let auth = MetaAuth::from_credentials(&batch.credentials)?;
    let pixel_id = {
        let t = val_str(&batch.target, "pixel_id");
        if t.is_empty() {
            val_str(&batch.conn_config, "pixel_id")
        } else {
            t
        }
    };
    if pixel_id.is_empty() {
        return Err(ProviderError::Config(
            "meta pixel_id required for event_forward".to_string(),
        ));
    }
    let base = graph_base();
    let ver = graph_version(&batch.target, &batch.conn_config);
    let action_source = val_str(&batch.target, "action_source");
    let test_code = val_str(&batch.target, "test_event_code");
    let item_count = batch.events.len() as i32;
    let url = graph_url(&base, &ver, &format!("{pixel_id}/events"));
    let endpoint = pcommon::safe_url_no_query(&url);

    let mut built: Vec<Value> = Vec::new();
    let mut skipped: usize = 0;
    for ev in &batch.events {
        match build_capi_event(ev, &batch.target, &action_source) {
            Some(v) => built.push(v),
            None => skipped += 1,
        }
    }
    let mut failures: Vec<Value> = Vec::new();
    if skipped > 0 {
        push_failure(&mut failures, "no_user_identifier", skipped as i32, false);
    }
    let sample_event = built.first().cloned().unwrap_or(Value::Null);
    if built.is_empty() {
        return Ok(BatchOutcome {
            status_code: 200,
            provider_ref: None,
            item_count,
            success_count: 0,
            failed_count: item_count,
            failure_summary: Value::Array(failures),
            request_preview: json!({
                "method": "POST",
                "endpoint": endpoint,
                "event_count": 0,
                "test_event_code_set": !test_code.is_empty(),
                "sample_event": sample_event,
            }),
            response_preview: json!({}),
            target_updates: json!({}),
            new_credentials: None,
        });
    }

    let mut success_count: i32 = 0;
    let mut last_status: u16 = 200;
    let mut last_preview = json!({});
    let mut provider_ref: Option<String> = None;
    let mut last_retryable: Option<ProviderError> = None;

    for chunk in built.chunks(1000) {
        let mut body = json!({"data": chunk});
        if !test_code.is_empty() {
            body["test_event_code"] = json!(test_code);
        }
        let reply =
            match meta_send_json(client, &auth, reqwest::Method::POST, url.clone(), &body).await {
                Ok(r) => r,
                Err(e) => {
                    if e.is_auth_invalid() {
                        return Err(e);
                    }
                    let (reason, retriable) = error_reason_retriable(&e);
                    push_failure(&mut failures, &reason, chunk.len() as i32, retriable);
                    if matches!(
                        e,
                        ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)
                    ) {
                        last_retryable = Some(e);
                    }
                    continue;
                }
            };
        last_status = reply.status;
        last_preview = pcommon::capture_json(&reply.capture);
        if reply.ok {
            success_count += chunk.len() as i32;
            let parsed: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
            let trace = value_to_string(parsed.get("fbtrace_id"));
            if !trace.is_empty() {
                provider_ref = Some(trace);
            }
        } else {
            let e = map_meta_error(&reply, &auth.secret_refs());
            if e.is_auth_invalid() {
                return Err(e);
            }
            let (reason, retriable) = error_reason_retriable(&e);
            push_failure(&mut failures, &reason, chunk.len() as i32, retriable);
            if matches!(
                e,
                ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)
            ) {
                last_retryable = Some(e);
            }
        }
    }

    if success_count == 0 {
        if let Some(e) = last_retryable {
            return Err(e);
        }
    }
    let failed_count = item_count - success_count;
    Ok(BatchOutcome {
        status_code: last_status,
        provider_ref,
        item_count,
        success_count,
        failed_count,
        failure_summary: Value::Array(failures),
        request_preview: json!({
            "method": "POST",
            "endpoint": endpoint,
            "event_count": built.len(),
            "test_event_code_set": !test_code.is_empty(),
            "sample_event": sample_event,
        }),
        response_preview: last_preview,
        target_updates: json!({}),
        new_credentials: None,
    })
}

// ---------------------------------------------------------------------------
// Unsupported capabilities
// ---------------------------------------------------------------------------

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

    fn user(
        email: Option<&str>,
        phone: Option<&str>,
        external_id: Option<&str>,
    ) -> UserIdentifiers {
        UserIdentifiers {
            user_id: "u1".to_string(),
            email: email.map(str::to_string),
            phone: phone.map(str::to_string),
            external_id: external_id.map(str::to_string),
            attributes: json!({}),
        }
    }

    fn sample_event() -> EventItem {
        EventItem {
            event_id: "evt-1".to_string(),
            event_name: "Purchase".to_string(),
            occurred_at: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap_or_default(),
            user: Some(user(
                Some(" Ada@Example.COM "),
                Some("+44 20 7946 0018"),
                Some(" ext-9 "),
            )),
            properties: json!({
                "value": "12.50",
                "currency": "usd",
                "fbc": "fb.1.123",
                "content_ids": ["sku-1"],
                "email": "leak@example.com",
            }),
            event_source_url: None,
            ip_address: Some("203.0.113.7".to_string()),
            user_agent: Some("UA/1.0".to_string()),
            extra: json!({}),
        }
    }

    #[test]
    fn ad_account_normalization() {
        assert_eq!(normalize_ad_account_id("12345"), "act_12345");
        assert_eq!(normalize_ad_account_id("act_12345"), "act_12345");
        assert_eq!(normalize_ad_account_id("  678 "), "act_678");
        assert_eq!(normalize_ad_account_id(""), "");
    }

    #[test]
    fn appsecret_proof_vector() {
        // HMAC-SHA256(key="key", msg="The quick brown fox jumps over the lazy dog")
        assert_eq!(
            appsecret_proof("The quick brown fox jumps over the lazy dog", "key"),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
        assert_eq!(appsecret_proof("token", ""), "");
    }

    #[test]
    fn hashing_vectors() {
        // SHA-256("abc") well-known vector, via external_id (trim only).
        assert_eq!(
            hash_identifier("external_id", " abc ").unwrap_or_default(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // Email is lowercased + trimmed before hashing.
        assert_eq!(
            hash_identifier("email", "  A@Example.COM "),
            Some(pcommon::sha256_hex("a@example.com"))
        );
        // Phone keeps digits only.
        assert_eq!(
            hash_identifier("phone", "+44 (20) 7946"),
            Some(pcommon::sha256_hex("44207946"))
        );
        assert_eq!(hash_identifier("email", "   "), None);
        assert_eq!(hash_identifier("phone", "no digits"), None);
        assert_eq!(hash_identifier("external_id", "  "), None);
    }

    #[test]
    fn meta_error_classification() {
        let auth = classify_meta_error(400, Some(190), "OAuthException", "m".into(), None);
        assert!(auth.is_auth_invalid());
        let rate = classify_meta_error(400, Some(613), "", "m".into(), Some(9));
        assert!(matches!(rate, ProviderError::Retryable { .. }));
        assert_eq!(rate.retry_after_secs(), Some(9));
        let transient = classify_meta_error(400, Some(2), "", "m".into(), None);
        assert!(matches!(transient, ProviderError::Retryable { .. }));
        let fivexx = classify_meta_error(503, None, "", "m".into(), None);
        assert!(matches!(fivexx, ProviderError::Retryable { .. }));
        let perm = classify_meta_error(400, Some(100), "", "m".into(), None);
        assert!(!perm.is_auth_invalid());
        assert!(matches!(perm, ProviderError::Permanent { .. }));
    }

    #[test]
    fn audience_grouping_by_best_identifier() {
        let users = vec![
            user(Some("a@example.com"), Some("+15550001111"), Some("x1")),
            user(None, Some("+44 20 7946 0018"), None),
            user(None, None, Some("ext-2")),
            user(None, None, None),
        ];
        let priority = vec![
            "email".to_string(),
            "phone".to_string(),
            "external_id".to_string(),
        ];
        let (groups, skipped) = group_audience_users(&users, &priority);
        assert_eq!(skipped, 1);
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].schema, "EMAIL_SHA256");
        assert_eq!(groups[0].hashes.len(), 1);
        assert_eq!(groups[1].schema, "PHONE_SHA256");
        assert_eq!(groups[1].hashes.len(), 1);
        assert_eq!(groups[2].schema, "EXTERN_ID");
        assert_eq!(
            groups[2].hashes.first().cloned().unwrap_or_default(),
            pcommon::sha256_hex("ext-2")
        );
    }

    #[test]
    fn capi_event_shaping_and_no_plaintext() {
        let ev = sample_event();
        let built = build_capi_event(&ev, &json!({}), "website");
        assert!(built.is_some(), "expected a built CAPI event");
        let Some(event) = built else { return };
        assert_eq!(
            event.get("event_name").and_then(Value::as_str),
            Some("Purchase")
        );
        assert_eq!(event.get("event_id").and_then(Value::as_str), Some("evt-1"));
        assert_eq!(
            event.get("event_time").and_then(Value::as_i64),
            Some(1_700_000_000)
        );
        assert_eq!(
            event.get("action_source").and_then(Value::as_str),
            Some("website")
        );
        let ud = event.get("user_data").cloned().unwrap_or(Value::Null);
        assert_eq!(
            ud.get("em")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            vec![Value::String(pcommon::sha256_hex("ada@example.com"))]
        );
        assert_eq!(
            ud.get("ph")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            vec![Value::String(pcommon::sha256_hex("442079460018"))]
        );
        assert_eq!(
            ud.get("external_id")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            vec![Value::String(pcommon::sha256_hex("ext-9"))]
        );
        assert_eq!(ud.get("fbc").and_then(Value::as_str), Some("fb.1.123"));
        assert_eq!(
            ud.get("client_ip_address").and_then(Value::as_str),
            Some("203.0.113.7")
        );
        let cd = event.get("custom_data").cloned().unwrap_or(Value::Null);
        assert_eq!(cd.get("currency").and_then(Value::as_str), Some("USD"));
        assert_eq!(cd.get("value").and_then(Value::as_f64), Some(12.5));
        assert!(cd.get("email").is_none());
        let rendered = event.to_string();
        assert!(!rendered.contains("Ada@Example.COM"));
        assert!(!rendered.contains("ada@example.com"));
        assert!(!rendered.contains("leak@example.com"));
    }

    #[test]
    fn capi_event_without_user_data_is_filtered() {
        let bare = EventItem {
            event_id: "evt-2".to_string(),
            event_name: "PageView".to_string(),
            occurred_at: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap_or_default(),
            user: None,
            properties: json!({"value": 1}),
            event_source_url: None,
            ip_address: None,
            user_agent: None,
            extra: json!({}),
        };
        assert!(build_capi_event(&bare, &json!({}), "").is_none());
    }

    #[test]
    fn custom_data_param_mapping_skips_pii_keys() {
        let mut ev = sample_event();
        ev.properties = json!({"plan": "gold", "email": "leak@example.com"});
        let target = json!({"param_mapping": {"plan": "plan_tier", "email": "email"}});
        let cd = build_custom_data(&ev, &target);
        assert_eq!(cd.get("plan_tier").and_then(Value::as_str), Some("gold"));
        assert!(cd.get("email").is_none());
        assert_eq!(cd.len(), 1);
    }
}

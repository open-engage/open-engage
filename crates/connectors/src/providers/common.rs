//! Shared provider types and HTTP plumbing for third-party adapters.
//! Secrets are redacted from captures/errors and URLs are never included
//! in error strings (query strings may carry tokens).

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::{capture_response, ProviderResponseCapture};

pub const GRAPH_API_VERSION_DEFAULT: &str = "v25.0";

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum ProviderError {
    #[error("provider config: {0}")]
    Config(String),
    #[error("provider retryable ({status:?}): {message}")]
    Retryable {
        status: Option<u16>,
        message: String,
        retry_after_secs: Option<u64>,
    },
    #[error("provider permanent ({status:?}): {message}")]
    Permanent {
        status: Option<u16>,
        reason: String,
        message: String,
        auth_invalid: bool,
    },
    #[error("provider ambiguous: {0}")]
    Ambiguous(String),
}

impl ProviderError {
    pub fn is_auth_invalid(&self) -> bool {
        match self {
            ProviderError::Permanent { auth_invalid, .. } => *auth_invalid,
            _ => false,
        }
    }

    pub fn status_code(&self) -> Option<u16> {
        match self {
            ProviderError::Retryable { status, .. } => *status,
            ProviderError::Permanent { status, .. } => *status,
            _ => None,
        }
    }

    pub fn retry_after_secs(&self) -> Option<u64> {
        match self {
            ProviderError::Retryable {
                retry_after_secs, ..
            } => *retry_after_secs,
            _ => None,
        }
    }

    pub fn safe_message(&self) -> String {
        match self {
            ProviderError::Config(m) => m.clone(),
            ProviderError::Retryable { message, .. } => message.clone(),
            ProviderError::Permanent { message, .. } => message.clone(),
            ProviderError::Ambiguous(m) => m.clone(),
        }
    }
}

impl From<reqwest::Error> for ProviderError {
    fn from(e: reqwest::Error) -> Self {
        // Never leak the request URL (it may carry a token) into the message.
        let message = if e.is_timeout() {
            "provider request timed out".to_string()
        } else if e.is_connect() {
            "provider connection failed".to_string()
        } else if e.is_redirect() {
            "provider redirect blocked".to_string()
        } else {
            "provider request failed".to_string()
        };
        ProviderError::Retryable {
            status: e.status().map(|s| s.as_u16()),
            message,
            retry_after_secs: None,
        }
    }
}

/// Reserved attribute key used only by the engine's erasure-removal path.
/// Ordinary PII loading strips `__oe_` keys so ingested profile data can
/// never forge a hashed removal instruction.
pub const REMOVAL_HASHES_KEY: &str = "__oe_removal_hashes";

#[derive(Debug, Clone, PartialEq)]
pub struct UserIdentifiers {
    pub user_id: String,
    pub email: Option<String>,
    pub phone: Option<String>,
    pub external_id: Option<String>,
    pub attributes: Value,
}

impl UserIdentifiers {
    pub fn removal_hashes(&self) -> Option<&serde_json::Map<String, Value>> {
        self.attributes
            .get(REMOVAL_HASHES_KEY)
            .and_then(Value::as_object)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventItem {
    pub event_id: String,
    pub event_name: String,
    pub occurred_at: DateTime<Utc>,
    pub user: Option<UserIdentifiers>,
    pub properties: Value,
    pub event_source_url: Option<String>,
    pub ip_address: Option<String>,
    pub user_agent: Option<String>,
    pub extra: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudienceOp {
    Add,
    Remove,
    Replace,
}

#[derive(Debug, Clone)]
pub struct AudienceBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub op: AudienceOp,
    pub users: Vec<UserIdentifiers>,
    pub session_id: Option<i64>,
    pub estimated_total: i64,
    pub batch_seq: i64,
    pub last_batch_flag: bool,
    pub is_first_batch: bool,
}

#[derive(Debug, Clone)]
pub struct EventBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub events: Vec<EventItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOp {
    Upsert,
}

#[derive(Debug, Clone)]
pub struct RecordBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub op: RecordOp,
    pub users: Vec<UserIdentifiers>,
}

#[derive(Debug, Clone)]
pub struct NotificationBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub text: String,
    pub user_ids_sample: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct TestOutcome {
    pub ok: bool,
    pub latency_ms: i64,
    pub detail: String,
    pub provider_ref: Option<String>,
    pub new_credentials: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct BatchOutcome {
    pub status_code: u16,
    pub provider_ref: Option<String>,
    pub item_count: i32,
    pub success_count: i32,
    pub failed_count: i32,
    pub failure_summary: Value,
    pub request_preview: Value,
    pub response_preview: Value,
    pub target_updates: Value,
    pub new_credentials: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct HttpRequestSpec {
    pub method: reqwest::Method,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<Vec<u8>>,
    pub content_type: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub ok: bool,
    pub body: String,
    pub capture: ProviderResponseCapture,
    pub retry_after: Option<String>,
}

// ---------------------------------------------------------------------------
// Hashes / normalization
// ---------------------------------------------------------------------------

pub fn sha256_hex(input: &str) -> String {
    hex::encode(Sha256::digest(input.as_bytes()))
}

const MD5_S: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
    21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];
const MD5_K: [u32; 64] = [
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
];

pub fn md5_hex(data: &[u8]) -> String {
    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, part) in chunk.as_chunks::<4>().0.iter().enumerate().take(16) {
            m[i] = u32::from_le_bytes([part[0], part[1], part[2], part[3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b & c) | (!b & d), i)
            } else if i < 32 {
                ((d & b) | (!d & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | !d), (7 * i) % 16)
            };
            let sum = a.wrapping_add(f).wrapping_add(MD5_K[i]).wrapping_add(m[g]);
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(sum.rotate_left(MD5_S[i]));
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = Vec::with_capacity(16);
    for v in [a0, b0, c0, d0] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    hex::encode(out)
}

pub fn normalize_email(email: &str) -> String {
    email.trim().to_lowercase()
}

pub fn normalize_email_google(email: &str) -> String {
    let normalized = normalize_email(email);
    let Some((local, domain)) = normalized.split_once('@') else {
        return normalized;
    };
    let domain = if domain == "googlemail.com" {
        "gmail.com"
    } else {
        domain
    };
    if domain == "gmail.com" {
        let no_plus = local.split('+').next().unwrap_or(local);
        let no_dots: String = no_plus.chars().filter(|ch| *ch != '.').collect();
        format!("{no_dots}@{domain}")
    } else {
        format!("{local}@{domain}")
    }
}

pub fn normalize_phone_digits(phone: &str) -> String {
    let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
    digits.strip_prefix("00").unwrap_or(&digits).to_string()
}

pub fn identifier_for_user(
    user: &UserIdentifiers,
    priority: &[String],
) -> Option<(String, String)> {
    let default_priority: [&str; 3] = ["email", "phone", "external_id"];
    let keys: Vec<&str> = if priority.is_empty() {
        default_priority.to_vec()
    } else {
        priority.iter().map(String::as_str).collect()
    };
    for kind in keys {
        let raw = match kind {
            "email" => user.email.as_deref(),
            "phone" => user.phone.as_deref(),
            "external_id" => user.external_id.as_deref(),
            _ => None,
        };
        if let Some(value) = raw {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some((kind.to_string(), trimmed.to_string()));
            }
        }
    }
    None
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_lowercase();
    lower.contains("email")
        || lower.contains("phone")
        || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.starts_with("__oe_")
}

pub fn non_pii_props(props: &Value, max_keys: usize, max_str_len: usize) -> Value {
    let Some(obj) = props.as_object() else {
        return Value::Object(Map::new());
    };
    let mut out = Map::new();
    for (key, value) in obj {
        if out.len() >= max_keys {
            break;
        }
        if is_sensitive_key(key) {
            continue;
        }
        let kept = match value {
            Value::String(s) => Value::String(s.chars().take(max_str_len).collect()),
            Value::Bool(_) | Value::Number(_) => value.clone(),
            Value::Array(arr) => {
                let mut scalars = Vec::new();
                for item in arr.iter().take(20) {
                    match item {
                        Value::String(s) => {
                            scalars.push(Value::String(s.chars().take(max_str_len).collect()));
                        }
                        Value::Bool(_) | Value::Number(_) => scalars.push(item.clone()),
                        _ => {}
                    }
                }
                Value::Array(scalars)
            }
            _ => continue,
        };
        out.insert(key.clone(), kept);
    }
    Value::Object(out)
}

pub fn redact_secrets(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if secret.chars().count() >= 4 {
            out = out.replace(secret, "[redacted]");
        }
    }
    out
}

pub fn safe_url_no_query(url: &str) -> String {
    let Ok(parsed) = url::Url::parse(url) else {
        return String::new();
    };
    let host = parsed.host_str().unwrap_or_default();
    if host.is_empty() {
        return String::new();
    }
    let port_suffix = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    format!(
        "{}://{}{}{}",
        parsed.scheme(),
        host,
        port_suffix,
        parsed.path()
    )
}

pub fn capture_json(c: &ProviderResponseCapture) -> Value {
    let mut headers = Map::new();
    for (k, v) in &c.headers {
        headers.insert(k.clone(), Value::String(v.clone()));
    }
    serde_json::json!({
        "status_code": c.status_code,
        "headers": Value::Object(headers),
        "body": c.body,
        "truncated": c.truncated,
    })
}

// ---------------------------------------------------------------------------
// HTTP execution / error classification
// ---------------------------------------------------------------------------

pub async fn execute_request(
    client: &reqwest::Client,
    spec: &HttpRequestSpec,
    secrets: &[&str],
) -> Result<HttpReply, ProviderError> {
    let mut request = client.request(spec.method.clone(), &spec.url);
    for (name, value) in &spec.headers {
        request = request.header(name.as_str(), value.as_str());
    }
    let has_content_type = spec
        .headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("content-type"));
    if !has_content_type {
        if let Some(ct) = &spec.content_type {
            request = request.header(reqwest::header::CONTENT_TYPE, ct.as_str());
        }
    }
    if let Some(body) = &spec.body {
        request = request.body(body.clone());
    }
    let response = request.send().await.map_err(ProviderError::from)?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let retry_after = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let raw = response.text().await.map_err(ProviderError::from)?;
    let body_for_capture: String = raw.chars().take(16_384).collect();
    let redacted = redact_secrets(&body_for_capture, secrets);
    let mut capture = capture_response(status, &headers, &redacted);
    for value in capture.headers.values_mut() {
        *value = redact_secrets(value, secrets);
    }
    let body: String = raw.chars().take(1_048_576).collect();
    Ok(HttpReply {
        ok: (200..=299).contains(&status),
        status,
        body,
        capture,
        retry_after,
    })
}

fn parse_retry_after_secs(retry_after: Option<&str>, parsed: Option<&Value>) -> Option<u64> {
    if let Some(raw) = retry_after {
        if let Ok(n) = raw.trim().parse::<u64>() {
            return Some(n);
        }
    }
    let v = parsed?;
    for key in ["retry_after", "retry_after_secs"] {
        match v.get(key) {
            Some(Value::Number(n)) => {
                if let Some(u) = n.as_u64() {
                    return Some(u);
                }
            }
            Some(Value::String(s)) => {
                if let Ok(u) = s.trim().parse::<u64>() {
                    return Some(u);
                }
            }
            _ => {}
        }
    }
    None
}

pub fn classify_http_error(
    status: u16,
    retry_after: Option<&str>,
    body_text: &str,
    secrets: &[&str],
) -> ProviderError {
    let parsed: Option<Value> = serde_json::from_str(body_text).ok();
    let raw_message = parsed
        .as_ref()
        .and_then(|v| {
            v.get("error")
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .or_else(|| v.get("message").and_then(Value::as_str))
                .or_else(|| v.get("error").and_then(Value::as_str))
                .or_else(|| v.get("error_message").and_then(Value::as_str))
                .map(str::to_string)
        })
        .unwrap_or_else(|| body_text.chars().take(300).collect());
    let redacted = redact_secrets(&raw_message, secrets);
    let message: String = redacted.chars().take(400).collect();
    let retry_secs = parse_retry_after_secs(retry_after, parsed.as_ref());
    match status {
        429 => ProviderError::Retryable {
            status: Some(status),
            message,
            retry_after_secs: retry_secs,
        },
        408 | 409 | 425 | 500..=599 => ProviderError::Retryable {
            status: Some(status),
            message,
            retry_after_secs: retry_secs,
        },
        401 => ProviderError::Permanent {
            status: Some(status),
            reason: "auth_invalid".to_string(),
            message,
            auth_invalid: true,
        },
        403 => ProviderError::Permanent {
            status: Some(status),
            reason: "forbidden".to_string(),
            message,
            auth_invalid: true,
        },
        _ => ProviderError::Permanent {
            status: Some(status),
            reason: "invalid_request".to_string(),
            message,
            auth_invalid: false,
        },
    }
}

pub fn multipart_file_body(
    boundary: &str,
    text_fields: &[(&str, &str)],
    file_field: &str,
    file_name: &str,
    file_bytes: &[u8],
) -> (String, Vec<u8>) {
    let mut body: Vec<u8> = Vec::new();
    for (key, value) in text_fields {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{value}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{file_field}\"; filename=\"{file_name}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(file_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), body)
}

pub fn env_base_url(env_key: &str, default: &str) -> String {
    let from_env = std::env::var(env_key)
        .ok()
        .map(|v| v.trim().trim_end_matches('/').to_string())
        .filter(|v| !v.is_empty());
    from_env.unwrap_or_else(|| default.trim_end_matches('/').to_string())
}

pub fn batch_size(provider: &str, kind: &str) -> usize {
    match (provider, kind) {
        ("meta", "audience") => 2500,
        ("meta", "event") => 200,
        ("google_ads", "audience") => 5000,
        ("tiktok", "audience") => 5000,
        ("tiktok", "event") => 20,
        ("google_analytics", "event") => 25,
        ("hubspot", "record") => 100,
        ("mailchimp", "audience") => 25,
        ("slack", "notification") => 10,
        _ => 100,
    }
}

pub fn flow_matches_event(target: &Value, event_type: &str) -> bool {
    if let Some(arr) = target.get("event_names").and_then(Value::as_array) {
        if !arr.is_empty() {
            return arr.iter().any(|v| v.as_str() == Some(event_type));
        }
    }
    if let Some(obj) = target.get("event_mappings").and_then(Value::as_object) {
        if !obj.is_empty() {
            return obj.contains_key(event_type);
        }
    }
    true
}

pub fn map_event_name(target: &Value, original: &str) -> String {
    target
        .get("event_mappings")
        .and_then(|m| m.get(original))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| original.to_string())
}

pub fn render_template(tpl: &str, vars: &Value) -> String {
    let mut out = String::with_capacity(tpl.len());
    let mut rest = tpl;
    loop {
        let Some(start) = rest.find("{{") else {
            out.push_str(rest);
            break;
        };
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            out.push_str(&rest[start..]);
            break;
        };
        let key = after[..end].trim();
        match vars.get(key) {
            Some(Value::String(s)) => out.push_str(s),
            Some(Value::Number(n)) => out.push_str(&n.to_string()),
            Some(Value::Bool(b)) => out.push_str(&b.to_string()),
            _ => {}
        }
        rest = &after[end + 2..];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_known_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            md5_hex(b"The quick brown fox jumps over the lazy dog"),
            "9e107d9d372bb6826bd81d3542a419d6"
        );
    }

    #[test]
    fn email_phone_normalization() {
        assert_eq!(normalize_email("  A@Example.COM "), "a@example.com");
        assert_eq!(
            normalize_email_google("John.Doe+tag@googlemail.com"),
            "johndoe@gmail.com"
        );
        assert_eq!(
            normalize_phone_digits("+44 (0)20 7946 0018"),
            "4402079460018"
        );
        assert_eq!(normalize_phone_digits("0044 20 7946"), "44207946");
    }

    #[test]
    fn classify_maps_statuses() {
        let e = classify_http_error(
            401,
            None,
            "{\"error\":{\"message\":\"bad token xyz\"}}",
            &["xyz"],
        );
        assert!(e.is_auth_invalid());
        assert_eq!(e.status_code(), Some(401));
        let r = classify_http_error(429, Some("42"), "slow down", &[]);
        assert_eq!(r.retry_after_secs(), Some(42));
        let p = classify_http_error(400, None, "nope", &[]);
        assert!(!p.is_auth_invalid());
    }

    #[test]
    fn template_and_event_matching() {
        let vars = serde_json::json!({"name": "Ada", "n": 3});
        assert_eq!(
            render_template("hi {{ name }} {{n}} {{missing}}!", &vars),
            "hi Ada 3 !"
        );
        let target = serde_json::json!({"event_names": ["Purchase"]});
        assert!(flow_matches_event(&target, "Purchase"));
        assert!(!flow_matches_event(&target, "PageView"));
        let mapped = serde_json::json!({"event_mappings": {"order_completed": "Purchase"}});
        assert_eq!(map_event_name(&mapped, "order_completed"), "Purchase");
        assert_eq!(map_event_name(&mapped, "other"), "other");
    }
}

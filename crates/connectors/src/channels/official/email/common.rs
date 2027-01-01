//! Shared helpers for the official email adapters (SendGrid, Mailgun,
//! Postmark, Resend). Validation, transport, redaction and callback helpers
//! live here so provider modules only hold provider-specific mappings.

use std::time::Instant;

use base64::Engine;
use chrono::{DateTime, SecondsFormat, Utc};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::channels::credentials::{redact_text, secret_strings_in};
use crate::channels::http::{
    read_bounded_body, retry_after_from_headers, truncate_error_text, DEFAULT_MAX_RESPONSE_BYTES,
};
use crate::channels::types::{
    CallbackAuth, ChannelMessage, FieldSpec, NonDestructiveTest, ProviderError, ProviderLogo,
    TestOutcome,
};
use crate::webhooks::constant_time_eq_pub;
use crate::ProviderResponseCapture;

pub const CALLBACK_SIGNATURE_INVALID: &str = "callback_signature_invalid";
pub const INVALID_CALLBACK_PAYLOAD: &str = "invalid_callback_payload";
pub const MAX_RETRY_AFTER_SECS: u64 = 3600;

type HmacSha256 = Hmac<Sha256>;

// ---------------------------------------------------------------------------
// Manifest helpers
// ---------------------------------------------------------------------------

pub fn logo(key: &str, alt: &str) -> ProviderLogo {
    ProviderLogo {
        key: key.into(),
        src: format!("/provider-logos/{key}.svg"),
        alt: alt.into(),
        background: Some("light".into()),
        dark: None,
    }
}

pub fn boolean_field(key: &str, label: &str) -> FieldSpec {
    FieldSpec {
        kind: "boolean".into(),
        default: Some(Value::Bool(false)),
        ..FieldSpec::text(key, label, false)
    }
}

pub fn textarea_field(key: &str, label: &str) -> FieldSpec {
    FieldSpec {
        kind: "textarea".into(),
        ..FieldSpec::text(key, label, false)
    }
}

pub fn defaulted_text_field(key: &str, label: &str, default: &str) -> FieldSpec {
    FieldSpec {
        default: Some(Value::String(default.into())),
        ..FieldSpec::text(key, label, false)
    }
}

pub fn helped(mut field: FieldSpec, help: &str) -> FieldSpec {
    field.help = Some(help.into());
    field
}

// ---------------------------------------------------------------------------
// Config field validation
// ---------------------------------------------------------------------------

pub fn require_object(value: &Value, label: &str) -> Result<(), ProviderError> {
    if value.is_null() || value.is_object() {
        Ok(())
    } else {
        Err(ProviderError::config(format!(
            "{label} must be a JSON object"
        )))
    }
}

fn reject_control(text: &str, label: &str) -> Result<(), ProviderError> {
    if text.chars().any(char::is_control) {
        return Err(ProviderError::config(format!(
            "{label} contains invalid control characters"
        )));
    }
    Ok(())
}

pub fn required_string(value: &Value, key: &str, label: &str) -> Result<String, ProviderError> {
    let Some(raw) = value.get(key).and_then(Value::as_str) else {
        return Err(ProviderError::config(format!("{label} is required")));
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProviderError::config(format!("{label} is required")));
    }
    reject_control(trimmed, label)?;
    Ok(trimmed.to_string())
}

pub fn optional_string(
    value: &Value,
    key: &str,
    label: &str,
) -> Result<Option<String>, ProviderError> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            reject_control(trimmed, label)?;
            Ok(Some(trimmed.to_string()))
        }
        Some(_) => Err(ProviderError::config(format!("{label} must be a string"))),
    }
}

/// Read a multiline public text block (PEM/base64 keys). Whitespace and line
/// breaks are allowed because the value is never sent as an HTTP header.
pub fn optional_text_string(
    value: &Value,
    key: &str,
    label: &str,
) -> Result<Option<String>, ProviderError> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            Ok(Some(trimmed.to_string()))
        }
        Some(_) => Err(ProviderError::config(format!("{label} must be a string"))),
    }
}

pub fn optional_bool(value: &Value, key: &str, label: &str) -> Result<bool, ProviderError> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(Value::String(raw)) => match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "" | "false" | "0" | "no" => Ok(false),
            _ => Err(ProviderError::config(format!("{label} must be a boolean"))),
        },
        Some(_) => Err(ProviderError::config(format!("{label} must be a boolean"))),
    }
}

pub fn normalize_base_url(raw: &str, label: &str) -> Result<String, ProviderError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(ProviderError::config(format!("{label} is not a valid URL")));
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|_| ProviderError::config(format!("{label} is not a valid URL")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ProviderError::config(format!(
            "{label} must use http or https"
        )));
    }
    if parsed.host_str().is_none() || !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ProviderError::config(format!(
            "{label} is not a valid provider URL"
        )));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(ProviderError::config(format!(
            "{label} must not contain a query or fragment"
        )));
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

pub fn resolve_base_url(
    default_url: &str,
    override_url: Option<&str>,
) -> Result<String, ProviderError> {
    match override_url {
        Some(raw) => normalize_base_url(raw, "endpoint_url"),
        None => Ok(default_url.trim_end_matches('/').to_string()),
    }
}

pub fn lookup_region(
    region: &str,
    allowed: &[(&str, &str)],
    provider: &str,
) -> Result<String, ProviderError> {
    allowed
        .iter()
        .find(|(key, _)| *key == region)
        .map(|(_, base)| (*base).to_string())
        .ok_or_else(|| ProviderError::config(format!("unsupported {provider} region '{region}'")))
}

pub fn validate_domain(raw: &str, label: &str) -> Result<String, ProviderError> {
    let domain = raw.trim();
    let valid_chars = domain
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
    if domain.is_empty()
        || domain.len() > 253
        || !valid_chars
        || domain.starts_with('.')
        || domain.ends_with('.')
    {
        return Err(ProviderError::config(format!(
            "{label} is not a valid domain"
        )));
    }
    Ok(domain.to_string())
}

// ---------------------------------------------------------------------------
// Mailboxes and message validation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mailbox {
    pub email: String,
    pub name: Option<String>,
}

fn validate_email_addr(raw: &str, label: &str) -> Result<String, ProviderError> {
    let addr = raw.trim();
    let invalid_chars = addr
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '<' | '>' | ',' | ';'));
    if addr.is_empty() || addr.len() > 320 || invalid_chars {
        return Err(ProviderError::config(format!(
            "{label} is not a valid email address"
        )));
    }
    let Some((local, domain)) = addr.split_once('@') else {
        return Err(ProviderError::config(format!(
            "{label} is not a valid email address"
        )));
    };
    if local.is_empty()
        || domain.is_empty()
        || domain.contains('@')
        || !domain.contains('.')
        || domain.starts_with('.')
        || domain.ends_with('.')
    {
        return Err(ProviderError::config(format!(
            "{label} is not a valid email address"
        )));
    }
    Ok(addr.to_string())
}

fn validate_display_name(raw: &str, label: &str) -> Result<String, ProviderError> {
    let name = raw.trim();
    if name
        .chars()
        .any(|c| c.is_control() || matches!(c, '<' | '>'))
    {
        return Err(ProviderError::config(format!(
            "{label} display name is invalid"
        )));
    }
    Ok(name.to_string())
}

pub fn parse_mailbox(raw: &str, label: &str) -> Result<Mailbox, ProviderError> {
    let trimmed = raw.trim();
    if trimmed.chars().any(char::is_control) {
        return Err(ProviderError::config(format!(
            "{label} contains invalid control characters"
        )));
    }
    if let Some(start) = trimmed.rfind('<') {
        if trimmed.ends_with('>') && start + 1 < trimmed.len() - 1 {
            let email = validate_email_addr(&trimmed[start + 1..trimmed.len() - 1], label)?;
            let raw_name = trimmed[..start].trim().trim_matches('"').trim();
            let name = if raw_name.is_empty() {
                None
            } else {
                Some(validate_display_name(raw_name, label)?)
            };
            return Ok(Mailbox { email, name });
        }
    }
    let email = validate_email_addr(trimmed, label)?;
    Ok(Mailbox { email, name: None })
}

pub fn config_mailbox(
    email: &str,
    name: Option<&str>,
    label: &str,
) -> Result<Mailbox, ProviderError> {
    let email = validate_email_addr(email, label)?;
    let name = match name {
        Some(raw) if !raw.trim().is_empty() => Some(validate_display_name(raw, label)?),
        _ => None,
    };
    Ok(Mailbox { email, name })
}

pub fn format_mailbox(mailbox: &Mailbox) -> String {
    match mailbox.name.as_deref() {
        Some(name) if !name.is_empty() => format!("{name} <{}>", mailbox.email),
        _ => mailbox.email.clone(),
    }
}

#[derive(Debug)]
pub struct ValidatedMessage {
    pub message_id: String,
    pub recipient: Mailbox,
    pub from: Mailbox,
    pub subject: String,
    pub text: Option<String>,
    pub html: Option<String>,
    /// Ready-to-send `List-Unsubscribe` value (`<https://...>`).
    pub unsubscribe_header: Option<String>,
    pub tags: Vec<(String, String)>,
}

fn sanitize_subject(raw: &str) -> Result<String, ProviderError> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let cleaned = cleaned.trim().to_string();
    if cleaned.is_empty() {
        return Err(ProviderError::config("email subject is required"));
    }
    Ok(cleaned)
}

fn list_unsubscribe_value(raw: &str) -> Result<String, ProviderError> {
    if raw.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(ProviderError::config("unsubscribe_url is not a valid URL"));
    }
    let parsed = url::Url::parse(raw)
        .map_err(|_| ProviderError::config("unsubscribe_url is not a valid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ProviderError::config(
            "unsubscribe_url must use http or https",
        ));
    }
    Ok(format!("<{raw}>"))
}

pub fn resolve_message(
    msg: &ChannelMessage,
    config_from: &Mailbox,
) -> Result<ValidatedMessage, ProviderError> {
    let message_id = msg.message_id.trim();
    if message_id.is_empty() {
        return Err(ProviderError::config("message_id is required"));
    }
    if message_id.chars().any(char::is_control) {
        return Err(ProviderError::config(
            "message_id contains invalid control characters",
        ));
    }
    let recipient = parse_mailbox(&msg.to, "recipient")?;
    let from = match msg.from.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => parse_mailbox(raw, "from address")?,
        None => config_from.clone(),
    };
    let Some(subject_raw) = msg.subject.as_deref() else {
        return Err(ProviderError::config("email subject is required"));
    };
    let subject = sanitize_subject(subject_raw)?;
    let text = msg
        .body
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string);
    let html = msg
        .html
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string);
    if text.is_none() && html.is_none() {
        return Err(ProviderError::config("email body or html is required"));
    }
    let unsubscribe_header = match msg
        .unsubscribe_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(list_unsubscribe_value(raw)?),
        None => None,
    };
    Ok(ValidatedMessage {
        message_id: message_id.to_string(),
        recipient,
        from,
        subject,
        text,
        html,
        unsubscribe_header,
        tags: msg.tags.clone(),
    })
}

// ---------------------------------------------------------------------------
// Redaction, HTTP transport and capture
// ---------------------------------------------------------------------------

pub fn config_secrets(public: &Value, credentials: &Value) -> Vec<String> {
    let mut secrets = secret_strings_in(credentials);
    secrets.extend(secret_strings_in(public));
    secrets.sort();
    secrets.dedup();
    secrets
}

pub fn safe_text(raw: &str, secrets: &[String]) -> String {
    truncate_error_text(&redact_text(raw, secrets), 300)
}

pub fn header_string(headers: &reqwest::header::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub struct HttpResult {
    pub status: u16,
    pub headers: reqwest::header::HeaderMap,
    pub retry_after: Option<u64>,
    pub body: Vec<u8>,
    pub safe_text: String,
    pub capture: ProviderResponseCapture,
}

fn map_transport_error(err: reqwest::Error, secrets: &[String], is_send: bool) -> ProviderError {
    let timed_out = err.is_timeout();
    let detail = safe_text(&err.without_url().to_string(), secrets);
    if is_send && timed_out {
        ProviderError::ambiguous(format!("provider request timed out: {detail}"))
    } else if is_send {
        ProviderError::retryable(format!("provider request failed: {detail}"), None)
    } else {
        ProviderError::retryable(format!("provider probe failed: {detail}"), None)
    }
}

async fn collect_response(
    response: reqwest::Response,
    secrets: &[String],
) -> Result<HttpResult, ProviderError> {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let retry_after = retry_after_from_headers(&headers).map(|secs| secs.min(MAX_RETRY_AFTER_SECS));
    let (body, _truncated) = read_bounded_body(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
    let raw_text = String::from_utf8_lossy(&body);
    let redacted = redact_text(&raw_text, secrets);
    let capture = crate::capture_response(status, &headers, &redacted);
    Ok(HttpResult {
        status,
        headers,
        retry_after,
        body,
        safe_text: redacted,
        capture,
    })
}

pub async fn execute_send(
    request: reqwest::RequestBuilder,
    secrets: &[String],
) -> Result<HttpResult, ProviderError> {
    let response = request
        .send()
        .await
        .map_err(|err| map_transport_error(err, secrets, true))?;
    collect_response(response, secrets).await
}

pub async fn execute_probe(
    request: reqwest::RequestBuilder,
    secrets: &[String],
) -> Result<HttpResult, ProviderError> {
    let response = request
        .send()
        .await
        .map_err(|err| map_transport_error(err, secrets, false))?;
    collect_response(response, secrets).await
}

pub fn is_success(status: u16) -> bool {
    (200..300).contains(&status)
}

// ---------------------------------------------------------------------------
// Probes, callbacks, crypto and timestamps
// ---------------------------------------------------------------------------

pub fn probe_ok(detail: &str, started: Instant) -> TestOutcome {
    TestOutcome::ok(
        NonDestructiveTest::ApiProbe,
        detail,
        started.elapsed().as_millis() as u64,
    )
}

pub fn callback_invalid(message: impl Into<String>) -> ProviderError {
    ProviderError::permanent(CALLBACK_SIGNATURE_INVALID, message)
}

pub fn callback_payload_invalid(message: impl Into<String>) -> ProviderError {
    ProviderError::permanent(INVALID_CALLBACK_PAYLOAD, message)
}

pub fn callback_verified(mechanism: &str, detail: Option<&str>) -> CallbackAuth {
    CallbackAuth {
        verified: true,
        mechanism: mechanism.into(),
        detail: detail.map(str::to_string),
    }
}

pub fn basic_auth_value(username: &str, password: &str) -> String {
    let encoded = base64::engine::general_purpose::STANDARD
        .encode(format!("{username}:{password}").as_bytes());
    format!("Basic {encoded}")
}

fn decode_basic_auth(header: &str) -> Option<Vec<u8>> {
    let (scheme, encoded) = header.trim().split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .ok()
}

pub fn basic_auth_matches(header: &str, username: &str, password: &str) -> bool {
    let Some(provided) = decode_basic_auth(header) else {
        return false;
    };
    let expected = format!("{username}:{password}");
    constant_time_eq_pub(&provided, expected.as_bytes())
}

pub fn hmac_sha256_bytes(secret: &[u8], payload: &[u8]) -> Result<Vec<u8>, ProviderError> {
    let mut mac = HmacSha256::new_from_slice(secret)
        .map_err(|_| callback_invalid("failed to initialize webhook HMAC"))?;
    mac.update(payload);
    Ok(mac.finalize().into_bytes().to_vec())
}

pub fn hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> Result<String, ProviderError> {
    Ok(hex::encode(hmac_sha256_bytes(secret, payload)?))
}

pub fn stable_event_id(prefix: &str, parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0u8]);
    }
    format!("{prefix}:{}", hex::encode(hasher.finalize()))
}

pub fn now_unix_secs() -> i64 {
    Utc::now().timestamp()
}

/// Parse a webhook timestamp header into Unix seconds. Accepts seconds and
/// millisecond timestamps (normalized to seconds for the replay window).
pub fn parse_replay_timestamp(raw: &str) -> Option<i64> {
    let value = raw.trim().parse::<i64>().ok()?;
    if value <= 0 {
        return None;
    }
    if value >= 100_000_000_000 {
        Some(value / 1000)
    } else {
        Some(value)
    }
}

pub fn within_replay_window(timestamp_secs: i64, tolerance_secs: i64) -> bool {
    let now = now_unix_secs();
    (i128::from(now) - i128::from(timestamp_secs)).abs() <= i128::from(tolerance_secs)
}

pub fn unix_timestamp_to_iso(timestamp_secs: i64) -> Option<String> {
    DateTime::<Utc>::from_timestamp(timestamp_secs, 0)
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true))
}

/// Convert JSON event timestamps (Unix seconds/float or ISO strings) to a
/// normalized timestamp string.
pub fn event_timestamp(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Number(number) => {
            let secs = number
                .as_i64()
                .or_else(|| number.as_f64().map(|f| f.floor() as i64))?;
            unix_timestamp_to_iso(secs)
        }
        Value::String(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(secs) = trimmed.parse::<i64>() {
                return unix_timestamp_to_iso(secs);
            }
            if let Ok(secs) = trimmed.parse::<f64>() {
                return unix_timestamp_to_iso(secs.floor() as i64);
            }
            Some(trimmed.to_string())
        }
        _ => None,
    }
}

pub fn scalar_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(raw) if !raw.trim().is_empty() => Some(raw.trim().to_string()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(flag) => Some(flag.to_string()),
        _ => None,
    }
}

//! Shared helpers for the official SMS adapters (W8B).

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::channels::credentials::{first_str, redact_text, secret_strings_in};
use crate::channels::http::{
    read_bounded_body, retry_after_from_headers, truncate_error_text, DEFAULT_MAX_RESPONSE_BYTES,
};
use crate::channels::types::{
    classify_http_status, ProviderContext, ProviderError, ProviderLogo, RawCallback,
};

pub(super) fn require_object(value: &Value, label: &str) -> Result<(), ProviderError> {
    if value.is_null() || value.is_object() {
        Ok(())
    } else {
        Err(ProviderError::config(format!(
            "{label} must be a JSON object"
        )))
    }
}

pub(super) fn public_str(public: &Value, credentials: &Value, keys: &[&str]) -> Option<String> {
    first_str(public, keys).or_else(|| first_str(credentials, keys))
}

pub(super) fn secret_str(credentials: &Value, keys: &[&str]) -> Option<String> {
    first_str(credentials, keys)
}

pub(super) fn logo(key: &str, alt: &str) -> ProviderLogo {
    ProviderLogo {
        key: key.into(),
        src: format!("/provider-logos/{key}.svg"),
        alt: alt.into(),
        background: Some("#FFFFFF".into()),
        dark: None,
    }
}

/// Vonage numbers are sent without a leading `+` or `00`; alphanumeric
/// sender IDs are left untouched.
pub(super) fn normalize_vonage_number(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix('+') {
        rest.to_string()
    } else if let Some(rest) = trimmed.strip_prefix("00") {
        rest.to_string()
    } else {
        trimmed.to_string()
    }
}

/// Map an inbound SMS body to a normalized opt-out/opt-in event type.
pub(super) fn keyword_event_type(text: &str) -> Option<&'static str> {
    let token = text.split_whitespace().next()?.to_ascii_uppercase();
    match token.as_str() {
        "STOP" | "STOPALL" | "UNSUBSCRIBE" | "CANCEL" | "END" | "QUIT" | "UNSUB" => Some("opt_out"),
        "START" | "UNSTOP" => Some("opt_in"),
        _ => None,
    }
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub(super) fn fallback_event_id(req: &RawCallback) -> String {
    let mut input = req.body.clone();
    input.extend_from_slice(req.path.as_bytes());
    for (key, value) in &req.query {
        input.extend_from_slice(key.as_bytes());
        input.extend_from_slice(value.as_bytes());
    }
    let hash = sha256_hex(&input);
    format!("callback-{}", &hash[..32])
}

pub(super) fn redaction_secrets(credentials: &Value, extra: &[String]) -> Vec<String> {
    let mut secrets = secret_strings_in(credentials);
    secrets.extend(extra.iter().filter(|s| !s.is_empty()).cloned());
    secrets.sort();
    secrets.dedup();
    secrets
}

pub(super) fn callback_url(
    ctx: &ProviderContext<'_>,
    public: &Value,
    status_callback: Option<&str>,
) -> Option<String> {
    status_callback
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| public_str(public, ctx.credentials, &["status_callback_url"]))
        .or_else(|| {
            if ctx.callback_base_url.trim().is_empty() {
                None
            } else {
                Some(format!(
                    "{}/webhooks/providers/{}/{}",
                    ctx.callback_base_url.trim_end_matches('/'),
                    ctx.provider_key,
                    ctx.connection_id
                ))
            }
        })
}

pub(super) struct CapturedResponse {
    pub status: u16,
    pub retry_after: Option<u64>,
    pub body: Vec<u8>,
    pub safe_text: String,
    pub capture: crate::ProviderResponseCapture,
}

pub(super) async fn read_captured(
    response: reqwest::Response,
    secrets: &[String],
) -> Result<CapturedResponse, ProviderError> {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let retry_after = retry_after_from_headers(&headers);
    let (body, truncated) = read_bounded_body(response, DEFAULT_MAX_RESPONSE_BYTES).await?;
    let raw_text = String::from_utf8_lossy(&body).to_string();
    let safe_text = redact_text(&raw_text, secrets);
    let mut capture = crate::capture_response(status, &headers, &safe_text);
    capture.truncated |= truncated;
    Ok(CapturedResponse {
        status,
        retry_after,
        body: body.to_vec(),
        safe_text,
        capture,
    })
}

pub(super) fn request_error(
    provider: &str,
    err: reqwest::Error,
    secrets: &[String],
) -> ProviderError {
    let timed_out = err.is_timeout();
    let safe = truncate_error_text(&redact_text(&err.without_url().to_string(), secrets), 300);
    if timed_out {
        ProviderError::ambiguous(format!("{provider} request timed out: {safe}"))
    } else {
        ProviderError::retryable(format!("{provider} request failed: {safe}"), None)
    }
}

pub(super) fn http_error(
    provider: &str,
    captured: &CapturedResponse,
    detail: Option<&str>,
    secrets: &[String],
) -> ProviderError {
    let raw = detail
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(captured.safe_text.as_str());
    let safe = truncate_error_text(&redact_text(raw, secrets), 300);
    let message = if safe.is_empty() {
        format!("{provider} returned HTTP {}", captured.status)
    } else {
        format!("{provider} returned HTTP {}: {safe}", captured.status)
    };
    classify_http_status(captured.status, captured.retry_after, message, true)
}

pub(super) fn scalar_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn nested_error_text(value: &Value) -> Option<String> {
    match value {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Object(map) => {
            for key in [
                "detail",
                "title",
                "message",
                "reason",
                "description",
                "error",
            ] {
                if let Some(text) = map.get(key).and_then(nested_error_text) {
                    return Some(text);
                }
            }
            None
        }
        _ => None,
    }
}

pub(super) fn json_error_detail(body: &[u8], fields: &[&str]) -> Option<String> {
    let parsed: Value = serde_json::from_slice(body).ok()?;
    let mut parts: Vec<String> = Vec::new();
    for field in fields {
        if let Some(text) = parsed.get(*field).and_then(nested_error_text) {
            if !parts.iter().any(|existing| existing == &text) {
                parts.push(text);
            }
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(": "))
    }
}

pub(super) fn invalid_signature(message: impl Into<String>) -> ProviderError {
    ProviderError::permanent("callback_signature_invalid", message)
}

pub(super) fn invalid_payload(message: impl Into<String>) -> ProviderError {
    ProviderError::permanent("invalid_callback_payload", message)
}

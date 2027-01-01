//! Central PII/secret redaction and claim-check policy for INT-001 ledger
//! persistence (payload_ref, response excerpts, receipt payloads, last_error,
//! disposition reason/batch_ref and audit payloads).
//!
//! Structured request payloads are claim-checked: sensitive/PII/body keys and
//! secret-looking string values are rejected before persistence. Free-text
//! metadata and provider receipt payloads are redacted in place so evidence is
//! retained without storing direct PII or credentials.

use serde_json::{Map, Value};

pub const REDACTED: &str = "[REDACTED]";

const SENSITIVE_KEY_PHRASES: &[&str] = &[
    "api_key",
    "apikey",
    "private_key",
    "access_key",
    "secret_key",
    "credit_card",
    "card_number",
    "social_security",
    "national_id",
    "date_of_birth",
    "phone_number",
    "email_address",
    "access_token",
    "refresh_token",
    "auth_token",
    "session_id",
    "set_cookie",
];

const SENSITIVE_KEY_TOKENS: &[&str] = &[
    "email",
    "phone",
    "mobile",
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "cookie",
    "credential",
    "credentials",
    "ssn",
    "cvv",
    "cvc",
    "iban",
    "passport",
    "dob",
    "birthday",
    "recipient",
    "address",
    "postal",
    "zip",
];

const BODY_KEYS: &[&str] = &[
    "body",
    "raw",
    "raw_body",
    "html",
    "text",
    "content",
    "message_body",
    "payload_body",
    "subject",
    "to",
    "from",
    "cc",
    "bcc",
    "attachments",
];

fn normalize_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 4);
    let mut previous_lower = false;
    for ch in key.chars() {
        if ch.is_ascii_alphanumeric() {
            if ch.is_ascii_uppercase() && previous_lower {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            previous_lower = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        } else {
            if !out.ends_with('_') && !out.is_empty() {
                out.push('_');
            }
            previous_lower = false;
        }
    }
    out.trim_matches('_').to_string()
}

pub fn is_sensitive_key(key: &str) -> bool {
    let normalized = normalize_key(key);
    if normalized.is_empty() {
        return false;
    }
    if SENSITIVE_KEY_PHRASES
        .iter()
        .any(|phrase| normalized == *phrase || normalized.contains(phrase))
    {
        return true;
    }
    normalized
        .split('_')
        .any(|token| SENSITIVE_KEY_TOKENS.contains(&token))
}

pub fn is_body_key(key: &str) -> bool {
    let normalized = normalize_key(key);
    BODY_KEYS.contains(&normalized.as_str())
        || normalized.ends_with("_body")
        || normalized.ends_with("_html")
}

/// Claim-check a structured `payload_ref`: reject sensitive/PII/body keys and
/// secret-looking string values rather than silently storing them.
pub fn validate_payload_ref(payload: &Value) -> Result<(), String> {
    if !payload.is_object() {
        return Err("payload_ref must be a JSON object".to_string());
    }
    validate_claim_value(payload)
}

fn validate_claim_value(value: &Value) -> Result<(), String> {
    match value {
        Value::Object(map) => {
            for (key, nested) in map {
                if is_sensitive_key(key) {
                    return Err(format!(
                        "sensitive key '{key}' is not allowed in payload_ref"
                    ));
                }
                if is_body_key(key) {
                    return Err(format!(
                        "body/content key '{key}' is not allowed in payload_ref; store a reference instead"
                    ));
                }
                validate_claim_value(nested)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_claim_value(item)?;
            }
            Ok(())
        }
        Value::String(text) => {
            if redact_text(text) != *text {
                return Err(
                    "secret or PII-like text is not allowed in payload_ref; store a reference instead"
                        .to_string(),
                );
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn is_email_local(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'%' | b'+' | b'-')
}

fn is_email_domain(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-')
}

fn replace_ranges(input: &str, ranges: &[(usize, usize)]) -> String {
    if ranges.is_empty() {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0;
    for &(start, end) in ranges {
        if start < cursor {
            continue;
        }
        out.push_str(&input[cursor..start]);
        out.push_str(REDACTED);
        cursor = end;
    }
    out.push_str(&input[cursor..]);
    out
}

fn redact_emails(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'@' {
            let mut start = index;
            while start > 0 && is_email_local(bytes[start - 1]) {
                start -= 1;
            }
            let mut end = index + 1;
            while end < bytes.len() && is_email_domain(bytes[end]) {
                end += 1;
            }
            if start < index && end > index + 1 && bytes[index + 1..end].contains(&b'.') {
                let candidate = &input[start..end];
                let (local, domain) = candidate.split_at(index - start);
                if !local.is_empty()
                    && local.bytes().all(is_email_local)
                    && domain.len() > 1
                    && domain[1..].contains('.')
                    && !domain.ends_with('.')
                {
                    ranges.push((start, end));
                    index = end;
                    continue;
                }
            }
        }
        index += 1;
    }
    replace_ranges(input, &ranges)
}

fn is_token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b'+' | b'/' | b'=')
}

fn is_uuid_like(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        let is_dash_position = matches!(index, 8 | 13 | 18 | 23);
        if is_dash_position {
            if *byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn redact_secret_tokens(input: &str, redact_opaque_tokens: bool) -> String {
    let bytes = input.as_bytes();
    let lower = input.to_ascii_lowercase();
    let mut ranges = Vec::new();
    for (prefix, min_extra) in [
        ("oe_live_", 6),
        ("oe_test_", 6),
        ("sk_live_", 6),
        ("sk_test_", 6),
        ("ghp_", 6),
        ("xoxb-", 6),
        ("akia", 12),
        ("sk-", 8),
    ] {
        let mut search_from = 0;
        while let Some(offset) = lower[search_from..].find(prefix) {
            let start = search_from + offset;
            let mut end = start + prefix.len();
            while end < bytes.len() && is_token_char(bytes[end]) {
                end += 1;
            }
            let boundary = start == 0 || !is_token_char(bytes[start - 1]);
            if boundary && end >= start + prefix.len() + min_extra {
                ranges.push((start, end));
            }
            search_from = end.max(start + prefix.len());
        }
    }
    let mut search_from = 0;
    while let Some(offset) = lower[search_from..].find("bearer ") {
        let start = search_from + offset;
        let mut end = start + "bearer ".len();
        while end < bytes.len() && is_token_char(bytes[end]) {
            end += 1;
        }
        let boundary = start == 0 || !is_token_char(bytes[start - 1]);
        if boundary && end >= start + "bearer ".len() + 6 {
            ranges.push((start, end));
        }
        search_from = end.max(start + 7);
    }
    ranges.sort_unstable();
    let mut redacted = replace_ranges(input, &ranges);

    // Key/value or key: value assignments for sensitive keys.
    let mut out = Vec::new();
    for part in redacted.split_inclusive(char::is_whitespace) {
        let trimmed = part.trim_end_matches(char::is_whitespace);
        let suffix = &part[trimmed.len()..];
        if let Some(separator) = trimmed.find(['=', ':']) {
            let key = &trimmed[..separator];
            let value = trimmed[separator + 1..].trim();
            if !value.is_empty() && is_sensitive_key(key) {
                out.push(format!(
                    "{key}{}{REDACTED}{suffix}",
                    &trimmed[separator..=separator]
                ));
                continue;
            }
        }
        // Long opaque tokens (hex/secret-like) are redacted in free text,
        // except UUIDs which are operational identifiers; identifier
        // redaction preserves them so provider/correlation ids stay distinct.
        let is_long_token = redact_opaque_tokens
            && trimmed.len() >= 32
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            && !is_uuid_like(trimmed)
            && !trimmed.contains(REDACTED);
        if is_long_token {
            out.push(format!("{REDACTED}{suffix}"));
        } else {
            out.push(part.to_string());
        }
    }
    redacted = out.concat();
    redacted
}

fn redact_phone_numbers(input: &str, preserve_identifiers: bool) -> String {
    let bytes = input.as_bytes();
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let starts_phone = bytes[index].is_ascii_digit()
            || (bytes[index] == b'+'
                && index + 1 < bytes.len()
                && bytes[index + 1].is_ascii_digit());
        if !starts_phone {
            index += 1;
            continue;
        }
        let start = index;
        let mut end = index;
        let mut digits = 0;
        while end < bytes.len()
            && (bytes[end].is_ascii_digit()
                || matches!(bytes[end], b'+' | b'-' | b'(' | b')' | b' ' | b'.'))
        {
            if bytes[end].is_ascii_digit() {
                digits += 1;
            }
            end += 1;
        }
        let trimmed_end = input[start..end].trim_end().len() + start;
        if digits >= 10 {
            let mut token_start = start;
            while token_start > 0
                && (bytes[token_start - 1].is_ascii_alphanumeric()
                    || bytes[token_start - 1] == b'-')
            {
                token_start -= 1;
            }
            let mut token_end = trimmed_end;
            while token_end < bytes.len()
                && (bytes[token_end].is_ascii_alphanumeric() || bytes[token_end] == b'-')
            {
                token_end += 1;
            }
            let token = &input[token_start..token_end];
            let alphanumeric_identifier = preserve_identifiers
                && (token.bytes().any(|b| b.is_ascii_alphabetic()) || digits > 15);
            if is_uuid_like(token) || alphanumeric_identifier {
                index = token_end;
            } else {
                ranges.push((start, trimmed_end));
                index = trimmed_end;
            }
        } else {
            index = end.max(start + 1);
        }
    }
    replace_ranges(input, &ranges)
}

fn redact_patterns(input: &str, redact_opaque_tokens: bool) -> String {
    let step1 = redact_emails(input);
    let step2 = redact_secret_tokens(&step1, redact_opaque_tokens);
    redact_phone_numbers(&step2, !redact_opaque_tokens)
}

/// Redact emails, phone numbers, provider/API tokens, bearer headers and
/// sensitive key/value assignments from free text.
pub fn redact_text(input: &str) -> String {
    redact_patterns(input, true)
}

/// Redact secrets and PII from operational identifiers (provider refs,
/// provider receipt ids, correlation and batch ids) while preserving long
/// opaque identifiers that are legitimate evidence.
pub fn redact_identifier(input: &str) -> String {
    redact_patterns(input, false)
}

/// Recursively redact sensitive keys and PII/secret patterns from JSON.
pub fn redact_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (key, nested) in map {
                if is_sensitive_key(key) || is_body_key(key) {
                    out.insert(key.clone(), Value::String(REDACTED.to_string()));
                } else {
                    out.insert(key.clone(), redact_json(nested));
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_json).collect()),
        Value::String(text) => Value::String(redact_text(text)),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redacts_emails_tokens_and_sensitive_keys() {
        let redacted = redact_json(&json!({
            "status": "accepted",
            "email": "alice@example.com",
            "nested": {"access_token": "tok-123", "note": "call +1 555 123 4567"}
        }));
        assert_eq!(redacted["email"], REDACTED);
        assert_eq!(redacted["nested"]["access_token"], REDACTED);
        assert!(!redacted.to_string().contains("alice@example.com"));
        assert!(!redacted.to_string().contains("tok-123"));
        assert!(redact_text("contact alice@example.com sk_live_ABCDEF123456").contains(REDACTED));
        assert_eq!(
            redact_text("password=hunter2"),
            format!("password={REDACTED}")
        );
        // UUIDs are operational identifiers and normal hyphenated words are preserved.
        let correlation = "0193a5f0-7b2c-7d3e-8f40-123456789abc";
        assert_eq!(redact_text(correlation), correlation);
        assert_eq!(
            redact_text("task-list risk-assessment"),
            "task-list risk-assessment"
        );
        assert!(redact_text("ghp_abcdefghijklmnop").contains(REDACTED));
    }

    #[test]
    fn identifier_redaction_preserves_operational_ids_but_not_secrets() {
        let prefixed_uuid = "bench_provider-0193a5f0-7b2c-7d3e-8f40-123456789abc";
        assert_eq!(redact_identifier(prefixed_uuid), prefixed_uuid);
        let hex_id = "0123456789abcdef0123456789abcdef";
        assert_eq!(redact_identifier(hex_id), hex_id);
        let long_provider = "provider_receipt_0123456789abcdefghijklmnopqrstuvwxyz";
        assert_eq!(redact_identifier(long_provider), long_provider);
        assert_eq!(redact_identifier("sk_live_ABCDEF123456"), REDACTED);
        assert_eq!(redact_identifier("ghp_abcdefghijklmnop"), REDACTED);
        assert_eq!(
            redact_identifier("support alice@example.com"),
            format!("support {REDACTED}")
        );
        assert_eq!(
            redact_identifier("call +1 555 123 4567"),
            format!("call {REDACTED}")
        );
        assert_eq!(
            redact_identifier("password=hunter2"),
            format!("password={REDACTED}")
        );
        assert_eq!(
            redact_identifier("task-list risk-assessment"),
            "task-list risk-assessment"
        );
        // Full free-text redaction still scrubs long opaque tokens.
        assert_eq!(redact_text(hex_id), REDACTED);
    }

    #[test]
    fn claim_check_rejects_sensitive_and_body_keys() {
        assert!(validate_payload_ref(&json!({"message_ref": "m-1", "template": "t"})).is_ok());
        assert!(validate_payload_ref(&json!({"recipient_email": "a@b.co"})).is_err());
        assert!(validate_payload_ref(&json!({"body": "hello"})).is_err());
        assert!(validate_payload_ref(&json!({"nested": {"api_key": "x"}})).is_err());
        assert!(validate_payload_ref(&json!({"note": "alice@example.com"})).is_err());
    }
}

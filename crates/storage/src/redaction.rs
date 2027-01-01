//! Central PII/secret redaction and claim-check policy for INT-001 ledger
//! persistence (payload_ref, response excerpts, receipt payloads, last_error,
//! disposition reason/batch_ref and audit payloads).
//!
//! Structured request payloads are claim-checked: sensitive/PII/body keys and
//! secret-looking string values are rejected before persistence. Free-text
//! metadata and provider receipt payloads are redacted in place so evidence is
//! retained without storing direct PII or credentials.
//!
//! Detection is pattern-based (emails, phone-like numbers, credential
//! assignments, prefixed/bearer secrets, base64-like tokens and long opaque
//! tokens); it is not a general classifier and does not detect arbitrary
//! personal names or free-text PII. Callers must still pass references rather
//! than payloads, and structured payloads must only carry reference keys.

use serde_json::{Map, Value};

pub const REDACTED: &str = "[REDACTED]";

/// Key phrases that are sensitive even when the key ends in a reference
/// suffix such as `_ref` or `_id` (for example `api_key_ref`, `session_id`,
/// `email_address`, `full_name`).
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
    "full_name",
    "first_name",
    "last_name",
    "given_name",
    "family_name",
];

/// Credential terms: sensitive for keys and reference keys alike.
const SECRET_KEY_TOKENS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "cookie",
    "credential",
    "credentials",
];

/// Personal-data terms: sensitive for keys, but reference keys such as
/// `recipient_ref`, `email_ref` and `address_ref` intentionally describe a
/// reference to that data rather than the data itself.
const PII_KEY_TOKENS: &[&str] = &[
    "email",
    "phone",
    "mobile",
    "recipient",
    "address",
    "postal",
    "zip",
    "ssn",
    "cvv",
    "cvc",
    "iban",
    "passport",
    "dob",
    "birthday",
];

/// Operational reference/value suffixes that bypass PII key tokens (secret
/// tokens and sensitive phrases still win).
const REFERENCE_KEY_SUFFIXES: &[&str] = &["_ref", "_id", "_hash", "_sha256"];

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

fn is_reference_key(key: &str) -> bool {
    let normalized = normalize_key(key);
    !normalized.is_empty()
        && REFERENCE_KEY_SUFFIXES
            .iter()
            .any(|suffix| normalized.ends_with(suffix))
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
    if normalized
        .split('_')
        .any(|token| SECRET_KEY_TOKENS.contains(&token))
    {
        return true;
    }
    if REFERENCE_KEY_SUFFIXES
        .iter()
        .any(|suffix| normalized.ends_with(suffix))
    {
        return false;
    }
    normalized
        .split('_')
        .any(|token| PII_KEY_TOKENS.contains(&token))
}

pub fn is_body_key(key: &str) -> bool {
    let normalized = normalize_key(key);
    BODY_KEYS.contains(&normalized.as_str())
        || normalized.ends_with("_body")
        || normalized.ends_with("_html")
}

/// Claim-check a structured `payload_ref`: reject sensitive/PII/body keys and
/// secret/PII-looking string values rather than silently storing them.
/// Opaque operational identifiers are preserved (identifier-mode detection)
/// and reference-key values may be numeric ids; this is pattern-based and does
/// not detect arbitrary free-text names/personal data.
pub fn validate_payload_ref(payload: &Value) -> Result<(), String> {
    if !payload.is_object() {
        return Err("payload_ref must be a JSON object".to_string());
    }
    validate_claim_value(payload, false)
}

fn validate_claim_value(value: &Value, reference_context: bool) -> Result<(), String> {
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
                validate_claim_value(nested, is_reference_key(key))?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_claim_value(item, reference_context)?;
            }
            Ok(())
        }
        Value::String(text) => {
            let mode = if reference_context {
                REFERENCE_MODE
            } else {
                IDENTIFIER_MODE
            };
            if redact_with_mode(text, mode) != *text {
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

#[derive(Clone, Copy)]
struct RedactMode {
    redact_opaque_tokens: bool,
    preserve_identifiers: bool,
    preserve_numeric_ids: bool,
}

const TEXT_MODE: RedactMode = RedactMode {
    redact_opaque_tokens: true,
    preserve_identifiers: false,
    preserve_numeric_ids: false,
};

const IDENTIFIER_MODE: RedactMode = RedactMode {
    redact_opaque_tokens: false,
    preserve_identifiers: true,
    preserve_numeric_ids: false,
};

const REFERENCE_MODE: RedactMode = RedactMode {
    redact_opaque_tokens: false,
    preserve_identifiers: true,
    preserve_numeric_ids: true,
};

fn is_email_local(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'%' | b'+' | b'-')
}

fn is_email_domain(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-')
}

fn merge_ranges(mut ranges: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    ranges.retain(|&(start, end)| start < end);
    ranges.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        if let Some(last) = merged.last_mut() {
            if start <= last.1 {
                last.1 = last.1.max(end);
                continue;
            }
        }
        merged.push((start, end));
    }
    merged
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

/// Decoded view of text with JSON-style escapes, plus a reverse map from each
/// decoded byte to its original byte range. Detection runs on the decoded text
/// while replacements are applied to original ranges, so benign escapes remain
/// byte-for-byte untouched.
struct DecodedText {
    text: String,
    origins: Vec<(usize, usize)>,
}

fn push_decoded(
    text: &mut String,
    origins: &mut Vec<(usize, usize)>,
    ch: char,
    start: usize,
    end: usize,
) {
    let before = text.len();
    text.push(ch);
    let added = text.len() - before;
    for _ in 0..added {
        origins.push((start, end));
    }
}

fn parse_hex4(bytes: &[u8], start: usize) -> Option<u32> {
    if start + 4 > bytes.len() {
        return None;
    }
    let mut value = 0_u32;
    for byte in &bytes[start..start + 4] {
        let digit = (*byte as char).to_digit(16)?;
        value = value * 16 + digit;
    }
    Some(value)
}

fn decode_json_escapes(input: &str) -> DecodedText {
    let bytes = input.as_bytes();
    let mut text = String::with_capacity(input.len());
    let mut origins = Vec::with_capacity(input.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 1 < bytes.len() {
            let next = bytes[index + 1];
            let simple = match next {
                b'"' => Some('"'),
                b'\\' => Some('\\'),
                b'/' => Some('/'),
                b'b' => Some('\u{0008}'),
                b'f' => Some('\u{000C}'),
                b'n' => Some('\n'),
                b'r' => Some('\r'),
                b't' => Some('\t'),
                _ => None,
            };
            if let Some(ch) = simple {
                push_decoded(&mut text, &mut origins, ch, index, index + 2);
                index += 2;
                continue;
            }
            if next == b'u' {
                if let Some(code) = parse_hex4(bytes, index + 2) {
                    let (decoded, consumed) = if (0xD800..=0xDBFF).contains(&code) {
                        let low_escape = index + 6;
                        if bytes.get(low_escape) == Some(&b'\\')
                            && bytes.get(low_escape + 1) == Some(&b'u')
                        {
                            match parse_hex4(bytes, low_escape + 2) {
                                Some(low) if (0xDC00..=0xDFFF).contains(&low) => {
                                    let combined =
                                        0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                                    (char::from_u32(combined), 12)
                                }
                                _ => (None, 0),
                            }
                        } else {
                            (None, 0)
                        }
                    } else if (0xDC00..=0xDFFF).contains(&code) {
                        (None, 0)
                    } else {
                        (char::from_u32(code), 6)
                    };
                    if let Some(ch) = decoded {
                        push_decoded(&mut text, &mut origins, ch, index, index + consumed);
                        index += consumed;
                        continue;
                    }
                }
            }
            // Unknown or malformed escape: keep the backslash literally.
            push_decoded(&mut text, &mut origins, '\\', index, index + 1);
            index += 1;
            continue;
        }
        let Some(ch) = input[index..].chars().next() else {
            break;
        };
        let len = ch.len_utf8();
        push_decoded(&mut text, &mut origins, ch, index, index + len);
        index += len;
    }
    DecodedText { text, origins }
}

fn map_ranges(decoded: &DecodedText, ranges: &[(usize, usize)]) -> Vec<(usize, usize)> {
    ranges
        .iter()
        .filter_map(|&(start, end)| {
            if start < end && end <= decoded.origins.len() {
                Some((decoded.origins[start].0, decoded.origins[end - 1].1))
            } else {
                None
            }
        })
        .collect()
}

fn email_ranges(input: &str) -> Vec<(usize, usize)> {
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
    ranges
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

fn prefixed_secret_ranges(input: &str) -> Vec<(usize, usize)> {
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
    ranges
}

fn is_key_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

fn assignment_value_end(input: &str, start: usize) -> Option<usize> {
    let bytes = input.as_bytes();
    if input[start..].starts_with(REDACTED) {
        return None;
    }
    if matches!(bytes[start], b'"' | b'\'') {
        let quote = bytes[start];
        let mut end = start + 1;
        while end < bytes.len() {
            if bytes[end] == b'\n' {
                break;
            }
            if bytes[end] == b'\\' && end + 1 < bytes.len() {
                end += 2;
                continue;
            }
            if bytes[end] == quote {
                return Some(end + 1);
            }
            end += 1;
        }
        return Some(end);
    }
    let rest_lower = input[start..].to_ascii_lowercase();
    for scheme in ["basic ", "bearer "] {
        if rest_lower.starts_with(scheme) {
            let mut end = start + scheme.len();
            while end < bytes.len() && matches!(bytes[end], b' ' | b'\t') {
                end += 1;
            }
            let token_start = end;
            while end < bytes.len() && is_token_char(bytes[end]) {
                end += 1;
            }
            if end > token_start {
                return Some(end);
            }
        }
    }
    let mut end = start;
    while end < bytes.len() {
        let byte = bytes[end];
        if byte.is_ascii_whitespace()
            || matches!(byte, b',' | b';' | b'}' | b']' | b'&' | b'"' | b'\'')
        {
            break;
        }
        end += 1;
    }
    if end > start {
        Some(end)
    } else {
        None
    }
}

fn assignment_ranges(input: &str) -> Vec<(usize, usize)> {
    let bytes = input.as_bytes();
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let (key_end, key_text, next_index) = if matches!(bytes[index], b'"' | b'\'') {
            let quote = bytes[index];
            let mut end = index + 1;
            let mut closed = None;
            while end < bytes.len() {
                if bytes[end] == b'\n' {
                    break;
                }
                if bytes[end] == b'\\' && end + 1 < bytes.len() {
                    end += 2;
                    continue;
                }
                if bytes[end] == quote {
                    closed = Some(end);
                    break;
                }
                end += 1;
            }
            match closed {
                Some(close) if close > index + 1 => {
                    (close + 1, &input[index + 1..close], close + 1)
                }
                _ => {
                    index += 1;
                    continue;
                }
            }
        } else if is_key_char(bytes[index]) {
            let mut end = index;
            while end < bytes.len() && is_key_char(bytes[end]) {
                end += 1;
            }
            (end, &input[index..end], end)
        } else {
            index += 1;
            continue;
        };
        let mut cursor = key_end;
        while cursor < bytes.len() && matches!(bytes[cursor], b' ' | b'\t') {
            cursor += 1;
        }
        if cursor < bytes.len() && matches!(bytes[cursor], b':' | b'=') {
            let separator = bytes[cursor];
            if bytes.get(cursor + 1) == Some(&separator) {
                index = next_index.max(index + 1);
                continue;
            }
            cursor += 1;
            while cursor < bytes.len() && matches!(bytes[cursor], b' ' | b'\t') {
                cursor += 1;
            }
            if cursor < bytes.len()
                && !matches!(bytes[cursor], b'\n' | b'\r')
                && is_sensitive_key(key_text)
            {
                if let Some(end) = assignment_value_end(input, cursor) {
                    ranges.push((cursor, end));
                    index = end;
                    continue;
                }
            }
        }
        index = next_index.max(index + 1);
    }
    ranges
}

fn is_base64_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=')
}

fn base64_ranges(input: &str) -> Vec<(usize, usize)> {
    let bytes = input.as_bytes();
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if !is_base64_char(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && is_base64_char(bytes[index]) {
            index += 1;
        }
        let candidate = &input[start..index];
        let has_symbol = candidate.bytes().any(|b| matches!(b, b'+' | b'/' | b'='));
        let has_upper = candidate.bytes().any(|b| b.is_ascii_uppercase());
        let has_lower = candidate.bytes().any(|b| b.is_ascii_lowercase());
        let has_digit = candidate.bytes().any(|b| b.is_ascii_digit());
        let preceded_by_url_separator = start > 0 && matches!(bytes[start - 1], b'/' | b':' | b'.');
        let path_like = candidate.starts_with('/')
            || candidate.starts_with("http")
            || candidate.contains("//")
            || (!candidate.contains('+')
                && !candidate.contains('=')
                && candidate.split('/').any(|segment| segment.len() < 5));
        if candidate.len() >= 20
            && has_symbol
            && has_upper
            && has_lower
            && has_digit
            && !is_uuid_like(candidate)
            && !candidate.contains("REDACTED")
            && !preceded_by_url_separator
            && !path_like
        {
            ranges.push((start, index));
        }
    }
    ranges
}

fn phone_ranges(
    input: &str,
    preserve_identifiers: bool,
    preserve_numeric_ids: bool,
) -> Vec<(usize, usize)> {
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
            let raw = &input[start..trimmed_end];
            let plain_numeric_id = preserve_numeric_ids
                && raw
                    .strip_prefix('+')
                    .unwrap_or(raw)
                    .bytes()
                    .all(|b| b.is_ascii_digit());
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
            let alphanumeric_identifier = token.bytes().any(|b| b.is_ascii_alphabetic())
                || (preserve_identifiers && digits > 15);
            if is_uuid_like(token) || alphanumeric_identifier || plain_numeric_id {
                index = token_end;
            } else {
                ranges.push((start, trimmed_end));
                index = trimmed_end;
            }
        } else {
            index = end.max(start + 1);
        }
    }
    ranges
}

fn opaque_token_ranges(input: &str) -> Vec<(usize, usize)> {
    let bytes = input.as_bytes();
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let is_opaque_char = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_');
        if !is_opaque_char(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && is_opaque_char(bytes[index]) {
            index += 1;
        }
        let token = &input[start..index];
        if token.len() >= 32 && !is_uuid_like(token) && !token.contains("REDACTED") {
            ranges.push((start, index));
        }
    }
    ranges
}

fn redact_with_mode(input: &str, mode: RedactMode) -> String {
    let decoded = decode_json_escapes(input);
    let mut ranges = Vec::new();
    ranges.extend(email_ranges(&decoded.text));
    ranges.extend(prefixed_secret_ranges(&decoded.text));
    ranges.extend(assignment_ranges(&decoded.text));
    ranges.extend(base64_ranges(&decoded.text));
    ranges.extend(phone_ranges(
        &decoded.text,
        mode.preserve_identifiers,
        mode.preserve_numeric_ids,
    ));
    if mode.redact_opaque_tokens {
        ranges.extend(opaque_token_ranges(&decoded.text));
    }
    let mapped = map_ranges(&decoded, &ranges);
    let merged = merge_ranges(mapped);
    replace_ranges(input, &merged)
}

/// Redact emails, phone numbers, provider/API tokens, bearer/basic credential
/// values, base64-like tokens and sensitive key/value assignments from free
/// text (including JSON-style escaped text).
pub fn redact_text(input: &str) -> String {
    redact_with_mode(input, TEXT_MODE)
}

/// Redact secrets and PII from operational identifiers (provider refs,
/// provider receipt ids, correlation and batch ids) while preserving long
/// opaque identifiers that are legitimate evidence.
pub fn redact_identifier(input: &str) -> String {
    redact_with_mode(input, IDENTIFIER_MODE)
}

/// Recursively redact sensitive keys and PII/secret patterns from JSON.
/// Reference keys (`*_ref`, `*_id`, `*_hash`, `*_sha256`) bypass PII key
/// tokens and preserve numeric/opaque ids in their values while still
/// redacting secrets and direct PII values.
pub fn redact_json(value: &Value) -> Value {
    redact_json_inner(value, false)
}

fn redact_json_inner(value: &Value, reference_context: bool) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (key, nested) in map {
                if is_sensitive_key(key) || is_body_key(key) {
                    out.insert(key.clone(), Value::String(REDACTED.to_string()));
                } else {
                    out.insert(
                        key.clone(),
                        redact_json_inner(nested, is_reference_key(key)),
                    );
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| redact_json_inner(item, reference_context))
                .collect(),
        ),
        Value::String(text) => Value::String(redact_with_mode(
            text,
            if reference_context {
                REFERENCE_MODE
            } else {
                TEXT_MODE
            },
        )),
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

    #[test]
    fn redacts_assignments_in_prose_and_pretty_json_forms() {
        for raw in [
            "password: hunter2",
            "password = hunter2",
            "password =  hunter2  next",
            "{\"password\": \"hunter2\", \"status\": \"ok\"}",
            "Authorization: Basic dXNlcjpwYXNzd29yZA==",
            "authorization=Bearer abcdefghijkl",
        ] {
            let redacted = redact_text(raw);
            assert!(
                redacted.contains(REDACTED),
                "no redaction marker in {redacted}"
            );
            for leaked in ["hunter2", "dXNlcjpwYXNzd29yZA==", "abcdefghijkl"] {
                assert!(
                    !redacted.contains(leaked),
                    "raw {leaked} leaked from {raw}: {redacted}"
                );
            }
        }
        // Structurally benign separators are preserved around the marker.
        assert_eq!(
            redact_text("password = hunter2, user=alice"),
            format!("password = {REDACTED}, user=alice")
        );
        assert_eq!(
            redact_text("{\"password\": \"hunter2\", \"status\": \"ok\"}"),
            format!("{{\"password\": {REDACTED}, \"status\": \"ok\"}}")
        );
    }

    #[test]
    fn redacts_json_and_unicode_escaped_secrets_without_touching_benign_escapes() {
        let escaped_email = "contact alice\\u0040example.com now";
        let redacted = redact_text(escaped_email);
        assert!(!redacted.contains("alice"), "{redacted}");
        assert!(!redacted.contains("example.com"), "{redacted}");
        assert!(redacted.contains(REDACTED), "{redacted}");
        let escaped_dot = "contact alice@example\\u002ecom";
        assert!(!redact_text(escaped_dot).contains("example"));
        // Unicode escapes that are not part of PII stay intact.
        assert_eq!(redact_text("caf\\u00e9 task-list"), "caf\\u00e9 task-list");
        assert_eq!(
            redact_text("line1\\nline2 task-list"),
            "line1\\nline2 task-list"
        );
        // Escaped assignment values are redacted at the original byte range.
        let escaped = "{\"password\": \"hunt\\u0065r2\"}";
        let out = redact_text(escaped);
        assert!(!out.contains("hunt"), "{out}");
        assert!(out.contains(REDACTED), "{out}");
    }

    #[test]
    fn redacts_base64_like_tokens_without_breaking_url_paths() {
        let token = "c2VjcmV0X3Rva2VuX2FiYzEyMw==";
        let redacted = redact_text(&format!("token {token}"));
        assert_eq!(redacted, format!("token {REDACTED}"));
        let url = "https://example.test/api/v1/users/1234567890abcDEF";
        assert_eq!(redact_text(url), url);
        assert_eq!(
            redact_identifier("https://example.test/api/v1/users/1234567890abcDEF"),
            url
        );
    }

    #[test]
    fn reference_keys_bypass_pii_tokens_but_not_secrets_or_values() {
        assert!(!is_sensitive_key("recipient_ref"));
        assert!(!is_sensitive_key("email_ref"));
        assert!(!is_sensitive_key("address_ref"));
        assert!(!is_sensitive_key("payload_sha256"));
        assert!(is_sensitive_key("email_address"));
        assert!(is_sensitive_key("full_name"));
        assert!(is_sensitive_key("api_key_ref"));
        assert!(is_sensitive_key("token_ref"));
        assert!(is_sensitive_key("password_hash"));

        assert!(validate_payload_ref(&json!({
            "recipient_ref": "15551234567",
            "email_ref": "profile-0193a5f0-7b2c-7d3e-8f40-123456789abc",
            "address_ref": "addr-9",
            "message_ref": "0123456789abcdef0123456789abcdef",
            "correlation": "bench_provider-0193a5f0-7b2c-7d3e-8f40-123456789abc",
            "payload_sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        }))
        .is_ok());
        // Values are still checked: escaped email, phone-like non-reference
        // numbers, secrets, and sensitive keys are rejected.
        for bad in [
            json!({"full_name": "Alice Example"}),
            json!({"email_ref": "alice@example.com"}),
            json!({"note": "alice\\u0040example.com"}),
            json!({"note": "15551234567"}),
            json!({"token_ref": "abc"}),
            json!({"note": "dXNlcjpwYXNzd29yZA=="}),
            json!({"note": "password: hunter2"}),
        ] {
            assert!(validate_payload_ref(&bad).is_err(), "must reject {bad}");
        }
        let redacted = redact_json(&json!({
            "recipient_ref": "15551234567",
            "email_ref": "alice@example.com",
            "password_hash": "hash-value",
            "note": "password: hunter2"
        }));
        assert_eq!(redacted["recipient_ref"], "15551234567");
        assert_eq!(redacted["email_ref"], REDACTED);
        assert_eq!(redacted["password_hash"], REDACTED);
        assert!(!redacted.to_string().contains("hunter2"));
    }

    #[test]
    fn claim_check_allows_long_opaque_operational_ids() {
        assert!(validate_payload_ref(&json!({
            "provider_receipt_ref": "provider_receipt_0123456789abcdefghijklmnopqrstuvwxyz",
            "batch_ref": "0123456789abcdef0123456789abcdef"
        }))
        .is_ok());
        // identifier redaction also keeps them intact for receipts/provider refs.
        assert_eq!(
            redact_identifier("provider_receipt_0123456789abcdefghijklmnopqrstuvwxyz"),
            "provider_receipt_0123456789abcdefghijklmnopqrstuvwxyz"
        );
    }
}

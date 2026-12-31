use serde_json::Value;
use sha2::{Digest, Sha256};

use super::parsing::{strip_classified_value, ParsedCall};

/// Version of the canonical field set hashed into `ingest_dedupe.content_hash`.
/// Bump whenever the fields or their normalization change.
pub(super) const CONTENT_FINGERPRINT_VERSION: i16 = 1;

fn write_canonical(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(number) => out.extend_from_slice(number.to_string().as_bytes()),
        Value::String(text) => {
            if let Ok(encoded) = serde_json::to_vec(text) {
                out.extend_from_slice(&encoded);
            }
        }
        Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        Value::Object(map) => {
            out.push(b'{');
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                if let Ok(encoded) = serde_json::to_vec(key) {
                    out.extend_from_slice(&encoded);
                }
                out.push(b':');
                write_canonical(&map[key], out);
            }
            out.push(b'}');
        }
    }
}

/// Safe, versioned digest of one envelope's non-PII canonical fields.
/// The idempotency key (`messageId`/`event_id`), HTTP request metadata and
/// classified PII values are intentionally excluded from the input.
pub(super) fn content_fingerprint(parsed: &ParsedCall) -> (i16, Vec<u8>) {
    let properties = strip_classified_value(&Value::Object(parsed.properties.clone()));
    let traits = strip_classified_value(&Value::Object(parsed.traits.clone()));
    let context = strip_classified_value(&Value::Object(parsed.context.clone()));
    let canonical = serde_json::json!({
        "fields_version": CONTENT_FINGERPRINT_VERSION,
        "type": parsed.call_type.as_str(),
        "userId": parsed.user_id,
        "anonymousId": parsed.anonymous_id,
        "timestamp": parsed.timestamp.map(|t| {
            t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        }),
        "event": parsed.event,
        "name": parsed.name,
        "groupId": parsed.group_id,
        "previousId": parsed.previous_id,
        "properties": properties,
        "traits": traits,
        "context": context,
    });
    let mut bytes = Vec::new();
    write_canonical(&canonical, &mut bytes);
    let digest = Sha256::digest(&bytes).to_vec();
    (CONTENT_FINGERPRINT_VERSION, digest)
}

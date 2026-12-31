//! Secret-field detection, filtering, redaction and credential rotation.

use serde_json::{Map, Value};

use super::types::{CredentialRotation, ProviderError};

/// Heuristic secret field names matching storage/API secret filtering.
pub fn is_secret_field_name(name: &str) -> bool {
    let n = name.trim().to_ascii_lowercase();
    if n.is_empty() {
        return false;
    }
    n.contains("secret")
        || n.contains("token")
        || n.contains("password")
        || n.contains("credential")
        || n.contains("private_key")
        || n.contains("service_account")
        || n.contains("api_key")
        || n.contains("server_key")
        || n.contains("bearer")
        || n == "authorization"
        || n.ends_with("_key")
}

/// Remove secret-named fields recursively (for public/log-safe output).
pub fn strip_secret_fields(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                if is_secret_field_name(k) {
                    continue;
                }
                out.insert(k.clone(), strip_secret_fields(v));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(strip_secret_fields).collect()),
        other => other.clone(),
    }
}

/// Replace secret-named field values with `[REDACTED]` recursively.
pub fn redact_secret_fields(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                if is_secret_field_name(k) {
                    out.insert(k.clone(), Value::String("[REDACTED]".into()));
                } else {
                    out.insert(k.clone(), redact_secret_fields(v));
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_secret_fields).collect()),
        other => other.clone(),
    }
}

/// Collect every string value stored under a secret-named field, for
/// redacting upstream error text before it is persisted/logged.
pub fn secret_strings_in(value: &Value) -> Vec<String> {
    let mut out = Vec::new();
    collect_secret_strings(value, false, &mut out);
    out.sort();
    out.dedup();
    out
}

fn collect_secret_strings(value: &Value, in_secret: bool, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let secret = in_secret || is_secret_field_name(k);
                collect_secret_strings(v, secret, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_secret_strings(item, in_secret, out);
            }
        }
        Value::String(s) if in_secret && !s.is_empty() => out.push(s.clone()),
        _ => {}
    }
}

/// Replace known secret substrings in arbitrary text.
pub fn redact_text(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if secret.len() < 3 {
            continue;
        }
        out = out.replace(secret, "[REDACTED]");
        // Also redact the common base64-form Basic auth encoding.
        if let Some(encoded) = base64_form(secret) {
            out = out.replace(&encoded, "[REDACTED]");
        }
    }
    out
}

fn base64_form(secret: &str) -> Option<String> {
    if secret.contains(':') || secret.len() > 2048 {
        return None;
    }
    use base64::Engine;
    Some(base64::engine::general_purpose::STANDARD.encode(secret.as_bytes()))
}

/// Read a non-empty string field from a JSON object.
pub fn nonempty_str(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Read the first non-empty string among `keys`.
pub fn first_str(value: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| nonempty_str(value, key))
}

/// Read a value from credentials first, then public config, then default.
pub fn config_or_credential(
    public: &Value,
    credentials: &Value,
    keys: &[&str],
    default: Option<&str>,
) -> Option<String> {
    first_str(credentials, keys)
        .or_else(|| first_str(public, keys))
        .or_else(|| default.map(str::to_string))
}

/// Merge a rotation over existing credentials. Top-level rotation fields
/// replace existing values; `null` removes a field. Non-object inputs are
/// rejected so a malformed rotation cannot erase credentials.
pub fn merge_credential_rotation(
    existing: &Value,
    rotation: &CredentialRotation,
) -> Result<Value, ProviderError> {
    let Some(incoming) = rotation.credentials.as_object() else {
        return Err(ProviderError::config(
            "credential rotation payload must be a JSON object",
        ));
    };
    let mut merged = existing.as_object().cloned().unwrap_or_default();
    for (key, value) in incoming {
        if value.is_null() {
            merged.remove(key);
        } else {
            merged.insert(key.clone(), sanitize_credential_value(value));
        }
    }
    Ok(Value::Object(merged))
}

fn sanitize_credential_value(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String(s.trim().to_string()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), sanitize_credential_value(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(sanitize_credential_value).collect()),
        other => other.clone(),
    }
}

/// Next secret version (storage persists the encrypted value and version).
pub fn next_secret_version(current: i32) -> i32 {
    current.saturating_add(1).max(1)
}

/// Validate that a credential rotation actually contains secrets/structure.
pub fn validate_rotation(rotation: &CredentialRotation) -> Result<(), ProviderError> {
    if rotation
        .credentials
        .as_object()
        .is_none_or(|m| m.is_empty())
    {
        return Err(ProviderError::config(
            "credential rotation must contain at least one field",
        ));
    }
    Ok(())
}

/// Whether a connection's credentials satisfy the manifest's required secret
/// fields (used by API/adapter config validation).
pub fn required_secret_fields_present(
    manifest: &super::types::ProviderManifest,
    credentials: &Value,
) -> Result<(), ProviderError> {
    for field in manifest
        .setup_fields
        .iter()
        .chain(manifest.config_schema.iter())
    {
        if !field.required || !field.secret {
            continue;
        }
        let present = credentials.get(&field.key).is_some_and(|v| match v {
            Value::Null => false,
            Value::String(s) => !s.trim().is_empty(),
            _ => true,
        });
        if !present {
            return Err(ProviderError::config(format!(
                "missing required credential field '{}'",
                field.key
            )));
        }
    }
    Ok(())
}

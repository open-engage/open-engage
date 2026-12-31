//! Manifest validation and builtin provider-key constants.

use std::collections::HashSet;

use open_engage_domain::ChannelKind;
use serde_json::Value;

use super::types::{FieldOption, FieldSpec, ProviderError, ProviderManifest, ProviderSource};

pub const BUILTIN_SES: &str = "ses";
pub const BUILTIN_TWILIO: &str = "twilio";
pub const BUILTIN_FCM_LEGACY: &str = "fcm_legacy";
pub const BUILTIN_APNS_LEGACY: &str = "apns_legacy";
pub const BUILTIN_IN_APP: &str = "openengage_in_app";
pub const BUILTIN_SIGNED_WEBHOOK: &str = "signed_webhook";

pub const AUTH_TYPES: &[&str] = &[
    "oauth",
    "api_key",
    "token",
    "basic",
    "service_account",
    "none",
];
pub const CUSTOM_PROVIDER_AUTH_TYPES: &[&str] = &["none", "bearer", "basic", "hmac"];
pub const FIELD_KINDS: &[&str] = &[
    "text", "secret", "select", "url", "textarea", "boolean", "number", "password",
];

pub fn validate_provider_key(
    provider_key: &str,
    source: ProviderSource,
) -> Result<(), ProviderError> {
    match source {
        ProviderSource::Custom => validate_custom_provider_key(provider_key),
        ProviderSource::Builtin => {
            let bytes = provider_key.as_bytes();
            let valid = (2..=64).contains(&bytes.len())
                && bytes[0].is_ascii_lowercase()
                && bytes
                    .iter()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
            if valid {
                Ok(())
            } else {
                Err(ProviderError::config(
                    "provider_key must match ^[a-z][a-z0-9_]{1,63}$",
                ))
            }
        }
    }
}

pub fn validate_custom_provider_key(provider_key: &str) -> Result<(), ProviderError> {
    let Some(rest) = provider_key.strip_prefix("custom_") else {
        return Err(ProviderError::config(
            "custom provider_key must start with custom_",
        ));
    };
    let bytes = rest.as_bytes();
    let valid = (2..=48).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
    if valid {
        Ok(())
    } else {
        Err(ProviderError::config(
            "custom provider_key must match ^custom_[a-z0-9_]{2,48}$",
        ))
    }
}

fn validate_field(field: &FieldSpec, context: &str) -> Result<(), ProviderError> {
    if field.key.trim().is_empty() {
        return Err(ProviderError::config(format!(
            "{context}: field key must not be empty"
        )));
    }
    if field.label.trim().is_empty() {
        return Err(ProviderError::config(format!(
            "{context}: field '{}' label must not be empty",
            field.key
        )));
    }
    if !FIELD_KINDS.contains(&field.kind.as_str()) {
        return Err(ProviderError::config(format!(
            "{context}: field '{}' has invalid kind '{}'",
            field.key, field.kind
        )));
    }
    if (field.kind == "secret" || field.kind == "password") && !field.secret {
        return Err(ProviderError::config(format!(
            "{context}: secret field '{}' must set secret=true",
            field.key
        )));
    }
    if field.kind == "select" && field.options.is_empty() {
        return Err(ProviderError::config(format!(
            "{context}: select field '{}' needs options",
            field.key
        )));
    }
    for option in &field.options {
        if option.value.is_empty() || option.label.is_empty() {
            return Err(ProviderError::config(format!(
                "{context}: select field '{}' has empty option",
                field.key
            )));
        }
    }
    Ok(())
}

fn validate_fields(fields: &[FieldSpec], context: &str) -> Result<(), ProviderError> {
    let mut seen = HashSet::new();
    for field in fields {
        validate_field(field, context)?;
        if !seen.insert(field.key.as_str()) {
            return Err(ProviderError::config(format!(
                "{context}: duplicate field key '{}'",
                field.key
            )));
        }
    }
    Ok(())
}

fn validate_logo(manifest: &ProviderManifest) -> Result<(), ProviderError> {
    let logo = &manifest.logo;
    if logo.key.trim().is_empty() || logo.alt.trim().is_empty() {
        return Err(ProviderError::config(
            "manifest logo requires non-empty key and alt",
        ));
    }
    let src = logo.src.trim();
    if src.contains("://")
        || src.starts_with("//")
        || !src.starts_with('/')
        || src.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(ProviderError::config(
            "manifest logo src must be an app-relative local path (no remote URLs)",
        ));
    }
    Ok(())
}

fn validate_capabilities(manifest: &ProviderManifest) -> Result<(), ProviderError> {
    let caps = &manifest.capabilities;
    if manifest.channel == ChannelKind::Webhook && caps.direct_send {
        return Err(ProviderError::config(
            "webhook providers cannot declare direct_send in v1",
        ));
    }
    if manifest.source == ProviderSource::Custom {
        match manifest.channel {
            ChannelKind::Email | ChannelKind::Sms | ChannelKind::Push => {
                if !caps.direct_send {
                    return Err(ProviderError::config(
                        "custom direct-send providers must declare direct_send capability",
                    ));
                }
            }
            ChannelKind::Webhook => {
                if caps.direct_send {
                    return Err(ProviderError::config(
                        "custom webhook providers are catalog-only (direct_send=false)",
                    ));
                }
            }
            ChannelKind::InApp => {
                return Err(ProviderError::config(
                    "custom providers are not supported for the in_app channel",
                ));
            }
        }
    }
    if !caps.device_providers.is_empty() && manifest.channel != ChannelKind::Push {
        return Err(ProviderError::config(
            "device_providers capability is only valid for push providers",
        ));
    }
    if caps.device_providers.iter().any(|d| d.trim().is_empty()) {
        return Err(ProviderError::config(
            "device_providers entries must not be empty",
        ));
    }
    if let Some(max) = caps.max_body_bytes {
        if max == 0 {
            return Err(ProviderError::config(
                "capabilities.max_body_bytes must be positive",
            ));
        }
    }
    Ok(())
}

/// Validate manifest shape and capability consistency.
pub fn validate_manifest(manifest: &ProviderManifest) -> Result<(), ProviderError> {
    validate_provider_key(&manifest.provider_key, manifest.source)?;
    if manifest.name.trim().is_empty() || manifest.provider_label.trim().is_empty() {
        return Err(ProviderError::config(
            "manifest name and provider_label must not be empty",
        ));
    }
    if manifest.accent.trim().is_empty() || manifest.short.trim().is_empty() {
        return Err(ProviderError::config(
            "manifest accent and short must not be empty",
        ));
    }
    validate_logo(manifest)?;
    if manifest.auth_types.is_empty() {
        return Err(ProviderError::config(
            "manifest auth_types must not be empty",
        ));
    }
    for auth in &manifest.auth_types {
        let allowed = match manifest.source {
            ProviderSource::Custom => CUSTOM_PROVIDER_AUTH_TYPES,
            ProviderSource::Builtin => AUTH_TYPES,
        };
        if !allowed.contains(&auth.as_str()) {
            return Err(ProviderError::config(format!(
                "manifest auth_type '{auth}' is invalid"
            )));
        }
    }
    validate_fields(&manifest.setup_fields, "setup_fields")?;
    validate_fields(&manifest.config_schema, "config_schema")?;
    if let Some(oauth) = &manifest.oauth {
        if oauth.configured && !oauth.supported {
            return Err(ProviderError::config(
                "oauth.configured requires oauth.supported",
            ));
        }
        if oauth.supported && !manifest.auth_types.iter().any(|a| a == "oauth") {
            return Err(ProviderError::config(
                "oauth.supported requires 'oauth' in auth_types",
            ));
        }
    }
    if let Some(status) = &manifest.status {
        if !matches!(status.as_str(), "active" | "disabled") {
            return Err(ProviderError::config("invalid custom provider status"));
        }
    }
    validate_capabilities(manifest)
}

/// Parse a persisted/payload `config_schema` JSON array into typed fields.
/// Accepts minimal field objects (`key`, optional `label`/`kind`/`required`/
/// `secret`/`default`/`options`/`help`).
pub fn field_specs_from_value(value: &Value) -> Result<Vec<FieldSpec>, ProviderError> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    let Some(items) = value.as_array() else {
        return Err(ProviderError::config("config_schema must be a JSON array"));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(obj) = item.as_object() else {
            return Err(ProviderError::config(
                "config_schema entries must be JSON objects",
            ));
        };
        let key = obj
            .get("key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ProviderError::config("config_schema field needs key"))?;
        let label = obj
            .get("label")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(key);
        let kind = obj.get("kind").and_then(Value::as_str).unwrap_or("text");
        let secret = obj
            .get("secret")
            .and_then(Value::as_bool)
            .unwrap_or(matches!(kind, "secret" | "password"));
        let options = obj
            .get("options")
            .and_then(Value::as_array)
            .map(|opts| {
                opts.iter()
                    .filter_map(|o| {
                        if let Some(s) = o.as_str() {
                            Some(FieldOption {
                                value: s.to_string(),
                                label: s.to_string(),
                            })
                        } else {
                            let value = o.get("value").and_then(Value::as_str)?;
                            let label = o.get("label").and_then(Value::as_str).unwrap_or(value);
                            Some(FieldOption {
                                value: value.to_string(),
                                label: label.to_string(),
                            })
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        out.push(FieldSpec {
            key: key.to_string(),
            label: label.to_string(),
            kind: kind.to_string(),
            required: obj
                .get("required")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            secret,
            default: obj.get("default").cloned(),
            options,
            help: obj.get("help").and_then(Value::as_str).map(str::to_string),
            placeholder: obj
                .get("placeholder")
                .and_then(Value::as_str)
                .map(str::to_string),
        });
    }
    Ok(out)
}

/// Required field check for a config schema against public/secret values.
pub fn validate_fields_against_values(
    fields: &[FieldSpec],
    public: &Value,
    credentials: &Value,
) -> Result<(), ProviderError> {
    for field in fields {
        if !field.required {
            continue;
        }
        let source = if field.secret { credentials } else { public };
        let present = source.get(&field.key).is_some_and(|v| match v {
            Value::Null => false,
            Value::String(s) => !s.trim().is_empty(),
            _ => true,
        });
        if !present {
            let bucket = if field.secret {
                "credentials"
            } else {
                "config"
            };
            return Err(ProviderError::config(format!(
                "missing required {bucket} field '{}'",
                field.key
            )));
        }
    }
    Ok(())
}

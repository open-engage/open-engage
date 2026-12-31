//! Environment credential resolver for environment-sourced channel
//! connections. This is the only env-reading boundary for dispatch; adapters
//! receive resolved credentials through `ProviderContext`.
//!
//! Mapping (mirrors W1 bootstrap):
//! - SES: `OPENENGAGE_SES_ACCESS_KEY_ID`/`AWS_ACCESS_KEY_ID`,
//!   `OPENENGAGE_SES_SECRET_ACCESS_KEY`/`AWS_SECRET_ACCESS_KEY`,
//!   `OPENENGAGE_SES_REGION`/`AWS_REGION`, optional `OPENENGAGE_SES_FROM_EMAIL`,
//!   `OPENENGAGE_SES_ENDPOINT_URL`, `OPENENGAGE_SES_SNS_TOPIC_ARN`.
//! - Twilio: `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM_NUMBER`,
//!   optional `OPENENGAGE_TWILIO_ENDPOINT_URL`.
//! - FCM modern: `OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON` (JSON, path, or
//!   `@path`) -> `private_key`, `client_email`, `project_id`, `token_uri`.
//! - FCM legacy: `OPENENGAGE_FCM_SERVER_KEY`, optional `OPENENGAGE_FCM_ENDPOINT`.
//! - APNs modern: `OPENENGAGE_APNS_KEY_ID`, `OPENENGAGE_APNS_TEAM_ID`,
//!   `OPENENGAGE_APNS_PRIVATE_KEY` (PEM, path, or `@path`),
//!   `OPENENGAGE_APNS_BUNDLE_ID`, `OPENENGAGE_APNS_ENVIRONMENT`.
//! - APNs legacy: `OPENENGAGE_APNS_BEARER_TOKEN`, `OPENENGAGE_APNS_ENDPOINT`.

use std::collections::HashMap;

use open_engage_domain::ChannelKind;
use serde_json::{json, Map, Value};

use super::credentials::{first_str, nonempty_str};
use super::manifest::{
    BUILTIN_APNS_LEGACY, BUILTIN_FCM_LEGACY, BUILTIN_IN_APP, BUILTIN_SIGNED_WEBHOOK,
};
use super::types::ProviderError;

fn get<'a>(env: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    env.get(name).map(|s| s.trim()).filter(|s| !s.is_empty())
}

fn first_env(env: &HashMap<String, String>, names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| get(env, name).map(str::to_string))
}

fn bool_flag(public: &Value, key: &str) -> bool {
    public.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn mode(public: &Value) -> Option<String> {
    nonempty_str(public, "provider_mode")
}

pub fn resolve_environment_credentials_from_process(
    provider_key: &str,
    channel: ChannelKind,
    public_config: &Value,
) -> Result<Value, ProviderError> {
    let env: HashMap<String, String> = std::env::vars().collect();
    resolve_environment_credentials(provider_key, channel, public_config, &env)
}

/// Pure resolver over an explicit env map (tests pass a deterministic map).
pub fn resolve_environment_credentials(
    provider_key: &str,
    channel: ChannelKind,
    public_config: &Value,
    env: &HashMap<String, String>,
) -> Result<Value, ProviderError> {
    match (channel, provider_key) {
        (ChannelKind::Email, "ses") => resolve_ses(public_config, env),
        (ChannelKind::Sms, "twilio") => resolve_twilio(public_config, env),
        (ChannelKind::Push, key) if key == "fcm" || key == BUILTIN_FCM_LEGACY => {
            resolve_fcm(key, public_config, env)
        }
        (ChannelKind::Push, key) if key == "apns" || key == BUILTIN_APNS_LEGACY => {
            resolve_apns(key, public_config, env)
        }
        (ChannelKind::InApp, BUILTIN_IN_APP) | (ChannelKind::Webhook, BUILTIN_SIGNED_WEBHOOK) => {
            Ok(json!({}))
        }
        (_, key) if key.starts_with("custom_") => Err(ProviderError::config(
            "custom providers use database credentials, not environment credentials",
        )),
        _ => Err(ProviderError::config(format!(
            "no environment credential mapping for provider '{provider_key}' on channel '{}'",
            channel.as_str()
        ))),
    }
}

fn resolve_ses(public: &Value, env: &HashMap<String, String>) -> Result<Value, ProviderError> {
    let access_key_id = first_env(env, &["OPENENGAGE_SES_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"])
        .ok_or_else(|| {
            ProviderError::config("OPENENGAGE_SES_ACCESS_KEY_ID (or AWS_ACCESS_KEY_ID) is not set")
        })?;
    let secret_access_key = first_env(
        env,
        &["OPENENGAGE_SES_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"],
    )
    .ok_or_else(|| {
        ProviderError::config(
            "OPENENGAGE_SES_SECRET_ACCESS_KEY (or AWS_SECRET_ACCESS_KEY) is not set",
        )
    })?;
    let region = first_env(env, &["OPENENGAGE_SES_REGION", "AWS_REGION"])
        .or_else(|| nonempty_str(public, "region"))
        .unwrap_or_else(|| "us-east-1".to_string());
    let mut creds = Map::new();
    creds.insert("access_key_id".into(), json!(access_key_id));
    creds.insert("secret_access_key".into(), json!(secret_access_key));
    creds.insert("region".into(), json!(region));
    if let Some(from_email) = first_env(env, &["OPENENGAGE_SES_FROM_EMAIL"])
        .or_else(|| nonempty_str(public, "from_email"))
    {
        creds.insert("from_email".into(), json!(from_email));
    }
    if let Some(endpoint_url) = first_env(env, &["OPENENGAGE_SES_ENDPOINT_URL"])
        .or_else(|| nonempty_str(public, "endpoint_url"))
    {
        creds.insert("endpoint_url".into(), json!(endpoint_url));
    }
    if let Some(topic) = first_env(env, &["OPENENGAGE_SES_SNS_TOPIC_ARN"])
        .or_else(|| nonempty_str(public, "sns_topic_arn"))
    {
        creds.insert("sns_topic_arn".into(), json!(topic));
    }
    Ok(Value::Object(creds))
}

fn resolve_twilio(public: &Value, env: &HashMap<String, String>) -> Result<Value, ProviderError> {
    let account_sid = first_env(env, &["TWILIO_ACCOUNT_SID"])
        .ok_or_else(|| ProviderError::config("TWILIO_ACCOUNT_SID is not set"))?;
    let auth_token = first_env(env, &["TWILIO_AUTH_TOKEN"])
        .ok_or_else(|| ProviderError::config("TWILIO_AUTH_TOKEN is not set"))?;
    let from_number = first_env(env, &["TWILIO_FROM_NUMBER"])
        .or_else(|| nonempty_str(public, "from_number"))
        .ok_or_else(|| ProviderError::config("TWILIO_FROM_NUMBER is not set"))?;
    let mut creds = Map::new();
    creds.insert("account_sid".into(), json!(account_sid));
    creds.insert("auth_token".into(), json!(auth_token));
    creds.insert("from_number".into(), json!(from_number));
    if let Some(endpoint) = first_env(env, &["OPENENGAGE_TWILIO_ENDPOINT_URL"])
        .or_else(|| nonempty_str(public, "endpoint_url"))
    {
        creds.insert("endpoint_url".into(), json!(endpoint));
    }
    Ok(Value::Object(creds))
}

fn resolve_fcm(
    provider_key: &str,
    public: &Value,
    env: &HashMap<String, String>,
) -> Result<Value, ProviderError> {
    let provider_mode = mode(public);
    let legacy = provider_key == BUILTIN_FCM_LEGACY
        || bool_flag(public, "legacy")
        || provider_mode.as_deref() == Some("legacy_server_key");
    if legacy {
        let server_key = first_env(env, &["OPENENGAGE_FCM_SERVER_KEY"])
            .ok_or_else(|| ProviderError::config("OPENENGAGE_FCM_SERVER_KEY is not set"))?;
        let mut creds = Map::new();
        creds.insert("server_key".into(), json!(server_key));
        if let Some(endpoint) = first_env(env, &["OPENENGAGE_FCM_ENDPOINT"])
            .or_else(|| nonempty_str(public, "endpoint_url"))
        {
            creds.insert("endpoint_url".into(), json!(endpoint));
        }
        return Ok(Value::Object(creds));
    }
    let raw = first_env(env, &["OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON"])
        .ok_or_else(|| ProviderError::config("OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON is not set"))?;
    let account = parse_json_or_file(&raw, "FCM service account")?;
    let obj = account
        .as_object()
        .ok_or_else(|| ProviderError::config("FCM service account JSON must be an object"))?;
    let field = |name: &str| {
        obj.get(name)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let private_key = field("private_key")
        .ok_or_else(|| ProviderError::config("FCM service account missing private_key"))?;
    let client_email = field("client_email")
        .or_else(|| nonempty_str(public, "client_email"))
        .ok_or_else(|| ProviderError::config("FCM service account missing client_email"))?;
    let project_id = field("project_id")
        .or_else(|| nonempty_str(public, "project_id"))
        .ok_or_else(|| ProviderError::config("FCM service account missing project_id"))?;
    let token_uri = field("token_uri")
        .or_else(|| nonempty_str(public, "token_uri"))
        .unwrap_or_else(|| "https://oauth2.googleapis.com/token".to_string());
    Ok(json!({
        "private_key": private_key,
        "client_email": client_email,
        "project_id": project_id,
        "token_uri": token_uri,
    }))
}

fn resolve_apns(
    provider_key: &str,
    public: &Value,
    env: &HashMap<String, String>,
) -> Result<Value, ProviderError> {
    let provider_mode = mode(public);
    let legacy = provider_key == BUILTIN_APNS_LEGACY
        || bool_flag(public, "legacy")
        || provider_mode.as_deref() == Some("legacy_bearer");
    if legacy {
        let bearer_token = first_env(env, &["OPENENGAGE_APNS_BEARER_TOKEN"])
            .ok_or_else(|| ProviderError::config("OPENENGAGE_APNS_BEARER_TOKEN is not set"))?;
        let endpoint = first_env(env, &["OPENENGAGE_APNS_ENDPOINT"])
            .or_else(|| nonempty_str(public, "endpoint_url"))
            .ok_or_else(|| ProviderError::config("OPENENGAGE_APNS_ENDPOINT is not set"))?;
        return Ok(json!({
            "bearer_token": bearer_token,
            "endpoint_url": endpoint,
        }));
    }
    let key_id = first_env(env, &["OPENENGAGE_APNS_KEY_ID"])
        .or_else(|| nonempty_str(public, "key_id"))
        .ok_or_else(|| ProviderError::config("OPENENGAGE_APNS_KEY_ID is not set"))?;
    let team_id = first_env(env, &["OPENENGAGE_APNS_TEAM_ID"])
        .or_else(|| nonempty_str(public, "team_id"))
        .ok_or_else(|| ProviderError::config("OPENENGAGE_APNS_TEAM_ID is not set"))?;
    let bundle_id = first_env(env, &["OPENENGAGE_APNS_BUNDLE_ID"])
        .or_else(|| nonempty_str(public, "bundle_id"))
        .ok_or_else(|| ProviderError::config("OPENENGAGE_APNS_BUNDLE_ID is not set"))?;
    let raw_key = first_env(env, &["OPENENGAGE_APNS_PRIVATE_KEY"])
        .ok_or_else(|| ProviderError::config("OPENENGAGE_APNS_PRIVATE_KEY is not set"))?;
    let private_key = read_pem_source(&raw_key)?;
    let environment = first_env(env, &["OPENENGAGE_APNS_ENVIRONMENT"])
        .or_else(|| nonempty_str(public, "environment"))
        .map(|e| normalize_apns_environment(&e))
        .unwrap_or_else(|| "production".to_string());
    Ok(json!({
        "private_key": private_key,
        "key_id": key_id,
        "team_id": team_id,
        "bundle_id": bundle_id,
        "environment": environment,
    }))
}

fn normalize_apns_environment(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "sandbox" | "development" | "dev" => "sandbox".to_string(),
        _ => "production".to_string(),
    }
}

fn parse_json_or_file(raw: &str, label: &str) -> Result<Value, ProviderError> {
    let trimmed = raw.trim();
    let text = if trimmed.starts_with('{') {
        trimmed.to_string()
    } else {
        let path = trimmed.strip_prefix('@').unwrap_or(trimmed);
        std::fs::read_to_string(path)
            .map_err(|e| ProviderError::config(format!("{label} file could not be read: {e}")))?
    };
    serde_json::from_str(&text)
        .map_err(|e| ProviderError::config(format!("{label} is invalid JSON: {e}")))
}

fn read_pem_source(raw: &str) -> Result<String, ProviderError> {
    let trimmed = raw.trim();
    if trimmed.contains("-----BEGIN") {
        return Ok(trimmed.to_string());
    }
    let path = trimmed.strip_prefix('@').unwrap_or(trimmed);
    std::fs::read_to_string(path)
        .map_err(|e| ProviderError::config(format!("APNs private key file could not be read: {e}")))
}

/// Helper for tests/callers to read a credential field from a resolved JSON.
pub fn resolved_field(credentials: &Value, keys: &[&str]) -> Option<String> {
    first_str(credentials, keys)
}

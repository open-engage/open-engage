#![allow(clippy::result_large_err)]
#![allow(dead_code)]

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
pub(crate) use laravel::prelude::{Request, Response};
use open_engage_connectors::channels::credentials::{redact_text, secret_strings_in};
use open_engage_connectors::channels::http::truncate_error_text;
use open_engage_connectors::channels::types::OAuthStatus;
use open_engage_connectors::channels::{ProviderError, ProviderManifest, ProviderRegistry};
use open_engage_domain::ChannelKind;
pub(crate) use open_engage_storage::channels as cstore;
use open_engage_storage::channels::{ChannelConnection, CustomProvider};
use open_engage_storage::delivery as dstore;
pub(crate) use serde_json::{Map, Value, json};
pub(crate) use uuid::Uuid;

use crate::http::auth::Principal;
pub(crate) use crate::http::handlers::common::{
    authorize_scope, body_bytes, internal, json_resp, json_resp_location, prob, problem_field,
    query_map, route_param, svc_or_internal,
};

pub fn channel_label(channel: ChannelKind) -> &'static str {
    match channel {
        ChannelKind::Email => "Email",
        ChannelKind::Sms => "SMS",
        ChannelKind::Push => "Push",
        ChannelKind::InApp => "In-app messages",
        ChannelKind::Webhook => "Webhook",
    }
}

pub fn invalid_channel() -> Response {
    problem_field(
        422,
        "invalid_channel",
        "Invalid channel",
        "channel must be email, sms, push, in_app or webhook",
        "channel",
        "invalid_channel",
        "invalid channel",
    )
}

pub fn channel_from_route(request: &Request) -> Result<ChannelKind, Response> {
    ChannelKind::parse(route_param(request, "channel")).ok_or_else(invalid_channel)
}

pub fn channel_from_value(value: Option<&Value>) -> Result<ChannelKind, Response> {
    let Some(raw) = value.and_then(Value::as_str) else {
        return Err(invalid_channel());
    };
    ChannelKind::parse(raw).ok_or_else(invalid_channel)
}

pub fn connection_not_found() -> Response {
    prob(
        404,
        "connection_not_found",
        "Not Found",
        "connection not found",
    )
}

pub fn parse_uuid_route(request: &Request, param: &str) -> Result<Uuid, Response> {
    Uuid::parse_str(route_param(request, param)).map_err(|_| {
        problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "invalid UUID",
            param,
            "invalid_id",
            "invalid UUID",
        )
    })
}

pub fn parse_uuid_value(value: Option<&Value>, field: &str) -> Result<Option<Uuid>, Response> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Uuid::parse_str(s).map(Some).map_err(|_| {
            problem_field(
                422,
                "invalid_payload",
                "Invalid payload",
                "invalid UUID",
                field,
                "invalid_id",
                "invalid UUID",
            )
        }),
        Some(_) => Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "invalid UUID",
            field,
            "invalid_id",
            "invalid UUID",
        )),
    }
}

pub fn body_object(request: &Request) -> Result<Map<String, Value>, Response> {
    let bytes = body_bytes(request);
    if bytes.is_empty() {
        return Ok(Map::new());
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| {
        prob(
            400,
            "invalid_json",
            "Invalid JSON",
            "request body is not valid JSON",
        )
    })?;
    match value {
        Value::Object(obj) => Ok(obj),
        _ => Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "expected a JSON object",
            "body",
            "invalid_payload",
            "expected a JSON object",
        )),
    }
}

pub fn reject_unknown_fields(obj: &Map<String, Value>, allowed: &[&str]) -> Option<Response> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Some(problem_field(
                422,
                "invalid_payload",
                "Invalid payload",
                &format!("unknown field: {key}"),
                "body",
                "unknown_field",
                &format!("unknown field: {key}"),
            ));
        }
    }
    None
}

pub fn fmt_ts(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub fn fmt_opt(value: Option<DateTime<Utc>>) -> Value {
    value
        .map(|v| Value::String(fmt_ts(v)))
        .unwrap_or(Value::Null)
}

pub fn query_flag(request: &Request, key: &str) -> bool {
    crate::http::handlers::common::query_param(request, key)
        .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"))
}

pub fn public_base_url(request: &Request) -> String {
    if let Ok(env_url) = std::env::var("OPENENGAGE_PUBLIC_URL") {
        let trimmed = env_url.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let first_header = |name: &str| -> Option<String> {
        request
            .header(name)
            .and_then(|v| v.split(',').next())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let proto = first_header("x-forwarded-proto").unwrap_or_else(|| "http".to_string());
    let host = first_header("x-forwarded-host")
        .or_else(|| first_header("host"))
        .unwrap_or_else(|| "localhost".to_string());
    format!("{proto}://{host}")
}

pub fn urlencode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

pub fn actor_type(principal: &Principal) -> &'static str {
    if principal.actor.starts_with("user:") {
        "user"
    } else {
        "api_key"
    }
}

pub async fn write_audit(
    pool: &sqlx::PgPool,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
    subject_type: &str,
    subject_id: &str,
    payload: &Value,
) -> Result<(), open_engage_storage::StorageError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(open_engage_storage::StorageError::from)?;
    dstore::insert_audit(
        &mut tx,
        event_type,
        actor_type,
        actor_id,
        Some(subject_type),
        Some(subject_id),
        payload,
    )
    .await?;
    tx.commit()
        .await
        .map_err(open_engage_storage::StorageError::from)?;
    Ok(())
}

pub async fn audit_event(
    pool: &sqlx::PgPool,
    event_type: &str,
    principal: &Principal,
    subject_type: &str,
    subject_id: &str,
    payload: &Value,
) {
    if let Err(error) = write_audit(
        pool,
        event_type,
        actor_type(principal),
        Some(&principal.actor),
        subject_type,
        subject_id,
        payload,
    )
    .await
    {
        tracing::warn!(%error, event_type, "channel audit write failed");
    }
}

pub async fn registry_or_internal(pool: &sqlx::PgPool) -> Result<ProviderRegistry, Response> {
    open_engage_engine::channels::build_registry(pool)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "channel provider registry build failed");
            internal()
        })
}

pub fn manifest_lookup(
    registry: &ProviderRegistry,
    provider_key: &str,
    public_config: &Value,
) -> Option<ProviderManifest> {
    registry
        .effective_key(provider_key, public_config)
        .and_then(|key| registry.manifest(key))
        .or_else(|| registry.manifest(provider_key))
}

pub fn manifest_json(manifest: &ProviderManifest) -> Value {
    let oauth = manifest.oauth.unwrap_or(OAuthStatus::UNSUPPORTED);
    let mut value = serde_json::to_value(manifest).unwrap_or(Value::Null);
    if let Some(obj) = value.as_object_mut() {
        obj.insert("oauth_configured".to_string(), json!(oauth.configured));
        obj.insert(
            "oauth".to_string(),
            json!({"supported": oauth.supported, "configured": oauth.configured}),
        );
    }
    value
}

pub fn connection_json(connection: &ChannelConnection) -> Value {
    let verified = connection.last_test_status.as_deref() == Some("passed")
        && !matches!(connection.health_status.as_str(), "degraded" | "unhealthy");
    json!({
        "connection_id": connection.connection_id.to_string(),
        "channel": connection.channel.as_str(),
        "channel_label": channel_label(connection.channel),
        "provider_key": connection.provider_key,
        "name": connection.name,
        "status": connection.status,
        "verified": verified,
        "credential_source": connection.credential_source,
        "auth_type": connection.auth_type,
        "secret_version": connection.secret_version,
        "public_config": connection.public_config,
        "has_credentials": connection.has_credentials,
        "oauth_expires_at": fmt_opt(connection.oauth_expires_at),
        "oauth_scopes": connection.oauth_scopes,
        "last_tested_at": fmt_opt(connection.last_tested_at),
        "last_test_status": connection.last_test_status,
        "last_test_error": connection.last_test_error,
        "last_test_latency_ms": connection.last_test_latency_ms,
        "health_status": connection.health_status,
        "health_detail": connection.health_detail,
        "last_healthy_at": fmt_opt(connection.last_healthy_at),
        "last_failure_at": fmt_opt(connection.last_failure_at),
        "route_priority": connection.route_priority,
        "route_enabled": connection.route_enabled,
        "route_is_default": connection.route_is_default,
        "created_by": connection.created_by,
        "created_at": fmt_ts(connection.created_at),
        "updated_at": fmt_ts(connection.updated_at),
    })
}

pub fn callback_url_for(
    request: &Request,
    connection: &ChannelConnection,
    manifest: Option<&ProviderManifest>,
) -> Option<String> {
    let manifest = manifest?;
    if !manifest.capabilities.inbound_callbacks {
        return None;
    }
    Some(format!(
        "{}/webhooks/providers/{}/{}",
        public_base_url(request),
        connection.provider_key,
        connection.connection_id
    ))
}

pub fn connection_detail_json(
    request: &Request,
    connection: &ChannelConnection,
    registry: &ProviderRegistry,
) -> Value {
    let manifest = manifest_lookup(
        registry,
        &connection.provider_key,
        &connection.public_config,
    );
    let callback_url = callback_url_for(request, connection, manifest.as_ref());
    json!({
        "connection": connection_json(connection),
        "routing": {
            "priority": connection.route_priority,
            "enabled": connection.route_enabled,
            "is_default": connection.route_is_default,
        },
        "manifest": manifest.as_ref().map(manifest_json),
        "capabilities": manifest.as_ref().map(|m| m.capabilities.clone()),
        "callback_url": callback_url,
    })
}

pub fn custom_provider_json(provider: &CustomProvider) -> Value {
    json!({
        "provider_key": provider.provider_key,
        "channel": provider.channel.as_str(),
        "name": provider.name,
        "description": provider.description,
        "accent": provider.accent,
        "initials": provider.initials,
        "auth_type": provider.auth_type,
        "config_schema": provider.config_schema,
        "request_template": provider.request_template,
        "response_mapping": provider.response_mapping,
        "callback_enabled": provider.callback_enabled,
        "capabilities": provider.capabilities,
        "status": provider.status,
        "created_by": provider.created_by,
        "created_at": fmt_ts(provider.created_at),
        "updated_at": fmt_ts(provider.updated_at),
    })
}

pub fn custom_definition(
    provider: &CustomProvider,
) -> open_engage_connectors::channels::custom::CustomProviderDefinition {
    open_engage_connectors::channels::custom::CustomProviderDefinition {
        provider_key: provider.provider_key.clone(),
        channel: provider.channel,
        name: provider.name.clone(),
        description: provider.description.clone(),
        accent: provider.accent.clone(),
        initials: provider.initials.clone(),
        auth_type: provider.auth_type.clone(),
        config_schema: provider.config_schema.clone(),
        request_template: provider.request_template.clone(),
        response_mapping: provider.response_mapping.clone(),
        callback_enabled: provider.callback_enabled,
        capabilities: provider.capabilities.clone(),
        status: provider.status.clone(),
    }
}

pub fn safe_provider_detail(error: &ProviderError, credentials: &Value) -> (String, String) {
    let code = provider_error_code(error);
    let detail = match error {
        ProviderError::Permanent { reason, .. }
            if reason == "ssrf_blocked" || reason == "invalid_endpoint_url" =>
        {
            "provider endpoint URL is not allowed".to_string()
        }
        _ => {
            let redacted = redact_text(&error.to_string(), &secret_strings_in(credentials));
            truncate_error_text(&redacted, 300)
        }
    };
    (code.to_string(), detail)
}

pub fn provider_error_code(error: &ProviderError) -> &'static str {
    match error {
        ProviderError::Config(message) => classify_config_message(&message.to_ascii_lowercase()),
        ProviderError::AuthExpired(_) => "provider_auth_failed",
        ProviderError::Retryable { .. } => "provider_unavailable",
        ProviderError::RateLimited { .. } => "provider_rate_limited",
        ProviderError::Permanent { reason, .. } => match reason.as_str() {
            "ssrf_blocked" => "ssrf_blocked",
            "invalid_endpoint_url" => "invalid_endpoint_url",
            "unsupported" | "provider_unsupported_capability" => "provider_unsupported_capability",
            "oauth_state_invalid" => "oauth_state_invalid",
            "oauth_exchange_failed" => "oauth_exchange_failed",
            "callback_signature_invalid" => "callback_signature_invalid",
            "invalid_callback_payload" => "invalid_callback_payload",
            _ => "provider_rejected",
        },
        ProviderError::Ambiguous(_) => "provider_ambiguous",
    }
}

fn classify_config_message(lower: &str) -> &'static str {
    if lower.contains("unknown provider")
        || lower.contains("not available for channel")
        || lower.contains("is disabled")
    {
        "invalid_provider"
    } else if lower.contains("not support") || lower.contains("unsupported") {
        "provider_unsupported_capability"
    } else if lower.contains("required")
        || lower.contains("require")
        || lower.contains("not set")
        || lower.contains("missing")
    {
        "secret_field_missing"
    } else if lower.contains("url")
        && (lower.contains("invalid") || lower.contains("valid") || lower.contains("must"))
    {
        "invalid_endpoint_url"
    } else {
        "provider_config_invalid"
    }
}

pub fn provider_error_response(error: &ProviderError, credentials: &Value) -> Response {
    let (code, detail) = safe_provider_detail(error, credentials);
    prob(422, &code, "Unprocessable Entity", &detail)
}

pub fn storage_error_response(
    error: open_engage_storage::StorageError,
    not_found_code: &str,
) -> Response {
    match error {
        open_engage_storage::StorageError::NotFound(message) => {
            prob(404, not_found_code, "Not Found", &message)
        }
        open_engage_storage::StorageError::Invalid(message) => {
            if message.to_ascii_lowercase().contains("read-only") {
                prob(
                    409,
                    "connection_read_only",
                    "Conflict",
                    "environment-managed connection is read-only",
                )
            } else {
                prob(422, "invalid_payload", "Invalid payload", &message)
            }
        }
        open_engage_storage::StorageError::Conflict(message) => {
            prob(409, "conflict", "Conflict", &message)
        }
        open_engage_storage::StorageError::Db(error) => {
            tracing::warn!(%error, "channel storage error");
            internal()
        }
        open_engage_storage::StorageError::Runtime(error) => {
            tracing::warn!(%error, "channel storage error");
            internal()
        }
    }
}

pub fn validate_credentials_object(value: &Value) -> Result<(), Response> {
    let Some(obj) = value.as_object() else {
        return Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "credentials must be a JSON object",
            "credentials",
            "invalid_credentials",
            "credentials must be a JSON object",
        ));
    };
    if obj.len() > 20 {
        return Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "credentials must have at most 20 entries",
            "credentials",
            "invalid_credentials",
            "credentials must have at most 20 entries",
        ));
    }
    for (key, value) in obj {
        let valid_key = (1..=40).contains(&key.len())
            && key
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if !valid_key {
            return Err(problem_field(
                422,
                "invalid_payload",
                "Invalid payload",
                &format!("invalid credential key '{key}'"),
                "credentials",
                "invalid_credentials",
                &format!("invalid credential key '{key}'"),
            ));
        }
        let valid_value = value
            .as_str()
            .is_some_and(|s| !s.trim().is_empty() && s.chars().count() <= 16_384);
        if !valid_value {
            return Err(problem_field(
                422,
                "invalid_payload",
                "Invalid payload",
                "credential values must be non-empty strings",
                "credentials",
                "invalid_credentials",
                "credential values must be non-empty strings",
            ));
        }
    }
    Ok(())
}

/// Validate credentials + public config against a resolved adapter.
pub fn validate_connection_config(
    adapter: &dyn open_engage_connectors::channels::ChannelProviderAdapter,
    public_config: &Value,
    credentials: &Value,
) -> Result<(), Response> {
    if let Err(error) =
        open_engage_connectors::channels::credentials::required_secret_fields_present(
            &adapter.manifest(),
            credentials,
        )
    {
        return Err(provider_error_response(&error, credentials));
    }
    adapter
        .validate_config(public_config, credentials)
        .map_err(|error| provider_error_response(&error, credentials))
}

pub fn resolve_adapter(
    registry: &ProviderRegistry,
    provider_key: &str,
    channel: ChannelKind,
    public_config: &Value,
) -> Result<std::sync::Arc<dyn open_engage_connectors::channels::ChannelProviderAdapter>, Response>
{
    registry
        .resolve(provider_key, channel, public_config)
        .map_err(|error| {
            let credentials = json!({});
            provider_error_response(&error, &credentials)
        })
}

pub fn default_storage_auth_type(
    manifest: &ProviderManifest,
    requested: Option<&str>,
) -> Result<String, Response> {
    let allowed_manifest = manifest
        .auth_types
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let chosen = match requested {
        Some(value) => value,
        None => allowed_manifest.first().copied().unwrap_or("api_key"),
    };
    let normalized = match chosen {
        "bearer" | "hmac" | "header" => "token",
        other if cstore::AUTH_TYPES.contains(&other) => other,
        _ => "api_key",
    };
    let matches_storage_alias = allowed_manifest.iter().any(|raw| {
        (*raw == chosen)
            || matches!(*raw, "bearer" | "hmac" | "header") && normalized == "token"
            || *raw == normalized
    });
    if !allowed_manifest.is_empty() && !allowed_manifest.contains(&chosen) && !matches_storage_alias
    {
        return Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "auth_type is not supported by this provider",
            "auth_type",
            "invalid_auth_type",
            "auth_type is not supported by this provider",
        ));
    }
    Ok(normalized.to_string())
}

pub fn route_entry_json(
    route: &cstore::ChannelRoute,
    connections: &std::collections::HashMap<Uuid, ChannelConnection>,
) -> Value {
    let connection = connections.get(&route.connection_id);
    let verified = connection.is_some_and(|c| {
        c.last_test_status.as_deref() == Some("passed")
            && !matches!(c.health_status.as_str(), "degraded" | "unhealthy")
    });
    json!({
        "connection_id": route.connection_id.to_string(),
        "provider_key": route.provider_key,
        "connection_name": route.connection_name,
        "priority": route.priority,
        "is_default": route.is_default,
        "enabled": route.enabled,
        "status": connection.map(|c| c.status.clone()).unwrap_or_else(|| "disabled".to_string()),
        "health_status": connection.map(|c| c.health_status.clone()),
        "verified": verified,
    })
}

pub fn btree_headers(request: &Request) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (name, value) in request.headers() {
        if let Ok(text) = value.to_str() {
            let key = name.as_str().to_ascii_lowercase();
            out.entry(key).or_insert_with(|| text.to_string());
        }
    }
    out
}

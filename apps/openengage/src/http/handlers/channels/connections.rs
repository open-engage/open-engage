use super::common::*;
use crate::services::ServiceState;

use chrono::Utc;
use open_engage_connectors::channels::credentials::{redact_text, secret_strings_in};
use open_engage_connectors::channels::env_credentials::resolve_environment_credentials_from_process;
use open_engage_connectors::channels::http::{shared_client, truncate_error_text};
use open_engage_connectors::channels::{NonDestructiveTest, ProviderContext, ProviderError};
use open_engage_domain::Scope;
use open_engage_storage::channels::{self as cstore, ChannelConnectionPatch, NewChannelConnection};

use crate::http::handlers::common::field_err;

fn provider_unsupported(provider_key: &str, capability: &str) -> Response {
    prob(
        422,
        "provider_unsupported_capability",
        "Unprocessable Entity",
        &format!("provider '{provider_key}' does not support {capability}"),
    )
}

fn connection_read_only() -> Response {
    prob(
        409,
        "connection_read_only",
        "Conflict",
        "environment-managed connection is read-only",
    )
}

fn name_from_value(
    value: Option<&Value>,
    fallback: Option<&str>,
) -> Result<Option<String>, Response> {
    match value {
        None | Some(Value::Null) => Ok(fallback.map(str::to_string)),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.chars().count() > 200 {
                return Err(field_err(
                    "name",
                    "invalid_payload",
                    "name must be 1..200 chars",
                ));
            }
            Ok(Some(trimmed.to_string()))
        }
        Some(_) => Err(field_err(
            "name",
            "invalid_payload",
            "name must be 1..200 chars",
        )),
    }
}

fn public_config_from_value(value: Option<&Value>, default: Value) -> Result<Value, Response> {
    let Some(value) = value else {
        return Ok(default);
    };
    if !value.is_object() {
        return Err(field_err(
            "public_config",
            "invalid_public_config",
            "public_config must be a JSON object",
        ));
    }
    let filtered = cstore::strip_secret_fields(value);
    cstore::validate_public_config(&filtered)
        .map_err(|error| field_err("public_config", "invalid_public_config", &error.to_string()))?;
    Ok(filtered)
}

fn credentials_from_value(value: Option<&Value>, default: Value) -> Result<Value, Response> {
    let value = match value {
        None | Some(Value::Null) => default,
        Some(value) => value.clone(),
    };
    if !value.is_object() {
        return Err(field_err(
            "credentials",
            "invalid_credentials",
            "credentials must be a JSON object",
        ));
    }
    validate_credentials_object(&value)?;
    Ok(value)
}

fn string_field(
    obj: &Map<String, Value>,
    key: &str,
    required: bool,
) -> Result<Option<String>, Response> {
    match obj.get(key) {
        None | Some(Value::Null) if !required => Ok(None),
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Err(field_err(
                    key,
                    "invalid_payload",
                    &format!("{key} must not be empty"),
                ))
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        _ => Err(field_err(
            key,
            "invalid_payload",
            &format!("{key} must be a non-empty string"),
        )),
    }
}

pub(crate) async fn list_connections(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let channel = channel_from_route(request)?;
    let include_disabled = query_flag(request, "include_disabled");
    let svc = svc_or_internal(state).await?;
    let rows = cstore::list_channel_connections(&svc.pool, Some(channel))
        .await
        .map_err(|error| {
            tracing::warn!(%error, "list channel connections failed");
            internal()
        })?;
    let data: Vec<Value> = rows
        .iter()
        .filter(|row| include_disabled || row.status != "disabled")
        .map(connection_json)
        .collect();
    Ok(json_resp(
        json!({
            "channel": channel.as_str(),
            "channel_label": channel_label(channel),
            "count": data.len(),
            "data": data,
        }),
        200,
    ))
}

pub(crate) async fn create_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let channel = channel_from_route(request)?;
    let obj = body_object(request)?;
    if let Some(problem) = reject_unknown_fields(
        &obj,
        &[
            "provider_key",
            "name",
            "auth_type",
            "credentials",
            "public_config",
        ],
    ) {
        return Err(problem);
    }
    let provider_key = string_field(&obj, "provider_key", true)?.ok_or_else(|| {
        field_err(
            "provider_key",
            "invalid_provider",
            "provider_key is required",
        )
    })?;
    if matches!(
        provider_key.as_str(),
        cstore::BUILTIN_IN_APP_PROVIDER_KEY | cstore::WEBHOOK_BRIDGE_PROVIDER_KEY
    ) {
        return Err(provider_unsupported(&provider_key, "connections"));
    }
    let public_config = public_config_from_value(obj.get("public_config"), json!({}))?;
    let credentials = credentials_from_value(obj.get("credentials"), json!({}))?;
    let requested_auth = match obj.get("auth_type") {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) if !raw.trim().is_empty() => Some(raw.trim().to_string()),
        Some(_) => {
            return Err(field_err(
                "auth_type",
                "invalid_auth_type",
                "auth_type must be a non-empty string",
            ));
        }
    };
    let svc = svc_or_internal(state).await?;
    let registry = registry_or_internal(&svc.pool).await?;
    let adapter = resolve_adapter(&registry, &provider_key, channel, &public_config)?;
    let manifest = adapter.manifest();
    let auth_type = default_storage_auth_type(&manifest, requested_auth.as_deref())?;
    validate_connection_config(&*adapter, &public_config, &credentials)?;
    let name = name_from_value(obj.get("name"), Some(&manifest.name))?
        .unwrap_or_else(|| manifest.name.clone());
    let created = cstore::create_channel_connection(
        &svc.pool,
        &svc.config.master_key,
        &NewChannelConnection {
            channel,
            provider_key: provider_key.clone(),
            name: name.clone(),
            status: None,
            auth_type,
            credentials,
            public_config,
            created_by: Some(principal.actor.clone()),
        },
    )
    .await
    .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    audit_event(
        &svc.pool,
        "connection.created",
        &principal,
        "channel_connection",
        &created.connection_id.to_string(),
        &json!({
            "provider_key": created.provider_key,
            "channel": created.channel.as_str(),
            "name": created.name,
        }),
    )
    .await;
    let detail = connection_detail_json(request, &created, &registry);
    Ok(json_resp_location(
        201,
        detail,
        Some(format!(
            "/v1/channels/connections/{}",
            created.connection_id
        )),
    ))
}

async fn load_connection(
    pool: &sqlx::PgPool,
    connection_id: Uuid,
) -> Result<open_engage_storage::channels::ChannelConnection, Response> {
    cstore::get_channel_connection(pool, connection_id)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "get channel connection failed");
            internal()
        })?
        .ok_or_else(connection_not_found)
}

pub(crate) async fn get_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let connection = load_connection(&svc.pool, id).await?;
    let registry = registry_or_internal(&svc.pool).await?;
    Ok(json_resp(
        connection_detail_json(request, &connection, &registry),
        200,
    ))
}

fn merge_credentials(existing: &Value, incoming: &Value) -> Result<(Value, bool), Response> {
    let Some(incoming_obj) = incoming.as_object() else {
        return Err(field_err(
            "credentials",
            "invalid_credentials",
            "credentials must be a JSON object",
        ));
    };
    let mut merged = existing.as_object().cloned().unwrap_or_default();
    let mut changed = false;
    for (key, value) in incoming_obj {
        match value {
            Value::Null => {}
            Value::String(text) if text.trim().is_empty() => {}
            Value::String(_) => {
                if merged.get(key) != Some(value) {
                    changed = true;
                }
                merged.insert(key.clone(), value.clone());
            }
            _ => {
                return Err(field_err(
                    "credentials",
                    "invalid_credentials",
                    "credential values must be non-empty strings",
                ));
            }
        }
    }
    let merged = Value::Object(merged);
    validate_credentials_object(&merged)?;
    Ok((merged, changed))
}

pub(crate) async fn patch_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let existing = load_connection(&svc.pool, id).await?;
    if existing.is_environment() {
        return Err(connection_read_only());
    }
    let obj = body_object(request)?;
    if let Some(problem) =
        reject_unknown_fields(&obj, &["name", "auth_type", "public_config", "credentials"])
    {
        return Err(problem);
    }
    let mut fields: Vec<String> = Vec::new();
    let name = name_from_value(obj.get("name"), None)?;
    if name.is_some() {
        fields.push("name".into());
    }
    let public_config = if obj.contains_key("public_config") {
        let value =
            public_config_from_value(obj.get("public_config"), existing.public_config.clone())?;
        if value != existing.public_config {
            fields.push("public_config".into());
        }
        value
    } else {
        existing.public_config.clone()
    };
    let runtime =
        cstore::load_channel_connection_runtime_config(&svc.pool, &svc.config.master_key, id)
            .await
            .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    let existing_credentials = runtime.credentials.unwrap_or_else(|| json!({}));
    let registry = registry_or_internal(&svc.pool).await?;
    let adapter = resolve_adapter(
        &registry,
        &existing.provider_key,
        existing.channel,
        &public_config,
    )?;
    let manifest = adapter.manifest();
    let auth_type = match obj.get("auth_type") {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) if !raw.trim().is_empty() => {
            let normalized = default_storage_auth_type(&manifest, Some(raw.trim()))?;
            if normalized != existing.auth_type {
                fields.push("auth_type".into());
            }
            Some(normalized)
        }
        Some(_) => {
            return Err(field_err(
                "auth_type",
                "invalid_auth_type",
                "auth_type must be a non-empty string",
            ));
        }
    };
    let mut patch = ChannelConnectionPatch {
        name,
        auth_type,
        public_config: if obj.contains_key("public_config") {
            Some(public_config.clone())
        } else {
            None
        },
        ..ChannelConnectionPatch::default()
    };
    let credentials = if let Some(incoming) = obj.get("credentials") {
        let (merged, changed) = merge_credentials(&existing_credentials, incoming)?;
        if changed {
            fields.push("credentials".into());
            patch.credentials = Some(merged.clone());
        }
        merged
    } else {
        existing_credentials.clone()
    };
    validate_connection_config(&*adapter, &public_config, &credentials)?;
    let updated = cstore::update_channel_connection(&svc.pool, &svc.config.master_key, id, &patch)
        .await
        .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    audit_event(
        &svc.pool,
        "connection.updated",
        &principal,
        "channel_connection",
        &id.to_string(),
        &json!({
            "provider_key": updated.provider_key,
            "channel": updated.channel.as_str(),
            "fields": fields,
        }),
    )
    .await;
    Ok(json_resp(
        connection_detail_json(request, &updated, &registry),
        200,
    ))
}

pub(crate) async fn delete_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let existing = load_connection(&svc.pool, id).await?;
    if existing.is_environment() {
        return Err(connection_read_only());
    }
    let deleted = cstore::delete_channel_connection(&svc.pool, id)
        .await
        .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    if !deleted {
        return Err(connection_not_found());
    }
    audit_event(
        &svc.pool,
        "connection.deleted",
        &principal,
        "channel_connection",
        &id.to_string(),
        &json!({
            "provider_key": existing.provider_key,
            "channel": existing.channel.as_str(),
        }),
    )
    .await;
    Ok(json_resp(
        json!({"deleted": true, "connection_id": id.to_string()}),
        200,
    ))
}

fn status_for_enable(
    connection: &open_engage_storage::channels::ChannelConnection,
) -> &'static str {
    match connection.last_test_status.as_deref() {
        Some("passed")
            if !matches!(connection.health_status.as_str(), "degraded" | "unhealthy") =>
        {
            "connected"
        }
        Some("failed") => "needs_attention",
        _ if matches!(connection.health_status.as_str(), "degraded" | "unhealthy") => {
            "needs_attention"
        }
        _ => "pending",
    }
}

pub(crate) async fn disable_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let existing = load_connection(&svc.pool, id).await?;
    if existing.is_environment() {
        return Err(connection_read_only());
    }
    match cstore::update_channel_route(&svc.pool, existing.channel, id, None, None, Some(false))
        .await
    {
        Ok(_) => {}
        Err(open_engage_storage::StorageError::NotFound(_)) => {}
        Err(error) => return Err(storage_error_response(error, "connection_not_found")),
    }
    let patch = ChannelConnectionPatch {
        status: Some("disabled".to_string()),
        ..ChannelConnectionPatch::default()
    };
    let updated = cstore::update_channel_connection(&svc.pool, &svc.config.master_key, id, &patch)
        .await
        .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    audit_event(
        &svc.pool,
        "connection.disabled",
        &principal,
        "channel_connection",
        &id.to_string(),
        &json!({
            "provider_key": updated.provider_key,
            "channel": updated.channel.as_str(),
        }),
    )
    .await;
    let registry = registry_or_internal(&svc.pool).await?;
    Ok(json_resp(
        connection_detail_json(request, &updated, &registry),
        200,
    ))
}

pub(crate) async fn enable_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let existing = load_connection(&svc.pool, id).await?;
    if existing.is_environment() {
        return Err(connection_read_only());
    }
    let new_status = status_for_enable(&existing);
    let patch = ChannelConnectionPatch {
        status: Some(new_status.to_string()),
        ..ChannelConnectionPatch::default()
    };
    let updated = cstore::update_channel_connection(&svc.pool, &svc.config.master_key, id, &patch)
        .await
        .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    audit_event(
        &svc.pool,
        "connection.enabled",
        &principal,
        "channel_connection",
        &id.to_string(),
        &json!({
            "provider_key": updated.provider_key,
            "channel": updated.channel.as_str(),
            "status": updated.status,
        }),
    )
    .await;
    let registry = registry_or_internal(&svc.pool).await?;
    Ok(json_resp(
        connection_detail_json(request, &updated, &registry),
        200,
    ))
}

fn sanitize_detail(detail: &str, credentials: &Value) -> String {
    let redacted = redact_text(detail, &secret_strings_in(credentials));
    truncate_error_text(&redacted, 300)
}

fn is_auth_failure(error: &ProviderError) -> bool {
    match error {
        ProviderError::AuthExpired(_) => true,
        ProviderError::Permanent { reason, .. } => {
            matches!(reason.as_str(), "provider_auth_failed" | "auth_failed")
        }
        ProviderError::Config(message) => {
            let lower = message.to_ascii_lowercase();
            lower.contains("invalid api key")
                || lower.contains("invalid token")
                || lower.contains("unauthorized")
                || lower.contains("authentication")
        }
        _ => false,
    }
}

pub(crate) async fn test_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let connection = load_connection(&svc.pool, id).await?;
    if connection.status == "disabled" {
        return Err(prob(
            409,
            "connection_unhealthy",
            "Conflict",
            "disabled connection cannot be tested; enable it first",
        ));
    }
    let registry = registry_or_internal(&svc.pool).await?;
    let adapter = resolve_adapter(
        &registry,
        &connection.provider_key,
        connection.channel,
        &connection.public_config,
    )?;
    let manifest = adapter.manifest();
    if manifest.capabilities.non_destructive_test == NonDestructiveTest::Unsupported {
        return Err(prob(
            422,
            "test_unsupported_for_provider",
            "Unprocessable Entity",
            "this provider does not support non-destructive connection tests",
        ));
    }
    let runtime =
        cstore::load_channel_connection_runtime_config(&svc.pool, &svc.config.master_key, id)
            .await
            .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    let credentials = match runtime.credentials {
        Some(credentials) => credentials,
        None => resolve_environment_credentials_from_process(
            &connection.provider_key,
            connection.channel,
            &connection.public_config,
        )
        .map_err(|error| provider_error_response(&error, &json!({})))?,
    };
    validate_connection_config(&*adapter, &connection.public_config, &credentials)?;
    let client = shared_client().map_err(|error| provider_error_response(&error, &credentials))?;
    let ctx = ProviderContext::new(
        &client,
        connection.connection_id,
        connection.channel,
        &connection.provider_key,
        &credentials,
        &connection.public_config,
        public_base_url(request),
    );
    let capability = manifest.capabilities.non_destructive_test;
    let started = std::time::Instant::now();
    match adapter.test_connection(&ctx).await {
        Ok(outcome) => {
            let measured = started.elapsed().as_millis().min(600_000) as i64;
            let latency = if outcome.latency_ms > 0 {
                outcome.latency_ms.min(600_000) as i64
            } else {
                measured.max(1)
            };
            let latency_i32 = i32::try_from(latency).unwrap_or(600_000);
            if let Some(rotation) = outcome.rotated_credentials
                && !connection.is_environment()
            {
                let rotation_patch = ChannelConnectionPatch {
                    credentials: Some(rotation.credentials),
                    oauth_expires_at: rotation.expires_at,
                    oauth_scopes: rotation.scopes,
                    ..ChannelConnectionPatch::default()
                };
                cstore::update_channel_connection(
                    &svc.pool,
                    &svc.config.master_key,
                    id,
                    &rotation_patch,
                )
                .await
                .map_err(|error| storage_error_response(error, "connection_not_found"))?;
            }
            let detail = sanitize_detail(&outcome.detail, &credentials);
            let updated = cstore::record_channel_connection_test(
                &svc.pool,
                id,
                outcome.ok,
                if outcome.ok { None } else { Some(&detail) },
                Some(latency_i32),
            )
            .await
            .map_err(|error| storage_error_response(error, "connection_not_found"))?;
            audit_event(
                &svc.pool,
                "connection.test",
                &principal,
                "channel_connection",
                &id.to_string(),
                &json!({
                    "provider_key": updated.provider_key,
                    "channel": updated.channel.as_str(),
                    "ok": outcome.ok,
                    "capability": outcome.capability.as_str(),
                }),
            )
            .await;
            Ok(json_resp(
                json!({
                    "ok": outcome.ok,
                    "capability": outcome.capability.as_str(),
                    "detail": detail,
                    "latency_ms": latency,
                    "checked_at": fmt_ts(outcome.checked_at),
                    "connection": connection_json(&updated),
                }),
                200,
            ))
        }
        Err(error) => {
            let (code, detail) = safe_provider_detail(&error, &credentials);
            let measured = started.elapsed().as_millis().clamp(1, 600_000) as i64;
            let latency_i32 = i32::try_from(measured).unwrap_or(600_000);
            let updated = cstore::record_channel_connection_test(
                &svc.pool,
                id,
                false,
                Some(&detail),
                Some(latency_i32),
            )
            .await
            .map_err(|error| storage_error_response(error, "connection_not_found"))?;
            audit_event(
                &svc.pool,
                "connection.test",
                &principal,
                "channel_connection",
                &id.to_string(),
                &json!({
                    "provider_key": updated.provider_key,
                    "channel": updated.channel.as_str(),
                    "ok": false,
                    "capability": capability.as_str(),
                    "code": code,
                }),
            )
            .await;
            if is_auth_failure(&error) {
                audit_event(
                    &svc.pool,
                    "connection.auth_failed",
                    &principal,
                    "channel_connection",
                    &id.to_string(),
                    &json!({
                        "provider_key": updated.provider_key,
                        "channel": updated.channel.as_str(),
                        "code": code,
                    }),
                )
                .await;
            }
            Ok(json_resp(
                json!({
                    "ok": false,
                    "capability": capability.as_str(),
                    "detail": detail,
                    "latency_ms": measured,
                    "checked_at": fmt_ts(Utc::now()),
                    "connection": connection_json(&updated),
                }),
                200,
            ))
        }
    }
}

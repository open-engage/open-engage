use super::common::*;
use crate::services::ServiceState;

use crate::http::handlers::common::field_err;
use open_engage_connectors::channels::custom::{
    CustomProviderDefinition, custom_provider_manifest, validate_custom_provider_definition,
};
use open_engage_domain::Scope;
use open_engage_storage::channels::{CustomProviderPatch, NewCustomProvider};

const CREATE_FIELDS: &[&str] = &[
    "provider_key",
    "channel",
    "name",
    "description",
    "accent",
    "initials",
    "auth_type",
    "config_schema",
    "request_template",
    "response_mapping",
    "callback_enabled",
    "capabilities",
];

const PATCH_FIELDS: &[&str] = &[
    "name",
    "description",
    "accent",
    "initials",
    "auth_type",
    "config_schema",
    "request_template",
    "response_mapping",
    "callback_enabled",
    "capabilities",
    "status",
];

fn custom_not_found() -> Response {
    prob(
        404,
        "custom_provider_not_found",
        "Not Found",
        "custom provider not found",
    )
}

fn optional_string(
    obj: &Map<String, Value>,
    key: &str,
) -> Result<Option<Option<String>>, Response> {
    match obj.get(key) {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(Value::String(raw)) => Ok(Some(Some(raw.trim().to_string()))),
        Some(_) => Err(field_err(
            key,
            "invalid_payload",
            &format!("{key} must be a string"),
        )),
    }
}

fn required_string(obj: &Map<String, Value>, key: &str) -> Result<String, Response> {
    match obj.get(key) {
        Some(Value::String(raw)) if !raw.trim().is_empty() => Ok(raw.trim().to_string()),
        _ => Err(field_err(
            key,
            "invalid_payload",
            &format!("{key} must be a non-empty string"),
        )),
    }
}

fn array_value(obj: &Map<String, Value>, key: &str, default: Value) -> Result<Value, Response> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(value) if value.is_array() => Ok(value.clone()),
        Some(_) => Err(field_err(
            key,
            "invalid_payload",
            &format!("{key} must be a JSON array"),
        )),
    }
}

fn object_value(obj: &Map<String, Value>, key: &str, default: Value) -> Result<Value, Response> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(value) if value.is_object() => Ok(value.clone()),
        Some(_) => Err(field_err(
            key,
            "invalid_payload",
            &format!("{key} must be a JSON object"),
        )),
    }
}

fn bool_value(obj: &Map<String, Value>, key: &str, default: bool) -> Result<bool, Response> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(field_err(
            key,
            "invalid_payload",
            &format!("{key} must be a boolean"),
        )),
    }
}

fn validate_initials(initials: &Option<String>) -> Result<(), Response> {
    if initials
        .as_ref()
        .is_some_and(|value| value.chars().count() > 4)
    {
        return Err(field_err(
            "initials",
            "invalid_payload",
            "initials must be at most 4 characters",
        ));
    }
    Ok(())
}

fn definition_from_create(obj: &Map<String, Value>) -> Result<CustomProviderDefinition, Response> {
    let provider_key = required_string(obj, "provider_key")?;
    let channel = channel_from_value(obj.get("channel"))?;
    let name = required_string(obj, "name")?;
    if name.chars().count() > 120 {
        return Err(field_err(
            "name",
            "invalid_payload",
            "name must be at most 120 characters",
        ));
    }
    let description = optional_string(obj, "description")?.flatten();
    let accent = optional_string(obj, "accent")?.flatten();
    let initials = optional_string(obj, "initials")?.flatten();
    validate_initials(&initials)?;
    let auth_type = required_string(obj, "auth_type")?;
    let status = match obj.get("status") {
        None | Some(Value::Null) => "active".to_string(),
        Some(Value::String(raw)) => raw.trim().to_string(),
        Some(_) => {
            return Err(field_err(
                "status",
                "invalid_payload",
                "status must be a string",
            ));
        }
    };
    Ok(CustomProviderDefinition {
        provider_key,
        channel,
        name,
        description,
        accent,
        initials,
        auth_type,
        config_schema: array_value(obj, "config_schema", json!([]))?,
        request_template: object_value(obj, "request_template", json!({}))?,
        response_mapping: object_value(obj, "response_mapping", json!({}))?,
        callback_enabled: bool_value(obj, "callback_enabled", false)?,
        capabilities: object_value(obj, "capabilities", json!({}))?,
        status,
    })
}

fn apply_patch(
    existing: &open_engage_storage::channels::CustomProvider,
    obj: &Map<String, Value>,
) -> Result<(CustomProviderDefinition, CustomProviderPatch), Response> {
    let mut definition = custom_definition(existing);
    let mut patch = CustomProviderPatch::default();
    if let Some(name) = optional_string(obj, "name")? {
        let Some(name) = name else {
            return Err(field_err(
                "name",
                "invalid_payload",
                "name must be a non-empty string",
            ));
        };
        if name.is_empty() || name.chars().count() > 120 {
            return Err(field_err(
                "name",
                "invalid_payload",
                "name must be 1..120 chars",
            ));
        }
        definition.name = name.clone();
        patch.name = Some(name);
    }
    if let Some(description) = optional_string(obj, "description")? {
        definition.description = description.clone();
        patch.description = description;
    }
    if let Some(accent) = optional_string(obj, "accent")? {
        definition.accent = accent.clone();
        patch.accent = accent;
    }
    if let Some(initials) = optional_string(obj, "initials")? {
        definition.initials = initials.clone();
        patch.initials = initials;
    }
    validate_initials(&definition.initials)?;
    if let Some(auth_type) = optional_string(obj, "auth_type")? {
        let Some(auth_type) = auth_type else {
            return Err(field_err(
                "auth_type",
                "invalid_payload",
                "auth_type must be a non-empty string",
            ));
        };
        if auth_type.is_empty() {
            return Err(field_err(
                "auth_type",
                "invalid_payload",
                "auth_type must be a non-empty string",
            ));
        }
        definition.auth_type = auth_type.clone();
        patch.auth_type = Some(auth_type);
    }
    if obj.contains_key("config_schema") {
        let value = array_value(obj, "config_schema", json!([]))?;
        definition.config_schema = value.clone();
        patch.config_schema = Some(value);
    }
    if obj.contains_key("request_template") {
        let value = object_value(obj, "request_template", json!({}))?;
        definition.request_template = value.clone();
        patch.request_template = Some(value);
    }
    if obj.contains_key("response_mapping") {
        let value = object_value(obj, "response_mapping", json!({}))?;
        definition.response_mapping = value.clone();
        patch.response_mapping = Some(value);
    }
    if obj.contains_key("callback_enabled") {
        let value = bool_value(obj, "callback_enabled", false)?;
        definition.callback_enabled = value;
        patch.callback_enabled = Some(value);
    }
    if obj.contains_key("capabilities") {
        let value = object_value(obj, "capabilities", json!({}))?;
        definition.capabilities = value.clone();
        patch.capabilities = Some(value);
    }
    if let Some(status) = optional_string(obj, "status")? {
        let Some(status) = status else {
            return Err(field_err(
                "status",
                "invalid_payload",
                "status must be active or disabled",
            ));
        };
        definition.status = status.clone();
        patch.status = Some(status);
    }
    Ok((definition, patch))
}

fn validated_manifest(definition: &CustomProviderDefinition) -> Result<Value, Response> {
    validate_custom_provider_definition(definition)
        .map_err(|error| provider_error_response(&error, &json!({})))?;
    let manifest = custom_provider_manifest(definition)
        .map_err(|error| provider_error_response(&error, &json!({})))?;
    Ok(manifest_json(&manifest))
}

pub(crate) async fn list_custom_providers(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let rows = cstore::list_custom_providers(&svc.pool)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "list custom providers failed");
            internal()
        })?;
    let data: Vec<Value> = rows.iter().map(custom_provider_json).collect();
    Ok(json_resp(json!({"count": data.len(), "data": data}), 200))
}

pub(crate) async fn create_custom_provider(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let obj = body_object(request)?;
    if let Some(problem) = reject_unknown_fields(&obj, CREATE_FIELDS) {
        return Err(problem);
    }
    let definition = definition_from_create(&obj)?;
    validated_manifest(&definition)?;
    let svc = svc_or_internal(state).await?;
    let created = cstore::create_custom_provider(
        &svc.pool,
        &NewCustomProvider {
            provider_key: definition.provider_key.clone(),
            channel: definition.channel,
            name: definition.name.clone(),
            description: definition.description.clone(),
            accent: definition.accent.clone(),
            initials: definition.initials.clone(),
            auth_type: definition.auth_type.clone(),
            config_schema: definition.config_schema.clone(),
            request_template: definition.request_template.clone(),
            response_mapping: definition.response_mapping.clone(),
            callback_enabled: definition.callback_enabled,
            capabilities: definition.capabilities.clone(),
            created_by: Some(principal.actor.clone()),
        },
    )
    .await
    .map_err(|error| match error {
        open_engage_storage::StorageError::Conflict(_) => prob(
            409,
            "custom_provider_exists",
            "Conflict",
            "custom provider already exists",
        ),
        other => storage_error_response(other, "custom_provider_not_found"),
    })?;
    audit_event(
        &svc.pool,
        "custom_provider.created",
        &principal,
        "custom_provider",
        &created.provider_key,
        &json!({
            "provider_key": created.provider_key,
            "channel": created.channel.as_str(),
        }),
    )
    .await;
    Ok(json_resp(
        json!({"provider": custom_provider_json(&created)}),
        201,
    ))
}

pub(crate) async fn get_custom_provider(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let provider_key = route_param(request, "provider_key");
    let svc = svc_or_internal(state).await?;
    let provider = cstore::get_custom_provider(&svc.pool, provider_key)
        .await
        .map_err(|error| storage_error_response(error, "custom_provider_not_found"))?
        .ok_or_else(custom_not_found)?;
    let definition = custom_definition(&provider);
    let manifest = custom_provider_manifest(&definition)
        .ok()
        .map(|m| manifest_json(&m));
    Ok(json_resp(
        json!({
            "provider": custom_provider_json(&provider),
            "manifest": manifest,
        }),
        200,
    ))
}

pub(crate) async fn patch_custom_provider(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let provider_key = route_param(request, "provider_key");
    let obj = body_object(request)?;
    if let Some(problem) = reject_unknown_fields(&obj, PATCH_FIELDS) {
        return Err(problem);
    }
    let svc = svc_or_internal(state).await?;
    let existing = cstore::get_custom_provider(&svc.pool, provider_key)
        .await
        .map_err(|error| storage_error_response(error, "custom_provider_not_found"))?
        .ok_or_else(custom_not_found)?;
    let (definition, patch) = apply_patch(&existing, &obj)?;
    validated_manifest(&definition)?;
    let updated = cstore::update_custom_provider(&svc.pool, provider_key, &patch)
        .await
        .map_err(|error| storage_error_response(error, "custom_provider_not_found"))?;
    let fields: Vec<&str> = obj.keys().map(String::as_str).collect();
    audit_event(
        &svc.pool,
        "custom_provider.updated",
        &principal,
        "custom_provider",
        &updated.provider_key,
        &json!({
            "provider_key": updated.provider_key,
            "channel": updated.channel.as_str(),
            "fields": fields,
            "status": updated.status,
        }),
    )
    .await;
    if updated.status == "disabled" && existing.status != "disabled" {
        audit_event(
            &svc.pool,
            "custom_provider.disabled",
            &principal,
            "custom_provider",
            &updated.provider_key,
            &json!({
                "provider_key": updated.provider_key,
                "channel": updated.channel.as_str(),
            }),
        )
        .await;
    }
    Ok(json_resp(
        json!({"provider": custom_provider_json(&updated)}),
        200,
    ))
}

pub(crate) async fn delete_custom_provider(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let provider_key = route_param(request, "provider_key");
    let svc = svc_or_internal(state).await?;
    let existing = cstore::get_custom_provider(&svc.pool, provider_key)
        .await
        .map_err(|error| storage_error_response(error, "custom_provider_not_found"))?;
    let deleted = cstore::delete_custom_provider(&svc.pool, provider_key)
        .await
        .map_err(|error| match error {
            open_engage_storage::StorageError::Conflict(_) => prob(
                409,
                "custom_provider_in_use",
                "Conflict",
                "custom provider is referenced by channel connections",
            ),
            other => storage_error_response(other, "custom_provider_not_found"),
        })?;
    if !deleted {
        return Err(custom_not_found());
    }
    audit_event(
        &svc.pool,
        "custom_provider.deleted",
        &principal,
        "custom_provider",
        provider_key,
        &json!({
            "provider_key": provider_key,
            "channel": existing.as_ref().map(|p| p.channel.as_str()),
        }),
    )
    .await;
    Ok(json_resp(
        json!({"deleted": true, "provider_key": provider_key}),
        200,
    ))
}

pub(crate) async fn validate_draft(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Admin, state).await?;
    let obj = body_object(request)?;
    if let Some(problem) = reject_unknown_fields(&obj, CREATE_FIELDS) {
        return Err(problem);
    }
    let definition = definition_from_create(&obj)?;
    let manifest = validated_manifest(&definition)?;
    Ok(json_resp(json!({"valid": true, "manifest": manifest}), 200))
}

pub(crate) async fn validate_existing(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let provider_key = route_param(request, "provider_key");
    let svc = svc_or_internal(state).await?;
    let existing = cstore::get_custom_provider(&svc.pool, provider_key)
        .await
        .map_err(|error| storage_error_response(error, "custom_provider_not_found"))?
        .ok_or_else(custom_not_found)?;
    let definition = custom_definition(&existing);
    let manifest = validated_manifest(&definition)?;
    Ok(json_resp(json!({"valid": true, "manifest": manifest}), 200))
}

pub(crate) async fn validate_existing_post(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Admin, state).await?;
    let provider_key = route_param(request, "provider_key");
    let obj = body_object(request)?;
    let svc = svc_or_internal(state).await?;
    let existing = cstore::get_custom_provider(&svc.pool, provider_key)
        .await
        .map_err(|error| storage_error_response(error, "custom_provider_not_found"))?
        .ok_or_else(custom_not_found)?;
    let definition = if obj.is_empty() {
        custom_definition(&existing)
    } else {
        if let Some(problem) = reject_unknown_fields(&obj, PATCH_FIELDS) {
            return Err(problem);
        }
        let (definition, _) = apply_patch(&existing, &obj)?;
        definition
    };
    let manifest = validated_manifest(&definition)?;
    Ok(json_resp(json!({"valid": true, "manifest": manifest}), 200))
}

use open_engage_connectors::channels::ProviderRegistry;
use open_engage_domain::{ChannelKind, Scope};
use open_engage_engine::channels as chroute;
use open_engage_storage::delivery as store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::super::common::{
    authorize_scope, field_err, internal, json_resp, prob, problem_field, query_map,
    svc_or_internal,
};
use crate::http::handlers::channels::common as chcommon;

use super::*;

// ---------------------------------------------------------------------------
// Messages (01 section 9.5)
// ---------------------------------------------------------------------------

fn ledger_accepted(record: &store::LedgerRecord, replayed: bool) -> Response {
    let mut resp = json_resp(ledger_json(record), 202);
    if replayed {
        resp = resp.with_header("idempotent-replayed", "true");
    }
    resp
}

fn send_validation(code: &str, field: &str, detail: &str) -> Response {
    problem_field(
        422,
        code,
        "Unprocessable Entity",
        detail,
        field,
        code,
        detail,
    )
}

fn validate_provider(
    registry: &ProviderRegistry,
    provider_key: &str,
    channel: ChannelKind,
    public_config: &Value,
    field: &str,
) -> Result<(), Response> {
    let adapter = registry
        .resolve(provider_key, channel, public_config)
        .map_err(|error| chcommon::provider_error_response(&error, &json!({})))?;
    if !adapter.manifest().capabilities.direct_send {
        return Err(send_validation(
            "provider_unsupported_capability",
            field,
            "provider does not support direct sends",
        ));
    }
    Ok(())
}

async fn validate_pin(
    svc: &Services,
    registry: &ProviderRegistry,
    channel: ChannelKind,
    connection_id: Uuid,
) -> Result<(), Response> {
    let connection = cstore::get_channel_connection(&svc.pool, connection_id)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "send connection lookup failed");
            internal()
        })?
        .ok_or_else(|| {
            send_validation(
                "connection_not_found",
                "connection_id",
                "connection not found",
            )
        })?;
    if connection.channel != channel {
        return Err(send_validation(
            "connection_channel_mismatch",
            "connection_id",
            "connection belongs to a different channel",
        ));
    }
    if connection.status != "connected" || connection.health_status == "unhealthy" {
        return Err(send_validation(
            "connection_unhealthy",
            "connection_id",
            "connection is not connected or is unhealthy",
        ));
    }
    validate_provider(
        registry,
        &connection.provider_key,
        channel,
        &connection.public_config,
        "connection_id",
    )
}

async fn validate_route(
    svc: &Services,
    registry: &ProviderRegistry,
    channel: ChannelKind,
    provider_key: &str,
    connection_id: Option<Uuid>,
    allow_fallback: bool,
) -> Result<(), Response> {
    let probe = route_probe_ledger(
        channel.as_str(),
        provider_key,
        connection_id,
        allow_fallback,
    );
    match chroute::resolve_candidates(&svc.pool, registry, &probe, None).await {
        Ok(_) => Ok(()),
        Err(chroute::RouteError::Unconfigured(detail)) => {
            tracing::info!(%detail, "send rejected: channel unconfigured");
            Err(send_validation(
                "channel_not_configured",
                "channel",
                "no provider connection configured for this channel",
            ))
        }
        Err(chroute::RouteError::NoHealthy(detail)) => {
            tracing::info!(%detail, "send rejected: no healthy provider");
            Err(send_validation(
                "no_healthy_provider",
                "channel",
                "no eligible healthy provider for this channel",
            ))
        }
        Err(chroute::RouteError::Storage(error)) => {
            tracing::warn!(%error, "send route validation failed");
            Err(internal())
        }
    }
}

pub(super) async fn send_message(request: &Request) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Admin).await?;
    // Idempotency-Key format (01 section 1.6 for admin writes).
    let idem_header = request.header("idempotency-key").map(|s| s.to_string());
    if let Some(k) = &idem_header
        && (k.is_empty() || k.len() > 255 || !k.chars().all(|c| c.is_ascii_graphic() && c != ' '))
    {
        return Err(field_err(
            "Idempotency-Key",
            "invalid_payload",
            "Idempotency-Key must be 1..255 visible ASCII chars",
        ));
    }
    let value = parse_json_body(request, body_bytes(request), false)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(
        &obj,
        &[
            "user_id",
            "template_id",
            "channel",
            "data",
            "connection_id",
            "provider_key",
        ],
    ) {
        return Err(p);
    }
    let user_id = str_field(&obj, "user_id").unwrap_or("").to_string();
    if user_id.is_empty() {
        return Err(field_err(
            "user_id",
            "invalid_payload",
            "user_id is required",
        ));
    }
    let template_raw = str_field(&obj, "template_id").unwrap_or("");
    let Ok(template_id) = template_raw.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let channel_raw = str_field(&obj, "channel").unwrap_or("").to_string();
    let channel = direct_send_channel(&channel_raw)?;
    let data = obj.get("data").cloned().unwrap_or_else(|| json!({}));
    if !data.is_object() {
        return Err(field_err(
            "data",
            "invalid_payload",
            "data must be an object",
        ));
    }
    let connection_value = obj.get("connection_id").filter(|v| !v.is_null());
    let provider_value = obj.get("provider_key").filter(|v| !v.is_null());
    if connection_value.is_some() && provider_value.is_some() {
        return Err(field_err(
            "connection_id",
            "invalid_payload",
            "connection_id and provider_key are mutually exclusive",
        ));
    }
    let explicit_pin = chcommon::parse_uuid_value(obj.get("connection_id"), "connection_id")?;
    let provider_key_override: Option<String> = match provider_value {
        None => None,
        Some(Value::String(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(field_err(
                    "provider_key",
                    "invalid_payload",
                    "provider_key must be a non-empty string",
                ));
            }
            Some(trimmed.to_string())
        }
        Some(_) => {
            return Err(field_err(
                "provider_key",
                "invalid_payload",
                "provider_key must be a string",
            ));
        }
    };
    let explicit_selector = obj.contains_key("connection_id") || obj.contains_key("provider_key");
    let provider_field = provider_key_override.as_deref();
    let k = idem_header.unwrap_or_else(|| format!("auto_{}", Uuid::now_v7()));
    let (message_id, idempotency_key) = eng::api_message_id(&k);
    let fingerprint_src = json!({
        "user_id": user_id,
        "template_id": template_raw,
        "channel": channel_raw,
        "data": data,
        "connection_id": obj.get("connection_id").cloned().unwrap_or(Value::Null),
        "provider_key": obj.get("provider_key").cloned().unwrap_or(Value::Null),
    });
    let request_hash = hex::encode(Sha256::digest(
        serde_json::to_vec(&fingerprint_src).unwrap_or_default(),
    ));

    let svc = svc_or_internal().await?;
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    // Idempotent replay / conflict on the deterministic key.
    if let Some(existing) = store::get_ledger_by_idempotency(&mut *tx, &idempotency_key)
        .await
        .map_err(|_| internal())?
    {
        let prev_hash = existing
            .metadata
            .get("request_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if prev_hash != request_hash {
            return Err(prob(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        return Ok(ledger_accepted(&existing, true));
    }
    let info = store::profile_info(&svc.pool, &user_id)
        .await
        .map_err(|_| internal())?;
    if !info.exists && !info.erased {
        return Err(prob(
            404,
            "profile_not_found",
            "Profile not found",
            "no such profile",
        ));
    }
    if info.erased {
        return Err(prob(
            410,
            "user_erased",
            "User erased",
            "profile has been erased",
        ));
    }
    let template = store::get_template(&mut *tx, template_id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    if template.channel != channel.as_str() {
        return Err(field_err(
            "channel",
            "invalid_payload",
            "template channel does not match channel",
        ));
    }
    // Template default connection applies only when the request provides no
    // explicit connection_id/provider_key selector.
    let template_pin = if explicit_selector {
        None
    } else {
        template_connection_id(&svc.pool, template_id)
            .await
            .map_err(|_| internal())?
    };
    let pin = explicit_pin.or(template_pin);
    let registry = open_engage_engine::channels::build_registry(&svc.pool)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "send registry build failed");
            internal()
        })?;
    if let Some(connection_id) = pin {
        validate_pin(svc, &registry, channel, connection_id).await?;
    }
    let provider_override = provider_field.filter(|key| *key != "route");
    if pin.is_none()
        && let Some(key) = provider_override
    {
        validate_provider(&registry, key, channel, &json!({}), "provider_key")?;
    }
    let provider_for_ledger = provider_field.unwrap_or("route");
    let allow_fallback = pin.is_none();
    let legacy_expected = match channel {
        ChannelKind::Email => Some("ses"),
        ChannelKind::Sms => Some("twilio"),
        _ => None,
    };
    let legacy_skip = legacy_expected.is_some()
        && pin.is_none()
        && provider_field.is_none_or(|p| Some(p) == legacy_expected || p == "route")
        && cstore::list_channel_connections(&svc.pool, Some(channel))
            .await
            .map_err(|_| internal())?
            .is_empty();
    if !legacy_skip {
        validate_route(
            svc,
            &registry,
            channel,
            provider_for_ledger,
            pin,
            allow_fallback,
        )
        .await?;
    }
    let profile_hash = match channel {
        ChannelKind::Email => info.email_hash.clone(),
        ChannelKind::Sms => info.phone_hash.clone(),
        ChannelKind::Push | ChannelKind::InApp | ChannelKind::Webhook => None,
    };
    let mut vault_address: Option<String> = None;
    if profile_hash.is_none()
        && matches!(channel, ChannelKind::Email | ChannelKind::Sms)
        && let Some((ct, nonce, tag)) = store::pii_vault(&svc.pool, &user_id)
            .await
            .map_err(|_| internal())?
        && let Some(vault) = eng::decrypt_pii_vault(&svc.config.master_key, &ct, &nonce, &tag)
    {
        let key = if channel == ChannelKind::Email {
            "email"
        } else {
            "phone"
        };
        vault_address = vault
            .get(key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
    }
    let recipient_hash = eng::recipient_hash_for(
        &svc.config,
        channel.as_str(),
        &user_id,
        profile_hash.as_deref(),
        vault_address.as_deref(),
    );
    if store::is_suppressed(&svc.pool, channel.as_str(), &recipient_hash)
        .await
        .map_err(|_| internal())?
    {
        return Err(problem_field(
            422,
            "recipient_suppressed",
            "Recipient suppressed",
            "recipient is suppressed for this channel",
            "user_id",
            "recipient_suppressed",
            "recipient is suppressed for this channel",
        ));
    }
    let consent = store::latest_consent(&svc.pool, &user_id, channel.as_str(), "marketing")
        .await
        .map_err(|_| internal())?;
    if consent.as_deref() != Some("granted") {
        return Err(problem_field(
            422,
            "consent_required",
            "Consent required",
            "no granted marketing consent for this channel",
            "user_id",
            "consent_required",
            "no granted marketing consent for this channel",
        ));
    }
    let new_ledger = store::NewLedger {
        message_id: message_id.clone(),
        user_id: user_id.clone(),
        channel: channel.as_str().to_string(),
        origin: "api".into(),
        idempotency_key: idempotency_key.clone(),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: Some(recipient_hash),
        provider: provider_for_ledger.into(),
        metadata: json!({ "data": data, "request_hash": request_hash }),
    };
    let (record, inserted) =
        store::insert_ledger_with_routing(&mut tx, &new_ledger, pin, allow_fallback)
            .await
            .map_err(|_| internal())?;
    if !inserted {
        // Lost a race on the same key: treat as replay/conflict.
        let prev_hash = record
            .metadata
            .get("request_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if prev_hash != request_hash {
            return Err(prob(
                409,
                "idempotency_key_conflict",
                "Idempotency key conflict",
                "Idempotency-Key was already used with a different request body",
            ));
        }
        return Ok(ledger_accepted(&record, true));
    }
    store::insert_job(
        &mut tx,
        "delivery.send",
        &json!({ "message_id": message_id }),
        Some(&format!("send:{message_id}")),
        8,
        None,
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(ledger_accepted(&record, false))
}

pub(super) async fn list_messages(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status
        && !LEDGER_STATUSES.contains(&s)
    {
        return Err(field_err("status", "invalid_payload", "unknown status"));
    }
    let channels = match query.get("channel").filter(|s| !s.is_empty()) {
        Some(raw) => Some(parse_read_channels(raw)?),
        None => None,
    };
    let provider = query
        .get("provider")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let connection_id = parse_query_connection_id(&query)?;
    let journey_id = match query.get("journey_id") {
        Some(raw) => Some(raw.parse::<Uuid>().map_err(|_| {
            field_err("journey_id", "invalid_payload", "journey_id must be a uuid")
        })?),
        None => None,
    };
    let run_id = match query.get("run_id") {
        Some(raw) => Some(
            raw.parse::<Uuid>()
                .map_err(|_| field_err("run_id", "invalid_payload", "run_id must be a uuid"))?,
        ),
        None => None,
    };
    let svc = svc_or_internal().await?;
    let cursor = parse_cursor_str(svc, &query)?;
    let rows = list_ledger_filtered(
        svc,
        &LedgerQuery {
            user_id: query.get("user_id").cloned(),
            status: status.map(str::to_string),
            channels,
            provider,
            connection_id,
            journey_id,
            run_id,
            after: cursor,
            limit: limit + 1,
        },
    )
    .await?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::LedgerRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last()
            .map(|l| eng::encode_cursor(&svc.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

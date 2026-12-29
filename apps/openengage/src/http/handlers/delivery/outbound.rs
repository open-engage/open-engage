use open_engage_domain::Scope;
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::json;
use uuid::Uuid;

use super::super::common::{
    authorize_scope, field_err, internal, json_resp, prob, query_map, route_param, svc_or_internal,
};

use super::destinations::outbound_json;
use super::*;

/// DLQ retry/discard capability gate: the Admin scope alone is not enough
/// when the caller's role override explicitly disables `can_dlq_retry`.
async fn require_dlq_capability(
    svc: &crate::services::Services,
    principal: &crate::http::auth::Principal,
) -> std::result::Result<(), Response> {
    let role = if let Some(user_id) = principal.actor.strip_prefix("user:") {
        let Ok(uuid) = user_id.parse::<Uuid>() else {
            return Ok(());
        };
        open_engage_storage::security::find_console_user(&svc.pool, uuid)
            .await
            .ok()
            .flatten()
            .and_then(|u| {
                u.role
                    .and_then(|role| open_engage_domain::Role::parse(&role))
            })
    } else if let Some(key_id) = principal.actor.strip_prefix("api_key:") {
        let Ok(uuid) = key_id.parse::<Uuid>() else {
            return Ok(());
        };
        let creator: std::result::Result<Option<Uuid>, _> =
            sqlx::query_scalar("SELECT created_by FROM app.api_keys WHERE api_key_id = $1")
                .bind(uuid)
                .fetch_optional(&svc.pool)
                .await;
        match creator {
            Ok(Some(creator_id)) => {
                open_engage_storage::security::find_console_user(&svc.pool, creator_id)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|u| {
                        u.role
                            .and_then(|role| open_engage_domain::Role::parse(&role))
                    })
            }
            _ => None,
        }
    } else {
        None
    };
    if let Some(role) = role {
        if crate::http::auth::role_capability_denied(&svc.pool, role, "can_dlq_retry").await {
            return Err(prob(
                403,
                "insufficient_scope",
                "Forbidden",
                "DLQ retry is not granted to this role.",
            ));
        }
    }
    Ok(())
}

pub(super) async fn list_deliveries(request: &Request) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read).await?;
    let id = route_param(request, "destination_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let svc = svc_or_internal().await?;
    // Existence check (404 destination_not_found).
    let _ = store::get_destination(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let status = query.get("status").map(|s| s.as_str());
    if let Some(s) = status
        && !DELIVERY_STATUSES.contains(&s)
    {
        return Err(field_err(
            "status",
            "invalid_payload",
            "unknown delivery status",
        ));
    }
    let event_type = query.get("event_type").map(|s| s.as_str());
    if let Some(e) = event_type
        && !EVENT_TYPES.contains(&e)
    {
        return Err(field_err(
            "event_type",
            "invalid_payload",
            "unknown event type",
        ));
    }
    let cursor = parse_cursor_uuid(svc, &query)?;
    let rows = store::list_outbound(&svc.pool, uuid, status, event_type, cursor, limit + 1)
        .await
        .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::OutboundRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|o| {
            eng::encode_cursor(
                &svc.config.master_key,
                o.created_at,
                &o.webhook_event_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page.iter().map(|o| outbound_json(o)).collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

pub(super) async fn replay_delivery(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
    let _ = parse_json_body(request, body_bytes(request), true)?;
    let dest_id = route_param(request, "destination_id");
    let delivery_id = route_param(request, "delivery_id");
    let Ok(dest_uuid) = dest_id.parse::<Uuid>() else {
        return Err(destination_not_found());
    };
    let Ok(delivery_uuid) = delivery_id.parse::<Uuid>() else {
        return Err(prob(
            404,
            "delivery_not_found",
            "Delivery not found",
            "no such delivery",
        ));
    };
    let svc = svc_or_internal().await?;
    require_dlq_capability(svc, &principal).await?;
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let _ = store::get_destination(&mut *tx, dest_uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(destination_not_found)?;
    let orig = store::get_outbound_for_update(&mut tx, delivery_uuid)
        .await
        .map_err(|_| internal())?
        .filter(|o| o.destination_id == dest_uuid)
        .ok_or_else(|| {
            prob(
                404,
                "delivery_not_found",
                "Delivery not found",
                "no such delivery",
            )
        })?;
    if store::is_discarded_conn(&mut tx, "webhook", &delivery_uuid.to_string())
        .await
        .map_err(|_| internal())?
    {
        return Err(prob(
            409,
            "delivery_discarded",
            "Delivery discarded",
            "this delivery was discarded by an operator and cannot be replayed",
        ));
    }
    if ["pending", "delivering", "delivered"].contains(&orig.status.as_str()) {
        return Err(prob(
            409,
            "delivery_not_replayable",
            "Delivery not replayable",
            "only failed, dead or cancelled deliveries can be replayed",
        ));
    }
    // Idempotent replay: a prior live replay of the same original is
    // returned instead of minting a second row.
    let prior: Option<(Uuid,)> = sqlx::query_as(
        "SELECT webhook_event_id FROM delivery.outbound_webhook_events \
         WHERE replay_of=$1 AND status IN ('pending','delivering','delivered') \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(delivery_uuid)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| internal())?;
    if let Some((prior_id,)) = prior {
        let existing = store::get_outbound(&mut *tx, prior_id)
            .await
            .map_err(|_| internal())?;
        if let Some(existing) = existing {
            return Ok(json_resp(outbound_json(&existing), 202));
        }
    }
    let new_id = Uuid::now_v7();
    let record = store::insert_replay(&mut tx, &orig, new_id)
        .await
        .map_err(|_| internal())?;
    store::insert_audit(
        &mut tx,
        "destination.delivery.replayed",
        "api_key",
        Some(&created_by),
        Some("destination"),
        Some(&dest_uuid.to_string()),
        &json!({
            "original_delivery_id": delivery_uuid.to_string(),
            "new_delivery_id": new_id.to_string(),
        }),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(json_resp(outbound_json(&record), 202))
}

pub(super) async fn discard_logs(request: &Request) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin).await?;
    let value = parse_json_body(request, body_bytes(request), true)?;
    let obj = value
        .as_object()
        .ok_or_else(|| field_err("", "invalid_payload", "body must be an object"))?;
    if let Some(unknown) = reject_unknown(obj, &["items", "reason"]) {
        return Err(unknown);
    }
    let top_reason = obj.get("reason").and_then(|v| v.as_str()).map(str::trim);
    if obj.get("reason").is_some() && top_reason.is_none_or(str::is_empty) {
        return Err(field_err(
            "reason",
            "invalid_payload",
            "reason is required and must be 1-500 nonblank characters",
        ));
    }
    let items = obj
        .get("items")
        .and_then(|v| v.as_array())
        .ok_or_else(|| field_err("items", "invalid_payload", "items must be an array"))?;
    if items.is_empty() || items.len() > 100 {
        return Err(field_err(
            "items",
            "invalid_payload",
            "items must contain 1-100 entries",
        ));
    }
    let svc = svc_or_internal().await?;
    require_dlq_capability(svc, &principal).await?;
    let mut results = Vec::with_capacity(items.len());
    for item in items {
        let Some(entry) = item.as_object() else {
            results.push(json!({
                "source": Value::Null, "id": Value::Null, "outcome": "error",
                "code": "invalid_payload", "detail": "item must be an object",
            }));
            continue;
        };
        if let Some(unknown) = reject_unknown(entry, &["source", "id", "reason"]) {
            let _ = unknown;
            results.push(json!({
                "source": entry.get("source"), "id": entry.get("id"), "outcome": "error",
                "code": "invalid_payload", "detail": "unknown item field",
            }));
            continue;
        }
        let source = entry.get("source").and_then(|v| v.as_str()).unwrap_or("");
        let id = entry.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let reason = entry
            .get("reason")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .or(top_reason)
            .unwrap_or("");
        if !store::valid_source(source) {
            results.push(json!({
                "source": source, "id": id, "outcome": "error",
                "code": "invalid_payload", "detail": "source must be webhook or send",
            }));
            continue;
        }
        if reason.is_empty() || reason.chars().count() > 500 {
            results.push(json!({
                "source": source, "id": id, "outcome": "error",
                "code": "invalid_payload", "detail": "reason must be 1-500 nonblank characters",
            }));
            continue;
        }
        match store::discard_record(&svc.pool, source, id, reason, &principal.actor).await {
            Ok(store::DiscardOutcome::Discarded(record)) => results.push(json!({
                "source": record.source,
                "id": record.record_id,
                "outcome": "discarded",
                "original_status": record.original_status,
                "disposition": {
                    "reason": record.reason,
                    "actor": record.actor,
                    "created_at": record.created_at,
                },
            })),
            Ok(store::DiscardOutcome::AlreadyDiscarded(record)) => results.push(json!({
                "source": record.source,
                "id": record.record_id,
                "outcome": "already_discarded",
                "code": "already_discarded",
                "detail": "an operator disposition already exists for this item",
                "disposition": {
                    "reason": record.reason,
                    "actor": record.actor,
                    "created_at": record.created_at,
                },
            })),
            Ok(store::DiscardOutcome::NotEligible { status, reason }) => results.push(json!({
                "source": source,
                "id": id,
                "outcome": "not_eligible",
                "code": reason,
                "detail": format!("status {status} is not eligible for discard"),
            })),
            Ok(store::DiscardOutcome::NotFound) => results.push(json!({
                "source": source,
                "id": id,
                "outcome": "not_found",
                "code": "not_found",
                "detail": "record not found",
            })),
            Err(open_engage_storage::StorageError::Invalid(detail)) => results.push(json!({
                "source": source,
                "id": id,
                "outcome": "error",
                "code": "invalid_payload",
                "detail": detail,
            })),
            Err(error) => {
                tracing::error!(%error, "delivery discard failed");
                results.push(json!({
                    "source": source,
                    "id": id,
                    "outcome": "error",
                    "code": "internal_error",
                    "detail": "the disposition could not be recorded",
                }));
            }
        }
    }
    Ok(Response::new(Json(json!({"results": results}))))
}

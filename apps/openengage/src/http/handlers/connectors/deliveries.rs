#![allow(clippy::result_large_err)]

use crate::services::ServiceState;

use std::collections::HashMap;

use super::common::*;

fn log_db<E: std::fmt::Display>(e: E) -> Response {
    tracing::warn!(error = %e, "connector db error");
    internal()
}

fn strict_query_uuid(q: &HashMap<String, String>, key: &str) -> Result<Option<Uuid>, Response> {
    match q.get(key) {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Ok(None),
        Some(s) => Uuid::parse_str(s.trim())
            .map(Some)
            .map_err(|_| field_err(key, "invalid_uuid", "invalid UUID")),
    }
}

fn parse_cursor(
    q: &HashMap<String, String>,
) -> Result<(Option<DateTime<Utc>>, Option<Uuid>), Response> {
    let raw = match q.get("cursor") {
        None => return Ok((None, None)),
        Some(s) if s.trim().is_empty() => return Ok((None, None)),
        Some(s) => s.as_str(),
    };
    let Some((ts_raw, id_raw)) = raw.split_once('|') else {
        return Err(field_err(
            "cursor",
            "invalid_cursor",
            "invalid pagination cursor",
        ));
    };
    let parsed = DateTime::parse_from_rfc3339(ts_raw.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc));
    let id = Uuid::parse_str(id_raw.trim()).ok();
    match (parsed, id) {
        (Some(ts), Some(uuid)) => Ok((Some(ts), Some(uuid))),
        _ => Err(field_err(
            "cursor",
            "invalid_cursor",
            "invalid pagination cursor",
        )),
    }
}

fn next_cursor(rows: &[dstore::ConnectorDeliveryRecord], limit: i64) -> Value {
    if (rows.len() as i64) >= limit {
        match rows.last() {
            Some(r) => json!(format!(
                "{}|{}",
                r.created_at
                    .to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                r.delivery_id
            )),
            None => Value::Null,
        }
    } else {
        Value::Null
    }
}

pub(crate) async fn list_deliveries(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let q = query_map(request);

    let flow_id = strict_query_uuid(&q, "flow_id")?;
    let connection_id = strict_query_uuid(&q, "connection_id")?;

    let provider = match q.get("provider") {
        None => None,
        Some(s) if s.trim().is_empty() => None,
        Some(s) => {
            let v = s.trim().to_string();
            if !dstore::CONNECTOR_PROVIDERS.contains(&v.as_str()) {
                return Err(field_err(
                    "provider",
                    "invalid_provider",
                    "invalid provider",
                ));
            }
            Some(v)
        }
    };
    let status = match q.get("status") {
        None => None,
        Some(s) if s.trim().is_empty() => None,
        Some(s) => {
            let v = s.trim().to_string();
            if !dstore::DELIVERY_STATUSES.contains(&v.as_str()) {
                return Err(field_err("status", "invalid_status", "invalid status"));
            }
            Some(v)
        }
    };

    let limit = q
        .get("limit")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(50)
        .clamp(1, 200);
    let (cursor_created_at, cursor_delivery_id) = parse_cursor(&q)?;

    let filter = dstore::DeliveryFilter {
        flow_id,
        connection_id,
        provider,
        status,
        limit,
        cursor_created_at,
        cursor_delivery_id,
    };
    let rows = dstore::list_deliveries(&svc.pool, &filter)
        .await
        .map_err(log_db)?;
    let stats = dstore::delivery_stats(&svc.pool).await.map_err(log_db)?;
    let cursor = next_cursor(&rows, limit);
    Ok(json_resp(
        json!({
            "data": rows.iter().map(delivery_list_json).collect::<Vec<_>>(),
            "summary": stats_json(&stats),
            "next_cursor": cursor,
        }),
        200,
    ))
}

pub(crate) async fn get_delivery(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let id = parse_uuid_route(request, "delivery_id")?;
    let d = match dstore::get_delivery(&svc.pool, id).await.map_err(log_db)? {
        Some(v) => v,
        None => {
            return Err(prob(404, "not_found", "Not Found", "delivery not found"));
        }
    };
    Ok(json_resp(
        json!({"delivery": delivery_detail_json(&d)}),
        200,
    ))
}

pub(crate) async fn replay_delivery(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;
    let id = parse_uuid_route(request, "delivery_id")?;
    let d = match dstore::get_delivery(&svc.pool, id).await.map_err(log_db)? {
        Some(v) => v,
        None => {
            return Err(prob(404, "not_found", "Not Found", "delivery not found"));
        }
    };
    if let Some(reason) = dstore::replay_block_reason(&d) {
        let detail = match reason {
            "erasure_removal_not_replayable" => {
                "Erasure removal obligations are not replayable through the normal delivery path."
            }
            "snapshot_replay_not_allowed" => {
                "Snapshot parent deliveries are not replayable; replay is limited to individual failed batches with no accepted items."
            }
            "delivery_has_accepted_items" => {
                "This delivery has accepted items and cannot be replayed as a whole batch."
            }
            "ambiguous_outcome_not_replayable" => {
                "The prior provider outcome is ambiguous; review the provider before retrying manually."
            }
            _ => "Only terminal deliveries with no accepted items can be replayed.",
        };
        return Err(prob(409, reason, "Delivery not replayable", detail));
    }

    let flow = dstore::get_flow(&svc.pool, d.flow_id)
        .await
        .map_err(log_db)?;
    let flow_ok = flow.as_ref().is_some_and(|f| f.status == "active");
    if !flow_ok {
        return Err(prob(
            409,
            "flow_not_active",
            "Flow is not active",
            "Activate the flow before replaying deliveries.",
        ));
    }
    if flow
        .as_ref()
        .is_some_and(|flow| flow.target.get("sync_mode").and_then(Value::as_str) == Some("replace"))
    {
        return Err(prob(
            422,
            "replace_sync_unsupported",
            "Replace sync unsupported",
            "Replace sync is blocked; sync adds current members and reconciles removals from local history.",
        ));
    }
    let conn = dstore::get_connection(&svc.pool, d.connection_id)
        .await
        .map_err(log_db)?;
    let conn_ok = conn.as_ref().is_some_and(|c| c.status == "connected");
    if !conn_ok {
        return Err(prob(
            409,
            "connection_not_ready",
            "Connection not connected",
            "Reconnect or resume the connection before replaying deliveries.",
        ));
    }
    // flow_ok/conn_ok guarantee Some, but stay panic-free: fall back to 409s.
    let (Some(flow), Some(conn)) = (flow, conn) else {
        return Err(internal());
    };
    if !dstore::flow_tested_ok(&flow, &conn) {
        return Err(prob(
            409,
            "flow_test_required",
            "Flow test required",
            "Run flow test with current settings before replaying.",
        ));
    }

    let mut tx = svc.pool.begin().await.map_err(log_db)?;
    if dstore::delivery_has_active_job(&mut tx, id)
        .await
        .map_err(log_db)?
    {
        return Err(prob(
            409,
            "retry_already_scheduled",
            "Retry already scheduled",
            "This delivery already has a queued retry job; wait for it or replay from Sync runs after it settles.",
        ));
    }
    let new_id = match dstore::replay_delivery(&mut tx, id).await.map_err(log_db)? {
        Some(v) => v,
        None => {
            return Err(prob(
                409,
                "replay_conflict",
                "Replay conflict",
                "Delivery could not be replayed",
            ));
        }
    };
    audit_conn(
        &mut tx,
        "delivery.replayed",
        &actor,
        "connector_delivery",
        &new_id.to_string(),
        &json!({
            "source_delivery_id": id.to_string(),
            "flow_id": d.flow_id.to_string(),
        }),
    )
    .await
    .map_err(log_db)?;
    tx.commit().await.map_err(log_db)?;
    Ok(json_resp(
        json!({
            "delivery_id": new_id.to_string(),
            "source_delivery_id": id.to_string(),
        }),
        202,
    ))
}

pub(crate) async fn replay_batch(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;

    let obj = body_object(request)?;
    if let Some(resp) = reject_unknown_fields(&obj, &["flow_id", "limit"]) {
        return Err(resp);
    }

    let flow_id: Option<Uuid> = match obj.get("flow_id") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| field_err("flow_id", "invalid_uuid", "invalid UUID"))?;
            if s.trim().is_empty() {
                None
            } else {
                Some(
                    Uuid::parse_str(s.trim())
                        .map_err(|_| field_err("flow_id", "invalid_uuid", "invalid UUID"))?,
                )
            }
        }
    };
    let limit: i64 = match obj.get("limit") {
        None | Some(Value::Null) => 100,
        Some(v) => match v.as_i64() {
            Some(n) => n.clamp(1, 500),
            None => {
                return Err(field_err(
                    "limit",
                    "invalid_limit",
                    "limit must be an integer",
                ));
            }
        },
    };

    let new_ids = dstore::replay_retriable(&svc.pool, flow_id, limit)
        .await
        .map_err(|e| {
            tracing::warn!(error=%e, "replay_retriable failed");
            internal()
        })?;

    if !new_ids.is_empty() {
        match svc.pool.begin().await {
            Ok(mut tx) => {
                let count = new_ids.len();
                if let Err(e) = audit_conn(
                    &mut tx,
                    "delivery.replay_batch",
                    &actor,
                    "connector_delivery_batch",
                    "batch",
                    &json!({
                        "count": count,
                        "flow_id": flow_id.map(|u| u.to_string()),
                    }),
                )
                .await
                {
                    tracing::warn!(error=%e, "replay_batch audit failed");
                } else if let Err(e) = tx.commit().await {
                    tracing::warn!(error=%e, "replay_batch audit commit failed");
                }
            }
            Err(e) => {
                tracing::warn!(error=%e, "replay_batch audit tx failed");
            }
        }
    }

    Ok(json_resp(
        json!({
            "replayed": new_ids.len(),
            "delivery_ids": new_ids.iter().map(|u| u.to_string()).collect::<Vec<_>>(),
        }),
        202,
    ))
}

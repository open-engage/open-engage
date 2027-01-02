//! Connector setup wizard and sync-runs inspector pages.

use std::collections::HashMap;

use super::*;
use crate::http::handlers::connectors::common::{
    conn_json, delivery_list_json, flow_json, flow_json_with_map, stats_json,
};
use laravel::inertia::{self, props};
use open_engage_storage::delivery as dstore;
use open_engage_storage::segments as sstore;
use serde_json::{Value, json};
use uuid::Uuid;

pub(super) async fn connector_setup_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let q = query_map(&request);

    let (connections_all, connections_unavailable) = match dstore::list_connections(&svc.pool).await
    {
        Ok(rows) => (rows, false),
        Err(e) => {
            tracing::warn!(error=%e, "setup connections read failed");
            (Vec::new(), true)
        }
    };
    let conns_map: HashMap<Uuid, dstore::ConnectionRecord> = connections_all
        .iter()
        .map(|c| (c.connection_id, c.clone()))
        .collect();

    let flow_id = q.get("flow_id").and_then(|s| Uuid::parse_str(s).ok());
    let (flow_rec, flow_unavailable) = match flow_id {
        Some(fid) => match dstore::get_flow(&svc.pool, fid).await {
            Ok(record) => (record, false),
            Err(e) => {
                tracing::warn!(error=%e, "setup flow read failed");
                (None, true)
            }
        },
        None => (None, false),
    };

    let mut connection: Option<dstore::ConnectionRecord> = None;
    if let Some(f) = &flow_rec {
        let cid_q = q.get("connection_id").and_then(|s| Uuid::parse_str(s).ok());
        if cid_q.is_none() || cid_q == Some(f.connection_id) {
            connection = conns_map.get(&f.connection_id).cloned();
        }
    }
    if connection.is_none()
        && let Some(cid) = q.get("connection_id").and_then(|s| Uuid::parse_str(s).ok())
    {
        connection = connections_all
            .iter()
            .find(|c| c.connection_id == cid)
            .cloned();
    }

    let provider = if let Some(c) = &connection {
        c.provider.clone()
    } else {
        match q.get("provider") {
            Some(p) if dstore::CONNECTOR_PROVIDERS.contains(&p.as_str()) => p.clone(),
            _ => "meta".to_string(),
        }
    };

    let manifests = crate::http::handlers::connectors::catalog::manifests();
    let manifest = manifests
        .iter()
        .find(|m| m["id"] == provider.as_str())
        .cloned()
        .unwrap_or(Value::Null);

    let conn_json_opt = match &connection {
        Some(c) => conn_json(c),
        None => Value::Null,
    };
    let flow_json_opt = flow_rec
        .as_ref()
        .map(|f| flow_json(f, conns_map.get(&f.connection_id)))
        .unwrap_or(Value::Null);

    let provider_conns: Vec<Value> = connections_all
        .iter()
        .filter(|c| c.provider == provider)
        .map(conn_json)
        .collect();

    let (segments_all, segments_unavailable) =
        match sstore::list_segments(&svc.pool, None, None, 0, 200).await {
            Ok(rows) => (rows, false),
            Err(e) => {
                tracing::warn!(error=%e, "setup segments read failed");
                (Vec::new(), true)
            }
        };
    let segment_items: Vec<Value> = segments_all
        .iter()
        .take(200)
        .map(|s| {
            json!({
                "segment_id": s.segment_id.to_string(),
                "name": s.name.clone(),
                "status": s.status,
                "member_count": s.member_count,
                "membership_origin": s.membership_origin,
                "membership_status": s.membership_status,
                "captured_at": s.captured_at.map(fmt_ts),
                "snapshot_of": s.snapshot_of.map(|u| u.to_string()),
                "ready": s.is_ready(),
            })
        })
        .collect();

    let oauth_url_value = if ["meta", "google_ads", "tiktok"].contains(&provider.as_str()) {
        json!(format!("/v1/connectors/oauth/{provider}/start"))
    } else {
        Value::Null
    };

    Ok(inertia::render(
        "Dashboard/ConnectorSetup",
        props! {
            "provider" => provider,
            "manifest" => manifest,
            "connection" => conn_json_opt.clone(),
            "flow" => flow_json_opt.clone(),
            "initial_connection" => conn_json_opt,
            "initial_flow" => flow_json_opt,
            "connections" => json!({"data": provider_conns}),
            "segments" => json!({"data": segment_items}),
            "manifests" => json!(manifests),
            "env" => open_engage_connectors::providers::oauth::env_status(),
            "oauth_start_url" => oauth_url_value,
            "oauth_error" => q.get("oauth_error").cloned().map(Value::String).unwrap_or(Value::Null),
            "segment_id" => q.get("segment_id").cloned().map(Value::String).unwrap_or(Value::Null),
            "connections_unavailable" => connections_unavailable,
            "segments_unavailable" => segments_unavailable,
            "flow_unavailable" => flow_unavailable,
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn connector_runs_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let q = query_map(&request);

    let flow_id = q
        .get("flow_id")
        .filter(|s| !s.is_empty())
        .and_then(|s| Uuid::parse_str(s).ok());
    let connection_id = q
        .get("connection_id")
        .filter(|s| !s.is_empty())
        .and_then(|s| Uuid::parse_str(s).ok());
    let provider = q
        .get("provider")
        .filter(|s| !s.is_empty() && dstore::CONNECTOR_PROVIDERS.contains(&s.as_str()))
        .cloned();
    let status = q
        .get("status")
        .filter(|s| !s.is_empty() && dstore::DELIVERY_STATUSES.contains(&s.as_str()))
        .cloned();

    let filter = dstore::DeliveryFilter {
        flow_id,
        connection_id,
        provider: provider.clone(),
        status: status.clone(),
        limit: 50,
        cursor_created_at: None,
        cursor_delivery_id: None,
    };
    let (rows, deliveries_unavailable) = match dstore::list_deliveries(&svc.pool, &filter).await {
        Ok(rows) => (rows, false),
        Err(e) => {
            tracing::warn!(error=%e, "connector runs deliveries read failed");
            (Vec::new(), true)
        }
    };
    let (stats, stats_unavailable) = match dstore::delivery_stats(&svc.pool).await {
        Ok(stats) => (Some(stats), false),
        Err(e) => {
            tracing::warn!(error=%e, "connector runs stats read failed");
            (None, true)
        }
    };
    let next_cursor = if !deliveries_unavailable && (rows.len() as i64) >= 50 {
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
    };

    let (connections, connections_unavailable) = match dstore::list_connections(&svc.pool).await {
        Ok(rows) => (rows, false),
        Err(e) => {
            tracing::warn!(error=%e, "connector runs connections read failed");
            (Vec::new(), true)
        }
    };
    let conns_map: HashMap<Uuid, dstore::ConnectionRecord> = connections
        .iter()
        .map(|c| (c.connection_id, c.clone()))
        .collect();
    let (flows, flows_unavailable) = match dstore::list_flows(&svc.pool, None, None).await {
        Ok(rows) => (rows, false),
        Err(e) => {
            tracing::warn!(error=%e, "connector runs flows read failed");
            (Vec::new(), true)
        }
    };

    Ok(inertia::render(
        "Dashboard/ConnectorRuns",
        props! {
            "deliveries" => json!({
                "data": rows.iter().map(delivery_list_json).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "summary" => match &stats {
                Some(stats) => stats_json(stats),
                None => Value::Null,
            },
            "summary_unavailable" => stats_unavailable,
            "deliveries_unavailable" => deliveries_unavailable,
            "connections_unavailable" => connections_unavailable,
            "flows_unavailable" => flows_unavailable,
            "flows" => json!({
                "data": flows.iter().map(|f| flow_json_with_map(f, &conns_map)).collect::<Vec<_>>(),
            }),
            "connections" => json!({
                "data": connections.iter().map(conn_json).collect::<Vec<_>>(),
            }),
            "filters" => json!({
                "flow_id": flow_id.map(|u| u.to_string()).unwrap_or_default(),
                "connection_id": connection_id.map(|u| u.to_string()).unwrap_or_default(),
                "provider": provider.unwrap_or_default(),
                "status": status.unwrap_or_default(),
            }),
            "session" => session_json(&session),
        },
    ))
}

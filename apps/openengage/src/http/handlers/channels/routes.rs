use crate::services::ServiceState;
use std::collections::{HashMap, HashSet};

use super::common::*;

use crate::http::handlers::common::problem_field;
use open_engage_domain::{ChannelKind, Scope};
use open_engage_storage::channels::{ChannelConnection, ChannelRoute};
use uuid::Uuid;

async fn route_payload(pool: &sqlx::PgPool, channel: ChannelKind) -> Result<Value, Response> {
    let routes = cstore::list_channel_routes(pool, Some(channel))
        .await
        .map_err(|error| {
            tracing::warn!(%error, "list channel routes failed");
            internal()
        })?;
    let connections = cstore::list_channel_connections(pool, Some(channel))
        .await
        .map_err(|error| {
            tracing::warn!(%error, "list channel connections failed");
            internal()
        })?;
    let map: HashMap<Uuid, ChannelConnection> = connections
        .into_iter()
        .map(|connection| (connection.connection_id, connection))
        .collect();
    Ok(build_payload(channel, &routes, &map))
}

fn build_payload(
    channel: ChannelKind,
    routes: &[ChannelRoute],
    connections: &HashMap<Uuid, ChannelConnection>,
) -> Value {
    let entries: Vec<Value> = routes
        .iter()
        .map(|route| route_entry_json(route, connections))
        .collect();
    let default_entry = routes
        .iter()
        .find(|route| route.is_default)
        .map(|route| route_entry_json(route, connections));
    let fallback_entries: Vec<Value> = routes
        .iter()
        .filter(|route| !route.is_default)
        .map(|route| route_entry_json(route, connections))
        .collect();
    json!({
        "channel": channel.as_str(),
        "channel_label": channel_label(channel),
        "default_connection_id": routes.iter().find(|r| r.is_default).map(|r| r.connection_id.to_string()),
        "default": default_entry,
        "fallbacks": fallback_entries,
        "routes": entries,
    })
}

pub(crate) async fn get_route(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let channel = channel_from_route(request)?;
    let svc = svc_or_internal(state).await?;
    Ok(json_resp(route_payload(&svc.pool, channel).await?, 200))
}

fn parse_connection_id(value: &Value, field: &str) -> Result<Uuid, Response> {
    let Some(raw) = value.as_str() else {
        return Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "connection id must be a UUID string",
            field,
            "invalid_id",
            "connection id must be a UUID string",
        ));
    };
    Uuid::parse_str(raw).map_err(|_| {
        problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "invalid UUID",
            field,
            "invalid_id",
            "invalid UUID",
        )
    })
}

fn parse_default(obj: &Map<String, Value>) -> Result<Option<Uuid>, Response> {
    match obj.get("default_connection_id") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => Ok(Some(parse_connection_id(value, "default_connection_id")?)),
    }
}

fn parse_fallbacks(obj: &Map<String, Value>) -> Result<Vec<Uuid>, Response> {
    match obj.get("fallback_connection_ids") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| parse_connection_id(item, "fallback_connection_ids"))
            .collect(),
        Some(_) => Err(problem_field(
            422,
            "invalid_payload",
            "Invalid payload",
            "fallback_connection_ids must be an array",
            "fallback_connection_ids",
            "invalid_payload",
            "fallback_connection_ids must be an array",
        )),
    }
}

fn duplicate_route() -> Response {
    problem_field(
        422,
        "invalid_payload",
        "Invalid payload",
        "duplicate connection in route list",
        "fallback_connection_ids",
        "duplicate_connection",
        "duplicate connection in route list",
    )
}

fn validate_route_targets(
    connections: &HashMap<Uuid, ChannelConnection>,
    channel: ChannelKind,
    default_id: Option<Uuid>,
    fallback_ids: &[Uuid],
) -> Result<(), Response> {
    let mut seen = HashSet::new();
    if let Some(id) = default_id {
        seen.insert(id);
    }
    for id in fallback_ids {
        if !seen.insert(*id) {
            return Err(duplicate_route());
        }
    }
    for id in default_id.iter().chain(fallback_ids.iter()) {
        let Some(connection) = connections.get(id) else {
            return Err(connection_not_found());
        };
        if connection.channel != channel {
            return Err(problem_field(
                422,
                "connection_channel_mismatch",
                "Unprocessable Entity",
                "connection belongs to a different channel",
                "connection_id",
                "connection_channel_mismatch",
                "connection belongs to a different channel",
            ));
        }
        if connection.status == "disabled" {
            return Err(prob(
                422,
                "connection_unhealthy",
                "Unprocessable Entity",
                "disabled connections cannot be routed",
            ));
        }
    }
    if let Some(id) = default_id {
        let connection = connections.get(&id).ok_or_else(connection_not_found)?;
        if connection.status != "connected" {
            return Err(prob(
                422,
                "connection_unhealthy",
                "Unprocessable Entity",
                "default connection must be connected before routing",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn put_route(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let channel = channel_from_route(request)?;
    let obj = body_object(request)?;
    if let Some(problem) =
        reject_unknown_fields(&obj, &["default_connection_id", "fallback_connection_ids"])
    {
        return Err(problem);
    }
    let default_id = parse_default(&obj)?;
    let fallback_ids = parse_fallbacks(&obj)?;
    let svc = svc_or_internal(state).await?;
    let connections = cstore::list_channel_connections(&svc.pool, None)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "list channel connections failed");
            internal()
        })?;
    let map: HashMap<Uuid, ChannelConnection> = connections
        .into_iter()
        .map(|connection| (connection.connection_id, connection))
        .collect();
    validate_route_targets(&map, channel, default_id, &fallback_ids)?;
    let routes = cstore::replace_channel_routes(&svc.pool, channel, default_id, &fallback_ids)
        .await
        .map_err(|error| storage_error_response(error, "connection_not_found"))?;
    audit_event(
        &svc.pool,
        "route.updated",
        &principal,
        "channel_route",
        channel.as_str(),
        &json!({
            "channel": channel.as_str(),
            "default_connection_id": default_id.map(|id| id.to_string()),
            "fallback_connection_ids": fallback_ids.iter().map(Uuid::to_string).collect::<Vec<_>>(),
        }),
    )
    .await;
    let channel_map: HashMap<Uuid, ChannelConnection> = map
        .into_iter()
        .filter(|(_, connection)| connection.channel == channel)
        .collect();
    Ok(json_resp(
        build_payload(channel, &routes, &channel_map),
        200,
    ))
}

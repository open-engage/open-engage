//! Templates, messages, destinations, provider webhooks and unsubscribe
//! (01 sections 9, 10, 13). Ported from the axum routes in
//! `apps/api/src/routes/templates_messages.rs`, `destinations.rs` and
//! `webhooks_in.rs`: same engine/storage calls, status codes, JSON shapes
//! and ordering. API-group routes are registered without the `/v1` prefix
//! (the api group adds it); provider receivers and unsubscribe are
//! ungrouped (no prefix, no session/CSRF) via `register_plain`.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use laravel::prelude::*;
use open_engage_domain::ChannelKind;
use open_engage_engine::delivery as eng;
use open_engage_storage::channels as cstore;
use open_engage_storage::delivery as store;
use serde_json::{Value, json};
use uuid::Uuid;

use super::common::{field_err, fmt_ts, internal, prob, problem_field};
use crate::services::Services;

pub const EVENT_TYPES: &[&str] = &[
    "journey.entered",
    "journey.completed",
    "journey.exited",
    "message.sent",
    "message.delivered",
    "message.bounced",
    "message.failed",
    "segment.membership.changed",
    "profile.deleted",
];

pub(super) const LEDGER_STATUSES: &[&str] = &[
    "queued",
    "sending",
    "accepted",
    "delivered",
    "opened",
    "clicked",
    "bounced",
    "failed",
    "suppressed",
    "reconciled",
];

pub(super) const DELIVERY_STATUSES: &[&str] = &[
    "pending",
    "delivering",
    "delivered",
    "failed",
    "dead",
    "cancelled",
];

// ---------------------------------------------------------------------------
// Request/response helpers specific to delivery handlers.
// ---------------------------------------------------------------------------

/// Parse the raw body exactly as the axum routes did: content-type gate,
/// 1 MiB cap, JSON syntax, object shape. `lenient` mirrors the
/// destinations variant (empty body -> `{}`, content-type only enforced
/// for non-empty bodies); the templates/messages variant is strict.
/// Multipart bodies never reach `content()`, so a missing body counts as
/// non-empty for the content-type gate.
pub(super) fn parse_json_body(
    request: &Request,
    body: Option<&[u8]>,
    lenient: bool,
) -> Result<Value, Response> {
    let ct = request.header("content-type").unwrap_or("");
    if lenient {
        let nonempty = body.map(|b| !b.is_empty()).unwrap_or(true);
        if nonempty && !ct.contains("application/json") {
            return Err(prob(
                415,
                "unsupported_media_type",
                "Unsupported media type",
                "expected application/json",
            ));
        }
    } else if !ct.contains("application/json") {
        return Err(prob(
            415,
            "unsupported_media_type",
            "Unsupported media type",
            "expected application/json",
        ));
    }
    let body = body.unwrap_or(&[]);
    if body.len() > 1_048_576 {
        return Err(prob(
            413,
            "payload_too_large",
            "Payload too large",
            "request body exceeds 1048576 bytes",
        ));
    }
    if lenient && body.is_empty() {
        return Ok(json!({}));
    }
    let v: Value = serde_json::from_slice(body).map_err(|_| {
        prob(
            400,
            "invalid_json",
            "Invalid JSON",
            "request body is not valid JSON",
        )
    })?;
    if !v.is_object() {
        return Err(field_err("", "invalid_payload", "expected a JSON object"));
    }
    Ok(v)
}

pub(super) fn body_bytes(request: &Request) -> Option<&[u8]> {
    request.content().map(|b| &b[..])
}

pub(super) fn reject_unknown(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
) -> Option<Response> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Some(field_err(key, "invalid_payload", "unknown field"));
        }
    }
    None
}

fn str_field<'a>(obj: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a str> {
    obj.get(name).and_then(|v| v.as_str())
}

pub(super) fn parse_limit(query: &HashMap<String, String>) -> Result<i64, Response> {
    match query.get("limit") {
        None => Ok(50),
        Some(raw) => match raw.parse::<i64>() {
            Ok(n) if (1..=200).contains(&n) => Ok(n),
            _ => Err(field_err(
                "limit",
                "invalid_payload",
                "limit must be 1..200",
            )),
        },
    }
}

pub(super) fn invalid_cursor() -> Response {
    problem_field(
        422,
        "invalid_cursor",
        "Invalid cursor",
        "cursor is invalid or expired",
        "cursor",
        "invalid_cursor",
        "cursor is invalid or expired",
    )
}

pub(super) fn parse_cursor_str(
    svc: &Services,
    query: &HashMap<String, String>,
) -> Result<Option<(DateTime<Utc>, String)>, Response> {
    match query.get("cursor") {
        None => Ok(None),
        Some(raw) => eng::decode_cursor(&svc.config.master_key, raw)
            .map(Some)
            .ok_or_else(invalid_cursor),
    }
}

pub(super) fn parse_cursor_uuid(
    svc: &Services,
    query: &HashMap<String, String>,
) -> Result<Option<(DateTime<Utc>, Uuid)>, Response> {
    match query.get("cursor") {
        None => Ok(None),
        Some(raw) => {
            let decoded = eng::decode_cursor(&svc.config.master_key, raw)
                .and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
            decoded.map(Some).ok_or_else(invalid_cursor)
        }
    }
}

pub(crate) fn invalid_read_channel() -> Response {
    problem_field(
        422,
        "invalid_channel",
        "Invalid channel",
        "channel must be email, sms, push, in_app or webhook",
        "channel",
        "invalid_channel",
        "channel must be email, sms, push, in_app or webhook",
    )
}

pub(crate) fn parse_read_channels(raw: &str) -> Result<Vec<ChannelKind>, Response> {
    ChannelKind::read_filter_channels(raw).map_err(|_| invalid_read_channel())
}

pub(super) fn direct_send_channel(raw: &str) -> Result<ChannelKind, Response> {
    match ChannelKind::parse(raw) {
        Some(channel) if channel.supports_direct_send() => Ok(channel),
        _ => Err(problem_field(
            422,
            "invalid_channel",
            "Invalid channel",
            "channel must be email, sms, push or in_app",
            "channel",
            "invalid_channel",
            "channel must be email, sms, push or in_app",
        )),
    }
}

pub(super) fn write_channel(raw: &str) -> Result<ChannelKind, Response> {
    ChannelKind::validate_write(raw).map_err(|_| invalid_read_channel())
}

pub(super) fn template_json(t: &store::TemplateRecord, connection_id: Option<Uuid>) -> Value {
    json!({
        "template_id": t.template_id.to_string(),
        "name": t.name,
        "channel": t.channel,
        "version": t.version,
        "status": t.status,
        "subject": t.subject,
        "body": t.body,
        "from_email": t.from_email,
        "from_name": t.from_name,
        "reply_to": t.reply_to,
        "connection_id": connection_id.map(|u| u.to_string()),
        "created_at": fmt_ts(t.created_at),
        "updated_at": fmt_ts(t.updated_at),
    })
}

pub(super) async fn template_connection_id(
    pool: &sqlx::PgPool,
    template_id: Uuid,
) -> Result<Option<Uuid>, sqlx::Error> {
    let row: Option<Option<Uuid>> =
        sqlx::query_scalar("SELECT connection_id FROM delivery.templates WHERE template_id = $1")
            .bind(template_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.flatten())
}

pub(super) async fn template_connection_ids(
    pool: &sqlx::PgPool,
    ids: &[Uuid],
) -> Result<HashMap<Uuid, Uuid>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(Uuid, Option<Uuid>)> = sqlx::query_as(
        "SELECT template_id, connection_id FROM delivery.templates WHERE template_id = ANY($1)",
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(id, conn)| conn.map(|c| (id, c)))
        .collect())
}

pub(super) fn route_probe_ledger(
    channel: &str,
    provider: &str,
    connection_id: Option<Uuid>,
    allow_fallback: bool,
) -> store::LedgerRecord {
    let now = Utc::now();
    store::LedgerRecord {
        message_id: String::new(),
        user_id: String::new(),
        channel: channel.to_string(),
        origin: String::new(),
        idempotency_key: String::new(),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: None,
        recipient_hash: None,
        provider: provider.to_string(),
        connection_id,
        allow_fallback,
        provider_message_id: None,
        status: String::new(),
        status_reason: None,
        attempts: 0,
        scheduled_at: None,
        sent_at: None,
        accepted_at: None,
        delivered_at: None,
        opened_at: None,
        clicked_at: None,
        bounced_at: None,
        failed_at: None,
        suppressed_at: None,
        reconciled_at: None,
        metadata: json!({}),
        created_at: now,
        updated_at: now,
    }
}

pub(super) fn ledger_json(l: &store::LedgerRecord) -> Value {
    let fmt = |d: &Option<DateTime<Utc>>| d.map(|x| x.format("%Y-%m-%dT%H:%M:%SZ").to_string());
    json!({
        "message_id": l.message_id,
        "user_id": l.user_id,
        "channel": l.channel,
        "origin": l.origin,
        "idempotency_key": l.idempotency_key,
        "journey_id": l.journey_id.map(|u| u.to_string()),
        "run_id": l.run_id.map(|u| u.to_string()),
        "node_id": l.node_id,
        "journey_version": l.journey_version,
        "template_id": l.template_id.map(|u| u.to_string()),
        "recipient_hash": l.recipient_hash.as_ref().map(hex::encode),
        "provider": l.provider,
        "connection_id": l.connection_id.map(|u| u.to_string()),
        "allow_fallback": l.allow_fallback,
        "provider_message_id": l.provider_message_id,
        "status": l.status,
        "status_reason": l.status_reason,
        "attempts": l.attempts,
        "scheduled_at": fmt(&l.scheduled_at),
        "sent_at": fmt(&l.sent_at),
        "accepted_at": fmt(&l.accepted_at),
        "delivered_at": fmt(&l.delivered_at),
        "opened_at": fmt(&l.opened_at),
        "clicked_at": fmt(&l.clicked_at),
        "bounced_at": fmt(&l.bounced_at),
        "failed_at": fmt(&l.failed_at),
        "suppressed_at": fmt(&l.suppressed_at),
        "reconciled_at": fmt(&l.reconciled_at),
        "metadata": l.metadata,
        "created_at": fmt(&Some(l.created_at)),
        "updated_at": fmt(&Some(l.updated_at)),
    })
}

pub(crate) fn parse_query_connection_id(
    query: &HashMap<String, String>,
) -> Result<Option<Uuid>, Response> {
    match query
        .get("connection_id")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        None => Ok(None),
        Some(raw) => Uuid::parse_str(raw).map(Some).map_err(|_| {
            field_err(
                "connection_id",
                "invalid_payload",
                "connection_id must be a uuid",
            )
        }),
    }
}

pub(crate) struct LedgerQuery {
    pub user_id: Option<String>,
    pub status: Option<String>,
    pub channels: Option<Vec<ChannelKind>>,
    pub provider: Option<String>,
    pub connection_id: Option<Uuid>,
    pub journey_id: Option<Uuid>,
    pub run_id: Option<Uuid>,
    pub after: Option<(DateTime<Utc>, String)>,
    pub limit: i64,
}

/// List ledger rows across one or more channel scopes, applying optional
/// provider/connection filters in memory and returning at most `limit` rows
/// in `(created_at DESC, message_id DESC)` order.
pub(crate) async fn list_ledger_filtered(
    svc: &Services,
    q: &LedgerQuery,
) -> Result<Vec<store::LedgerRecord>, Response> {
    let provider_filter = q
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let filter_connections = provider_filter.is_some() || q.connection_id.is_some();
    let connection_providers: HashMap<Uuid, String> = if filter_connections {
        cstore::list_channel_connections(&svc.pool, None)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "ledger connection filter read failed");
                internal()
            })?
            .into_iter()
            .map(|c| (c.connection_id, c.provider_key))
            .collect()
    } else {
        HashMap::new()
    };
    let matches = |record: &store::LedgerRecord| -> bool {
        if let Some(conn_id) = q.connection_id
            && record.connection_id != Some(conn_id)
        {
            return false;
        }
        if let Some(provider) = provider_filter {
            let by_record = record.provider == provider;
            let by_connection = record
                .connection_id
                .and_then(|id| connection_providers.get(&id))
                .is_some_and(|key| key == provider);
            if !by_record && !by_connection {
                return false;
            }
        }
        true
    };
    let scopes: Vec<Option<ChannelKind>> = match &q.channels {
        Some(channels) => channels.iter().copied().map(Some).collect(),
        None => vec![None],
    };
    let target = q.limit.max(1) as usize;
    let mut merged: Vec<store::LedgerRecord> = Vec::new();
    for scope in scopes {
        let channel = scope.map(ChannelKind::as_str);
        let mut collected: Vec<store::LedgerRecord> = Vec::new();
        let mut cursor = q.after.clone();
        loop {
            let remaining = target.saturating_sub(collected.len());
            let chunk = if filter_connections {
                (remaining + 1).max(200) as i64
            } else {
                (remaining + 1) as i64
            };
            let batch = store::list_ledger(
                &svc.pool,
                q.user_id.as_deref(),
                q.status.as_deref(),
                channel,
                q.journey_id,
                q.run_id,
                cursor.clone(),
                chunk,
            )
            .await
            .map_err(|error| {
                tracing::warn!(%error, "ledger list failed");
                internal()
            })?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len() as i64;
            let last = batch.last().map(|r| (r.created_at, r.message_id.clone()));
            for record in batch {
                if matches(&record) {
                    collected.push(record);
                }
            }
            if collected.len() >= target || !filter_connections {
                break;
            }
            if fetched < chunk {
                break;
            }
            cursor = last;
        }
        collected.truncate(target + 1);
        merged.extend(collected);
    }
    merged.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| b.message_id.cmp(&a.message_id))
    });
    merged.truncate(target);
    Ok(merged)
}

pub(super) fn template_not_found() -> Response {
    prob(
        404,
        "template_not_found",
        "Template not found",
        "no such template",
    )
}

pub(super) fn destination_not_found() -> Response {
    prob(
        404,
        "destination_not_found",
        "Destination not found",
        "no such destination",
    )
}

mod destinations;
mod outbound;
mod provider_callbacks;
mod sends;
mod templates;
mod unsubscribe;

use destinations::{
    create_destination, delete_destination, get_destination, list_destinations, patch_destination,
    test_destination,
};
use outbound::{discard_logs, list_deliveries, replay_delivery};
use provider_callbacks::{ses_webhook, twilio_webhook};
use sends::{list_messages, send_message};
use templates::{create_template, get_template, list_templates, preview_template};
use unsubscribe::{unsubscribe_get, unsubscribe_post};

// ---------------------------------------------------------------------------
// Handler wrappers + registration
// ---------------------------------------------------------------------------

macro_rules! handler {
    ($name:ident, $inner:ident) => {
        pub async fn $name(request: Request) -> laravel::Result<Response> {
            Ok(match $inner(&request).await {
                Ok(resp) => resp,
                Err(resp) => resp,
            })
        }
    };
}

handler!(create_template_handler, create_template);
handler!(list_templates_handler, list_templates);
handler!(get_template_handler, get_template);
handler!(preview_template_handler, preview_template);
handler!(send_message_handler, send_message);
handler!(list_messages_handler, list_messages);
handler!(create_destination_handler, create_destination);
handler!(list_destinations_handler, list_destinations);
handler!(get_destination_handler, get_destination);
handler!(patch_destination_handler, patch_destination);
handler!(delete_destination_handler, delete_destination);
handler!(test_destination_handler, test_destination);
handler!(list_deliveries_handler, list_deliveries);
handler!(replay_delivery_handler, replay_delivery);
handler!(discard_logs_handler, discard_logs);
handler!(ses_webhook_handler, ses_webhook);
handler!(twilio_webhook_handler, twilio_webhook);
handler!(unsubscribe_get_handler, unsubscribe_get);
handler!(unsubscribe_post_handler, unsubscribe_post);

/// API-group routes (the `/v1` prefix is added by the api group).
pub fn register(route: &mut Router) {
    route.post("/templates", create_template_handler);
    route.get("/templates", list_templates_handler);
    route.get("/templates/{template_id}", get_template_handler);
    route.post("/templates/{template_id}/preview", preview_template_handler);
    route.post("/messages/send", send_message_handler);
    route.get("/messages", list_messages_handler);
    route.post("/destinations", create_destination_handler);
    route.get("/destinations", list_destinations_handler);
    route.get("/destinations/{destination_id}", get_destination_handler);
    route.patch("/destinations/{destination_id}", patch_destination_handler);
    route.delete("/destinations/{destination_id}", delete_destination_handler);
    route.post(
        "/destinations/{destination_id}/test",
        test_destination_handler,
    );
    route.get(
        "/destinations/{destination_id}/deliveries",
        list_deliveries_handler,
    );
    route.post(
        "/destinations/{destination_id}/deliveries/{delivery_id}/replay",
        replay_delivery_handler,
    );
    route.post("/delivery-logs/discard", discard_logs_handler);
}

/// Ungrouped routes: no `/v1` prefix, no session/CSRF. Called by the
/// orchestrator from `routes/plain.rs`.
pub fn register_plain(route: &mut Router) {
    route.post("/webhooks/providers/ses", ses_webhook_handler);
    route.post("/webhooks/providers/twilio", twilio_webhook_handler);
    route.get("/unsubscribe/{token}", unsubscribe_get_handler);
    route.post("/unsubscribe/{token}", unsubscribe_post_handler);
}

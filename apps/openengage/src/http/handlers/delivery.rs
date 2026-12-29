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
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::{Value, json};
use uuid::Uuid;

use super::common::{field_err, fmt_ts, prob, problem_field};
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

pub(super) fn template_json(t: &store::TemplateRecord) -> Value {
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
        "created_at": fmt_ts(t.created_at),
        "updated_at": fmt_ts(t.updated_at),
    })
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

//! Read-only dashboard pages (CARD-011 / 05 section 4): Inertia pages over
//! the existing engine/storage read functions. No mutations are performed
//! here; authoring stays on the /v1 API. Access requires a console session
//! (`oe_session`, verified via `security::verify_session`, as in
//! admin::console_session) or a Bearer API key with `read` scope
//! (`auth::authorize`); otherwise 401.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use laravel::inertia::{self, Page, props};
use laravel::prelude::*;
use open_engage_connectors::channels::{ProviderManifest, ProviderRegistry};
use open_engage_domain::{ChannelKind, Scope};
use open_engage_engine::delivery as deng;
use open_engage_engine::security as sec;
use open_engage_storage::channels as cstore;
use open_engage_storage::channels::{ChannelSummary, ChannelSummaryReport};
use open_engage_storage::dashboard as dashstore;
use open_engage_storage::delivery as dstore;
use open_engage_storage::security as secstore;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::common::{fmt_ts, identity_keys, percent_decode, query_map, session_cookie};
use crate::http::auth::authorize;
use crate::http::handlers::channels::common as chcommon;
use crate::http::handlers::privacy::erasure_json;
use crate::http::handlers::profiles::valid_user_id;
use crate::services::{ServiceState, Services};
use laravel::container::Inject;

#[derive(Deserialize)]
pub(super) struct UserIdPath {
    pub(super) user_id: String,
}

#[derive(Deserialize)]
pub(super) struct SegmentPath {
    segment_id: Uuid,
}

#[derive(Deserialize)]
pub(super) struct JourneyPath {
    journey_id: Uuid,
}

#[derive(Deserialize)]
pub(super) struct ImportPath {
    import_id: String,
}

pub(super) struct DashSession {
    pub(super) user_id: Option<String>,
    pub(super) email: Option<String>,
    pub(super) display_name: Option<String>,
    pub(super) role: Option<String>,
    pub(super) scopes: Vec<String>,
    pub(super) csrf: Option<String>,
    pub(super) can_unmask: bool,
}

pub(super) fn session_json(s: &DashSession) -> Value {
    json!({
        "user_id": s.user_id,
        "email": s.email,
        "display_name": s.display_name,
        "role": s.role,
        "scopes": s.scopes,
        "csrf": s.csrf,
        "can_unmask": s.can_unmask,
    })
}

/// Console session first (oe_session cookie + active user + current role,
/// mirroring admin::console_session); fall back to a read-scoped API key.
pub(super) async fn dash_session(
    request: &Request,
    svc: &Services,
    state: &ServiceState,
) -> Option<DashSession> {
    if let Some(cookie) = session_cookie(request)
        && let Some(sess) = sec::verify_session(&svc.config, &cookie)
        && let Ok(Some(user)) = secstore::find_console_user(&svc.pool, sess.user_id).await
        && user.status == "active"
    {
        let role = user
            .role
            .as_deref()
            .and_then(open_engage_domain::Role::parse);
        let scopes: Vec<String> = match role {
            Some(r) => crate::http::auth::effective_role_scopes(&svc.pool, r)
                .await
                .into_iter()
                .map(|s| s.as_str().to_string())
                .collect(),
            None => Vec::new(),
        };
        if !scopes.iter().any(|scope| scope == Scope::Read.as_str()) {
            return None;
        }
        let can_unmask = matches!(
            role,
            Some(open_engage_domain::Role::Owner | open_engage_domain::Role::Admin)
        );
        return Some(DashSession {
            user_id: Some(sess.user_id.to_string()),
            email: Some(user.email),
            display_name: user.display_name,
            role: user.role,
            scopes,
            csrf: Some(sess.csrf),
            can_unmask,
        });
    }
    if let Ok(principal) = authorize(request, Scope::Read, state).await {
        let can_unmask = principal.scopes.contains(&Scope::Admin);
        return Some(DashSession {
            user_id: None,
            email: None,
            display_name: None,
            role: None,
            scopes: principal
                .scopes
                .iter()
                .map(|s| s.as_str().to_string())
                .collect(),
            csrf: None,
            can_unmask,
        });
    }
    None
}

pub(super) async fn gate(request: &Request, state: &ServiceState) -> laravel::Result<DashSession> {
    let svc = state.get().await.map_err(|_| laravel::abort(500))?;
    dash_session(request, &svc, state)
        .await
        .ok_or_else(|| laravel::abort_with(401, "unauthorized"))
}

pub(super) async fn svc_or_500(state: &ServiceState) -> laravel::Result<std::sync::Arc<Services>> {
    state.get().await.map_err(|_| laravel::abort(500))
}

/// All decoded values for a repeated query parameter (e.g. attr chips).
pub(super) fn query_values(request: &Request, name: &str) -> Vec<String> {
    let mut out = Vec::new();
    for pair in request.uri().query().unwrap_or("").split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if percent_decode(key) == name {
            out.push(percent_decode(value));
        }
    }
    out
}

pub(super) fn parse_limit(query: &HashMap<String, String>) -> i64 {
    query
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(50)
        .clamp(1, 200)
}

/// Offset cursors for offset-based lists (segments, journeys, members,
/// consents, profile events): the decimal offset as an opaque string.
pub(super) fn parse_offset(query: &HashMap<String, String>) -> i64 {
    query
        .get("cursor")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0)
        .max(0)
}

pub(super) fn next_offset_cursor(offset: i64, limit: i64, has_more: bool) -> Value {
    if has_more {
        json!((offset + limit).to_string())
    } else {
        Value::Null
    }
}

/// Slice an over-fetched page (offset cursor lists).
fn page_slice<T>(mut rows: Vec<T>, offset: i64, limit: i64) -> (Vec<T>, bool) {
    let off = offset.max(0) as usize;
    let lim = limit.max(0) as usize;
    let total = rows.len();
    let has_more = total > off + lim;
    rows = rows
        .into_iter()
        .skip(off)
        .take(lim + 1usize.min(total.saturating_sub(off + lim)))
        .collect();
    if rows.len() > lim {
        rows.truncate(lim);
    }
    (rows, has_more)
}

pub(super) fn signed_after(
    svc: &Services,
    query: &HashMap<String, String>,
) -> Option<(DateTime<Utc>, String)> {
    query
        .get("cursor")
        .and_then(|c| deng::decode_cursor(&svc.config.master_key, c))
}

pub(super) fn fmt_opt(d: &Option<DateTime<Utc>>) -> Option<String> {
    d.map(fmt_ts)
}

pub(super) fn fail(
    component: &str,
    session: &DashSession,
    status: u16,
    code: &str,
    detail: &str,
) -> Page {
    inertia::render(
        component,
        props! {
            "error" => json!({"status": status, "code": code, "detail": detail}),
            "session" => session_json(session),
        },
    )
    .with_status(status)
}

pub(super) fn usage_counters_json(counters: &[secstore::UsageRow]) -> Vec<Value> {
    counters
        .iter()
        .map(|r| {
            json!({
                "counter_key": r.counter_key,
                "bucket_kind": r.bucket_kind,
                "bucket_start": fmt_ts(r.bucket_start),
                "used": r.used,
            })
        })
        .collect()
}

pub(super) async fn usage_value(svc: &Services) -> laravel::Result<Value> {
    let (projection, meta) = dashstore::usage_projection_with_meta(&svc.pool)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard usage read failed");
            laravel::abort(500)
        })?;
    if let Some(reason) = &meta.unavailable {
        tracing::warn!(source = meta.source, reason = %reason, "dashboard usage projection metadata unavailable");
    }
    Ok(json!({
        "counters": usage_counters_json(&projection.counters),
        "profiles_total": projection.profiles_total,
        "events_total": projection.events_total,
    }))
}

pub(super) async fn raw_event_retention_days(pool: &sqlx::PgPool) -> laravel::Result<i64> {
    open_engage_engine::ingestion::event_retention_days(pool)
        .await
        .map_err(|error| {
            tracing::error!(%error, "raw event retention policy read failed");
            laravel::abort(500)
        })
}

pub(super) async fn limits_value(pool: &sqlx::PgPool) -> laravel::Result<Value> {
    let days = raw_event_retention_days(pool).await?;
    Ok(limits_value_for_days(days))
}

pub(super) fn limits_value_for_days(days: i64) -> Value {
    let Ok(limits) = serde_json::from_str::<Value>(open_engage_contracts::LIMITS_JSON) else {
        return Value::Null;
    };
    limits_value_for_days_in(limits, days)
}

fn limits_value_for_days_in(mut limits: Value, days: i64) -> Value {
    limits["retention"]["raw_events_days"] = json!(days);
    limits["rules"]["max_window_days"] = json!(days);
    limits
}

pub(super) fn ledger_json(l: &dstore::LedgerRecord) -> Value {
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
        "scheduled_at": fmt_opt(&l.scheduled_at),
        "sent_at": fmt_opt(&l.sent_at),
        "accepted_at": fmt_opt(&l.accepted_at),
        "delivered_at": fmt_opt(&l.delivered_at),
        "opened_at": fmt_opt(&l.opened_at),
        "clicked_at": fmt_opt(&l.clicked_at),
        "bounced_at": fmt_opt(&l.bounced_at),
        "failed_at": fmt_opt(&l.failed_at),
        "suppressed_at": fmt_opt(&l.suppressed_at),
        "reconciled_at": fmt_opt(&l.reconciled_at),
        "metadata": l.metadata,
        "created_at": fmt_ts(l.created_at),
        "updated_at": fmt_ts(l.updated_at),
    })
}

pub(super) fn destination_json(svc: &Services, d: &dstore::DestinationRecord) -> Value {
    let prefix = deng::decrypt_secret(
        &svc.config.master_key,
        &d.signing_secret_ciphertext,
        &d.signing_secret_nonce,
    )
    .map(|s| deng::signing_secret_prefix(&s))
    .unwrap_or_default();
    json!({
        "destination_id": d.destination_id.to_string(),
        "name": d.name,
        "type": "webhook",
        "status": d.status,
        "endpoint_url": d.endpoint_url,
        "event_types": d.event_types,
        "concurrency_limit": d.concurrency_limit,
        "timeout_ms": d.timeout_ms,
        "max_attempts": d.max_attempts,
        "signing_secret_prefix": prefix,
        "signing_secret_rotated_at": fmt_opt(&d.signing_secret_rotated_at),
        "last_tested_at": fmt_opt(&d.last_tested_at),
        "last_test_status": d.last_test_status,
        "created_at": fmt_ts(d.created_at),
        "updated_at": fmt_ts(d.updated_at),
    })
}

/// Allow-listed keys copied from outbound payloads into console props.
const SAFE_PAYLOAD_KEYS: &[&str] = &[
    "event_id",
    "type",
    "occurred_at",
    "data",
    "action",
    "channel",
    "provider",
    "status",
    "outcome",
    "reason",
    "trigger_type",
    "entry_epoch",
    "entered_at",
    "completed_at",
    "exited_at",
    "changed_at",
    "version",
    "rule_version",
    "event_type",
    "subject_id",
    "user_id",
    "segment_id",
    "journey_id",
    "run_id",
    "node_id",
    "template_id",
    "destination_id",
    "message_id",
    "original_delivery_id",
    "new_delivery_id",
    "source",
];

fn mask_identifier(value: &str) -> String {
    if let Some(rest) = value.strip_prefix("usr_") {
        let head: String = rest.chars().take(4).collect();
        return format!("usr_{head}…");
    }
    let head: String = value.chars().take(4).collect();
    format!("{head}…")
}

fn looks_like_email(value: &str) -> bool {
    let mut parts = value.split('@');
    matches!((parts.next(), parts.next(), parts.next()), (Some(a), Some(b), None) if !a.is_empty() && b.contains('.'))
}

fn looks_like_phone(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with('+')
        && trimmed.len() >= 8
        && trimmed
            .chars()
            .skip(1)
            .all(|c| c.is_ascii_digit() || matches!(c, ' ' | '-' | '(' | ')'))
}

fn safe_scalar(key: &str, value: &Value) -> Option<Value> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Some(value.clone()),
        Value::String(text) => {
            if key == "user_id" || key == "subject_id" || text.starts_with("usr_") {
                return Some(Value::String(mask_identifier(text)));
            }
            if looks_like_email(text) {
                let domain = text.split_once('@').map(|(_, d)| d).unwrap_or("");
                return Some(Value::String(format!("•••••@{domain}")));
            }
            if looks_like_phone(text) {
                return Some(Value::String("•••••••".to_string()));
            }
            Some(Value::String(text.chars().take(240).collect()))
        }
        _ => None,
    }
}

fn redact_payload_map(value: &Value, depth: usize) -> Value {
    if depth > 2 {
        return Value::Null;
    }
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, entry) in map {
                if !SAFE_PAYLOAD_KEYS.contains(&key.as_str()) {
                    continue;
                }
                if key == "data" {
                    let nested = redact_payload_map(entry, depth + 1);
                    if !matches!(&nested, Value::Object(m) if m.is_empty()) {
                        out.insert(key.clone(), nested);
                    }
                } else if let Some(safe) = safe_scalar(key, entry) {
                    out.insert(key.clone(), safe);
                }
            }
            Value::Object(out)
        }
        Value::String(text) => {
            safe_scalar("value", &Value::String(text.clone())).unwrap_or(Value::Null)
        }
        _ => Value::Null,
    }
}

/// Payload inspector/clipboard projection: bounded, allow-listed and masked.
pub(super) fn redacted_request_preview(payload: &Value) -> Value {
    let fields = redact_payload_map(payload, 0);
    let omitted = match (payload.as_object(), fields.as_object()) {
        (Some(source), Some(safe)) => source.keys().filter(|key| !safe.contains_key(*key)).count(),
        _ => 0,
    };
    json!({
        "available": payload.is_object(),
        "fields": fields,
        "omitted_keys": omitted,
        "note": "Only allow-listed, masked fields are shown. Credentials and nested provider data are omitted.",
    })
}

pub(super) fn mask_emails(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == '@' {
            // Replace the whole local@domain token with a mask.
            while out
                .chars()
                .last()
                .is_some_and(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '%' | '+' | '-'))
            {
                out.pop();
            }
            out.push_str("***@***");
            i += 1;
            while i < bytes.len() && (bytes[i].is_alphanumeric() || matches!(bytes[i], '.' | '-')) {
                i += 1;
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

pub(super) fn safe_error_text(error: Option<&str>) -> Option<String> {
    error.map(|raw| {
        let cleaned: String = raw
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .take(240)
            .collect();
        if cleaned.contains("://") {
            safe_endpoint(&cleaned)
        } else {
            cleaned
        }
    })
}

pub(super) fn outbound_json(o: &dstore::OutboundRecord) -> Value {
    json!({
        "source": "webhook",
        "webhook_event_id": o.webhook_event_id.to_string(),
        "delivery_id": o.webhook_event_id.to_string(),
        "destination_id": o.destination_id.to_string(),
        "event_type": o.event_type,
        "subject_id": o.subject_id.as_deref().map(mask_identifier),
        "dedupe_key": o.dedupe_key,
        "status": o.status,
        "attempts": o.attempts,
        "due_at": fmt_ts(o.due_at),
        "last_status_code": o.last_status_code,
        "last_error": safe_error_text(o.last_error.as_deref()),
        "delivered_at": fmt_opt(&o.delivered_at),
        "dead_lettered_at": fmt_opt(&o.dead_lettered_at),
        "replay_of": o.replay_of.map(|u| u.to_string()),
        "created_at": fmt_ts(o.created_at),
        "updated_at": fmt_ts(o.updated_at),
        "request_preview": redacted_request_preview(&o.payload),
        "response": {
            "status_code": o.last_status_code,
            "error": safe_error_text(o.last_error.as_deref()),
            "body_captured": false,
            "note": "Provider response bodies are not captured by the delivery worker.",
        },
    })
}

pub(super) fn audit_json(row: &secstore::AuditRow) -> Value {
    json!({
        "entry_id": row.entry_id.to_string(),
        "seq": row.seq,
        "event_type": row.event_type,
        "actor_type": row.actor_type,
        "actor_id": row.actor_id,
        "subject_type": row.subject_type,
        "subject_id": row.subject_id,
        "payload": row.payload,
        "prev_hash": row.prev_hash,
        "entry_hash": row.entry_hash,
        "created_at": fmt_ts(row.created_at),
    })
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

mod channel_pages;
mod connectors;
mod governance;
mod integrations;
mod journeys;
mod operations;
mod overview;
mod profiles;
mod segments;

use governance::{audit_index, privacy_index, usage_index};
use integrations::integrations_index;
use journeys::{journey_detail, journeys_index};
use operations::{
    delivery_logs_index, destinations_index, import_detail, imports_index, sends_index,
};
use overview::overview;
use profiles::{profile_detail, profile_inspector, profiles_index};
use segments::{segment_builder_edit, segment_builder_new, segment_detail, segments_index};

async fn login_page() -> laravel::Result<Page> {
    Ok(inertia::render("Login", props! {}))
}

async fn invite_accept_page() -> laravel::Result<Page> {
    Ok(inertia::render("Dashboard/InviteAccept", props! {}))
}

// ---------------------------------------------------------------------------
// Shared persisted channel-summary projection (nav, marketplace, governance).
// Mirrors the W4 channel summary status/detail vocabulary without probing.
// ---------------------------------------------------------------------------

pub(super) fn summary_status(row: &ChannelSummary) -> &'static str {
    if row.builtin {
        "builtin"
    } else if row.verified {
        "connected"
    } else if row.needs_attention > 0 {
        "needs_attention"
    } else if row.configured {
        "configured_unverified"
    } else {
        "not_configured"
    }
}

pub(super) fn summary_detail(
    row: &ChannelSummary,
    default_name: Option<&str>,
    status: &str,
) -> String {
    if row.builtin {
        return "Built in — stored and served by Open-Engage".to_string();
    }
    let default_suffix = default_name
        .map(|name| format!(" · default {name}"))
        .unwrap_or_default();
    match status {
        "connected" => {
            let count = row.connected.max(1);
            let noun = if count == 1 {
                "connected provider"
            } else {
                "connected providers"
            };
            format!("{count} {noun}{default_suffix}")
        }
        "needs_attention" => {
            let count = row.needs_attention;
            let noun = if count == 1 {
                "connection needs attention"
            } else {
                "connections need attention"
            };
            format!("{count} {noun}{default_suffix}")
        }
        "configured_unverified" => format!("Credentials saved — not verified{default_suffix}"),
        _ => "Not configured".to_string(),
    }
}

pub(super) fn summary_provider_json(
    registry: Option<&ProviderRegistry>,
    provider_key: &str,
) -> Value {
    let manifest =
        registry.and_then(|reg| chcommon::manifest_lookup(reg, provider_key, &json!({})));
    match manifest {
        Some(manifest) => json!({
            "provider_key": manifest.provider_key,
            "name": manifest.name,
            "logo": manifest.logo,
        }),
        None => json!({
            "provider_key": provider_key,
            "name": provider_key,
            "logo": Value::Null,
        }),
    }
}

pub(super) fn summary_channel_json(
    row: &ChannelSummary,
    registry: Option<&ProviderRegistry>,
) -> Value {
    let status = summary_status(row);
    let connected = row.builtin || row.verified;
    let default_provider = row.default_provider_key.as_deref().map(|key| {
        let mut provider = summary_provider_json(registry, key);
        if let Some(name) = row.default_connection_name.as_deref()
            && let Some(obj) = provider.as_object_mut()
        {
            obj.insert("connection_name".into(), json!(name));
        }
        provider
    });
    let default_name = default_provider
        .as_ref()
        .and_then(|p| p.get("name"))
        .and_then(Value::as_str);
    json!({
        "channel": row.channel.as_str(),
        "label": chcommon::channel_label(row.channel),
        "status": status,
        "connected": connected,
        "configured": row.configured,
        "verified": row.verified,
        "test_passed": row.test_passed,
        "builtin": row.builtin,
        "detail": summary_detail(row, default_name, status),
        "connected_providers": if row.builtin { 1 } else { row.connected },
        "active_connections": row.total_connections,
        "pending_connections": row.pending,
        "needs_attention": row.needs_attention,
        "unverified_connections": row.unverified,
        "total_connections": row.total_connections,
        "enabled_route_count": row.enabled_route_count,
        "fallback_count": row.fallback_count,
        "default_connection_id": row.default_connection_id.map(|id| id.to_string()),
        "default_connection_name": row.default_connection_name,
        "default_provider": default_provider,
        "default_credential_source": row.default_credential_source,
        "default_is_environment": row.default_is_environment,
        "default_last_test_status": row.default_last_test_status,
        "default_last_tested_at": row.default_last_tested_at.map(fmt_ts),
        "default_health_status": row.default_health_status,
        "builtin_status": row.builtin_status,
        "webhook_bridge": row.webhook_bridge,
    })
}

pub(super) fn summary_counts_json(report: &ChannelSummaryReport) -> Value {
    let channels_total = report.channels.len() as i64;
    let channels_connected = report
        .channels
        .iter()
        .filter(|row| row.builtin || row.verified)
        .count() as i64;
    let channels_needs_attention = report
        .channels
        .iter()
        .filter(|row| summary_status(row) == "needs_attention")
        .count() as i64;
    let channels_configured = report.channels.iter().filter(|row| row.configured).count() as i64;
    let channels_unverified = report
        .channels
        .iter()
        .filter(|row| summary_status(row) == "configured_unverified")
        .count() as i64;
    json!({
        "channels_total": channels_total,
        "channels_connected": channels_connected,
        "channels_needs_attention": channels_needs_attention,
        "channels_configured": channels_configured,
        "channels_unverified": channels_unverified,
        "provider_channels_total": report.provider_channels_total,
        "provider_channels_configured": report.provider_channels_configured,
        "provider_channels_verified": report.provider_channels_verified,
    })
}

pub(super) fn empty_summary_counts_json() -> Value {
    json!({
        "channels_total": Value::Null,
        "channels_connected": Value::Null,
        "channels_needs_attention": Value::Null,
        "channels_configured": Value::Null,
        "channels_unverified": Value::Null,
        "provider_channels_total": Value::Null,
        "provider_channels_configured": Value::Null,
        "provider_channels_verified": Value::Null,
    })
}

pub(super) fn unknown_channel_json(channel: ChannelKind) -> Value {
    json!({
        "key": channel.as_str(),
        "channel": channel.as_str(),
        "label": chcommon::channel_label(channel),
        "status": "unknown",
        "connected": false,
        "configured": false,
        "verified": false,
        "test_passed": false,
        "builtin": channel == ChannelKind::InApp,
        "builtin_status": Value::Null,
        "detail": "Channel status could not be read.",
        "connected_providers": Value::Null,
        "active_connections": Value::Null,
        "pending_connections": Value::Null,
        "needs_attention": Value::Null,
        "unverified_connections": Value::Null,
        "total_connections": Value::Null,
        "enabled_route_count": Value::Null,
        "fallback_count": Value::Null,
        "default_connection_id": Value::Null,
        "default_connection_name": Value::Null,
        "default_provider": Value::Null,
        "default_provider_key": Value::Null,
        "default_provider_name": Value::Null,
        "default_credential_source": Value::Null,
        "default_is_environment": false,
        "default_last_test_status": Value::Null,
        "default_last_tested_at": Value::Null,
        "default_health_status": Value::Null,
        "logo_key": Value::Null,
        "webhook_bridge": Value::Null,
    })
}

/// Strip setup/config field metadata (which includes secret field names) before
/// embedding a provider manifest into console props.
pub(super) fn sanitized_manifest_json(manifest: &ProviderManifest) -> Value {
    let mut value = chcommon::manifest_json(manifest);
    if let Some(obj) = value.as_object_mut() {
        obj.remove("setup_fields");
        obj.remove("config_schema");
    }
    value
}

fn nav_channel_row(row: &ChannelSummary, registry: Option<&ProviderRegistry>) -> Value {
    let mut value = summary_channel_json(row, registry);
    let default_name = value
        .get("default_provider")
        .and_then(|p| p.get("name"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let logo_key = value
        .get("default_provider")
        .and_then(|p| p.get("logo"))
        .and_then(|l| l.get("key"))
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(obj) = value.as_object_mut() {
        obj.insert("key".into(), json!(row.channel.as_str()));
        obj.insert(
            "default_provider_key".into(),
            json!(row.default_provider_key),
        );
        obj.insert("default_provider_name".into(), json!(default_name));
        obj.insert("logo_key".into(), json!(logo_key));
    }
    value
}

/// Shell navigation metadata: real actionable counts, persisted channel
/// statuses, webhook destinations, and worker readiness kept separate from
/// provider configuration. Unknown reads stay null so the shell hides badges.
pub(super) async fn nav_json(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let Ok(svc) = state.get().await else {
        return Ok(Response::new(Json(json!({"error": "service_unavailable"}))).with_status(503));
    };
    if dash_session(&request, &svc, &state).await.is_none() {
        return Ok(Response::new(Json(json!({"error": "unauthorized"}))).with_status(401));
    }
    let delivery_actionable =
        dashstore::status_counts(&svc.pool, dashstore::StatusCountKind::Outbound)
            .await
            .ok()
            .map(|counts| {
                counts.get("failed").copied().unwrap_or(0)
                    + counts.get("dead").copied().unwrap_or(0)
                    + counts.get("cancelled").copied().unwrap_or(0)
            });
    let imports_actionable = dashstore::imports_attention_count(&svc.pool).await.ok();
    let destinations = dstore::list_destinations(&svc.pool, None, None, 50)
        .await
        .ok()
        .map(|rows| {
            rows.iter()
                .map(|d| {
                    json!({
                        "destination_id": d.destination_id.to_string(),
                        "name": d.name,
                        "status": d.status,
                        "endpoint": safe_endpoint(&d.endpoint_url),
                    })
                })
                .collect::<Vec<_>>()
        });
    let summary_result = cstore::channel_summary(&svc.pool).await;
    let summary = match summary_result {
        Ok(report) => Some(report),
        Err(error) => {
            tracing::warn!(%error, "console nav channel summary read failed");
            None
        }
    };
    let registry = if summary.is_some() {
        open_engage_engine::channels::build_registry(&svc.pool)
            .await
            .map_err(|error| tracing::warn!(%error, "console nav registry build failed"))
            .ok()
    } else {
        None
    };
    let (channels, summary_counts) = match &summary {
        Some(report) => (
            report
                .channels
                .iter()
                .map(|row| nav_channel_row(row, registry.as_ref()))
                .collect::<Vec<_>>(),
            summary_counts_json(report),
        ),
        None => (
            ChannelKind::ALL
                .iter()
                .map(|channel| unknown_channel_json(*channel))
                .collect::<Vec<_>>(),
            empty_summary_counts_json(),
        ),
    };
    let readiness = super::ops::readiness(&state).await.snapshot();
    Ok(Response::new(Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "counts": {
            "delivery_actionable": delivery_actionable,
            "imports_actionable": imports_actionable,
        },
        "worker": readiness.get("status").cloned().unwrap_or(Value::Null),
        "worker_checks": readiness.get("checks").cloned().unwrap_or(Value::Null),
        "summary": summary_counts,
        "channels": channels,
        "destinations": destinations,
    }))))
}

/// Display-only endpoint text: strips userinfo, query strings and fragments.
pub(super) fn safe_endpoint(raw: &str) -> String {
    let without_scheme = raw.split_once("://").map(|(_, rest)| rest).unwrap_or(raw);
    let without_tail = without_scheme.split(['?', '#']).next().unwrap_or_default();
    let without_userinfo = without_tail
        .rsplit_once('@')
        .map(|(_, rest)| rest)
        .unwrap_or(without_tail);
    without_userinfo.chars().take(200).collect()
}

pub fn register(route: &mut Router) {
    route.get("/console/login", login_page);
    route.get("/invite/accept", invite_accept_page);
    route.get("/", overview);
    route.get("/profiles", profiles_index);
    route.get("/profiles/{user_id}", profile_detail);
    route.get("/segments", segments_index);
    route.get("/segments/new", segment_builder_new);
    route.get("/segments/{segment_id}", segment_detail);
    route.get("/segments/{segment_id}/edit", segment_builder_edit);
    route.get("/journeys", journeys_index);
    route.get("/journeys/{journey_id}", journey_detail);
    route.get("/sends", sends_index);
    route.get("/delivery-logs", delivery_logs_index);
    route.get("/destinations", destinations_index);
    route.get("/channels", channel_pages::channels_index);
    route.get(
        "/channels/{channel}/setup",
        channel_pages::channel_setup_index,
    );
    route.get("/integrations", integrations_index);
    route.get("/integrations/setup", connectors::connector_setup_index);
    route.get("/integrations/sync-runs", connectors::connector_runs_index);
    route.get("/privacy", privacy_index);
    route.get("/imports", imports_index);
    route.get("/imports/{import_id}", import_detail);
    route.get("/usage", usage_index);
    route.get("/audit", audit_index);
    // Spec 05 §4.1 canonical /console/* paths (the short paths above remain
    // as aliases for links already in the layout).
    route.get("/console/overview", overview);
    route.get("/console/profiles", profiles_index);
    route.get("/console/profiles/{user_id}", profile_detail);
    route.get("/console/profiles/{user_id}/inspector", profile_inspector);
    route.get("/console/segments", segments_index);
    route.get("/console/segments/new", segment_builder_new);
    route.get("/console/segments/{segment_id}", segment_detail);
    route.get("/console/segments/{segment_id}/edit", segment_builder_edit);
    route.get("/console/journeys", journeys_index);
    route.get("/console/journeys/{journey_id}", journey_detail);
    route.get("/console/sends", sends_index);
    route.get("/console/delivery-logs", delivery_logs_index);
    route.get("/console/destinations", destinations_index);
    route.get("/console/channels", channel_pages::channels_index);
    route.get(
        "/console/channels/{channel}/setup",
        channel_pages::channel_setup_index,
    );
    route.get("/console/integrations", integrations_index);
    route.get(
        "/console/integrations/setup",
        connectors::connector_setup_index,
    );
    route.get(
        "/console/integrations/sync-runs",
        connectors::connector_runs_index,
    );
    route.get("/console/privacy", privacy_index);
    route.get("/console/imports", imports_index);
    route.get("/console/imports/{import_id}", import_detail);
    route.get("/console/settings", usage_index);
    route.get("/console/settings/audit", audit_index);
    route.get("/console/nav", nav_json);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_preview_uses_allowlist_and_masks_identifiers() {
        let payload = json!({
            "event_id": "evt_1",
            "type": "message.sent",
            "subject_id": "usr_0123456789abcdef0123456789abcdef",
            "data": {
                "user_id": "usr_abcdef0123456789abcdef01234567",
                "email": "person@example.com",
                "authorization": "Bearer secret",
                "nested": {"token": "abc"}
            },
            "credentials": {"password": "hunter2"},
            "webhook_url": "https://user:pass@example.test/hook?token=secret"
        });
        let preview = redacted_request_preview(&payload);
        assert_eq!(preview["available"], true);
        let fields = &preview["fields"];
        assert_eq!(fields["subject_id"], "usr_0123…");
        assert_eq!(fields["data"]["user_id"], "usr_abcd…");
        assert!(fields["data"].get("email").is_none());
        assert!(fields["data"].get("authorization").is_none());
        assert!(fields["data"].get("nested").is_none());
        assert!(fields.get("credentials").is_none());
        assert!(fields.get("webhook_url").is_none());
        let text = preview.to_string();
        assert!(!text.contains("person@example.com"));
        assert!(!text.contains("secret"));
        assert!(!text.contains("hunter2"));
    }

    #[test]
    fn safe_endpoint_omits_userinfo_query_and_fragment() {
        assert_eq!(
            safe_endpoint("https://user:pass@hooks.example.test/events?token=abc#frag"),
            "hooks.example.test/events"
        );
        assert_eq!(
            safe_endpoint("http://127.0.0.1:8080/hook?x=1"),
            "127.0.0.1:8080/hook"
        );
    }
}

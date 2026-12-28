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
use open_engage_domain::Scope;
use open_engage_engine::delivery as deng;
use open_engage_engine::identity::{self, IdentityError, IdentityKeys};
use open_engage_engine::import_engine::{error_json, job_json};
use open_engage_engine::journeys as jeng;
use open_engage_engine::security as sec;
use open_engage_engine::segments as seng;
use open_engage_storage::delivery as dstore;
use open_engage_storage::identity as idstore;
use open_engage_storage::imports as istore;
use open_engage_storage::ingestion as gdb;
use open_engage_storage::journeys as jstore;
use open_engage_storage::security as secstore;
use open_engage_storage::segments as sstore;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::http::auth::authorize;
use crate::http::handlers::privacy::erasure_json;
use crate::http::handlers::profiles::valid_user_id;
use crate::services::{Services, services};

#[derive(Deserialize)]
struct UserIdPath {
    user_id: String,
}

#[derive(Deserialize)]
struct SegmentPath {
    segment_id: Uuid,
}

#[derive(Deserialize)]
struct JourneyPath {
    journey_id: Uuid,
}

#[derive(Deserialize)]
struct ImportPath {
    import_id: String,
}

struct DashSession {
    user_id: Option<String>,
    email: Option<String>,
    role: Option<String>,
    scopes: Vec<String>,
    csrf: Option<String>,
    can_unmask: bool,
}

fn session_json(s: &DashSession) -> Value {
    json!({
        "user_id": s.user_id,
        "email": s.email,
        "role": s.role,
        "scopes": s.scopes,
        "csrf": s.csrf,
        "can_unmask": s.can_unmask,
    })
}

fn session_cookie(request: &Request) -> Option<String> {
    if let Some(v) = request.cookie("oe_session")
        && !v.trim().is_empty()
    {
        return Some(v.trim().to_string());
    }
    let raw = request.header("cookie")?;
    for part in raw.split(';') {
        if let Some(v) = part.trim().strip_prefix("oe_session=") {
            return Some(v.to_string());
        }
    }
    None
}

/// Console session first (oe_session cookie + active user + current role,
/// mirroring admin::console_session); fall back to a read-scoped API key.
async fn dash_session(request: &Request, svc: &Services) -> Option<DashSession> {
    if let Some(cookie) = session_cookie(request)
        && let Some(sess) = sec::verify_session(&svc.config, &cookie)
        && let Ok(Some((email, status))) = secstore::find_user_by_id(&svc.pool, sess.user_id).await
        && status == "active"
    {
        let role = secstore::user_role(&svc.pool, sess.user_id)
            .await
            .ok()
            .flatten();
        let can_unmask = matches!(role.as_deref(), Some("owner") | Some("admin"));
        return Some(DashSession {
            user_id: Some(sess.user_id.to_string()),
            email: Some(email),
            role,
            scopes: Vec::new(),
            csrf: Some(sess.csrf),
            can_unmask,
        });
    }
    if let Ok(principal) = authorize(request, Scope::Read).await {
        let can_unmask = principal.scopes.contains(&Scope::Admin);
        return Some(DashSession {
            user_id: None,
            email: None,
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

async fn gate(request: &Request, svc: &Services) -> laravel::Result<DashSession> {
    dash_session(request, svc)
        .await
        .ok_or_else(|| laravel::abort_with(401, "unauthorized"))
}

async fn svc_or_500() -> laravel::Result<&'static Services> {
    services().await.map_err(|_| laravel::abort(500))
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| -> Option<u8> {
                    match b {
                        b'0'..=b'9' => Some(b - b'0'),
                        b'a'..=b'f' => Some(b - b'a' + 10),
                        b'A'..=b'F' => Some(b - b'A' + 10),
                        _ => None,
                    }
                };
                match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi << 4) | lo);
                        i += 3;
                    }
                    _ => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_map(request: &Request) -> HashMap<String, String> {
    let mut query = HashMap::new();
    for pair in request.uri().query().unwrap_or("").split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(percent_decode(key), percent_decode(value));
    }
    query
}

fn parse_limit(query: &HashMap<String, String>) -> i64 {
    query
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(50)
        .clamp(1, 200)
}

/// Offset cursors for offset-based lists (segments, journeys, members,
/// consents, profile events): the decimal offset as an opaque string.
fn parse_offset(query: &HashMap<String, String>) -> i64 {
    query
        .get("cursor")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0)
        .max(0)
}

fn next_offset_cursor(offset: i64, limit: i64, has_more: bool) -> Value {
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

fn signed_after(
    svc: &Services,
    query: &HashMap<String, String>,
) -> Option<(DateTime<Utc>, String)> {
    query
        .get("cursor")
        .and_then(|c| deng::decode_cursor(&svc.config.master_key, c))
}

fn fmt_ts(d: DateTime<Utc>) -> String {
    d.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn fmt_opt(d: &Option<DateTime<Utc>>) -> Option<String> {
    d.map(fmt_ts)
}

fn fail(component: &str, session: &DashSession, status: u16, code: &str, detail: &str) -> Page {
    inertia::render(
        component,
        props! {
            "error" => json!({"status": status, "code": code, "detail": detail}),
            "session" => session_json(session),
        },
    )
    .with_status(status)
}

async fn count_table(svc: &Services, sql: &'static str) -> i64 {
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(&svc.pool)
        .await
        .unwrap_or(0)
}

async fn usage_value(svc: &Services) -> laravel::Result<Value> {
    let rows = secstore::usage_summary(&svc.pool)
        .await
        .map_err(|_| laravel::abort(500))?;
    let profiles_total = secstore::count_profiles(&svc.pool)
        .await
        .map_err(|_| laravel::abort(500))?;
    let events_total = secstore::count_events(&svc.pool)
        .await
        .map_err(|_| laravel::abort(500))?;
    let counters: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "counter_key": r.counter_key,
                "bucket_kind": r.bucket_kind,
                "bucket_start": fmt_ts(r.bucket_start),
                "used": r.used,
            })
        })
        .collect();
    Ok(json!({
        "counters": counters,
        "profiles_total": profiles_total,
        "events_total": events_total,
    }))
}

fn limits_value() -> Value {
    serde_json::from_str::<Value>(open_engage_contracts::LIMITS_JSON).unwrap_or(Value::Null)
}

fn ledger_json(l: &dstore::LedgerRecord) -> Value {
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

fn destination_json(svc: &Services, d: &dstore::DestinationRecord) -> Value {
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

fn outbound_json(o: &dstore::OutboundRecord) -> Value {
    json!({
        "webhook_event_id": o.webhook_event_id.to_string(),
        "delivery_id": o.webhook_event_id.to_string(),
        "destination_id": o.destination_id.to_string(),
        "event_type": o.event_type,
        "subject_id": o.subject_id,
        "dedupe_key": o.dedupe_key,
        "status": o.status,
        "attempts": o.attempts,
        "due_at": fmt_ts(o.due_at),
        "last_status_code": o.last_status_code,
        "last_error": o.last_error,
        "delivered_at": fmt_opt(&o.delivered_at),
        "dead_lettered_at": fmt_opt(&o.dead_lettered_at),
        "replay_of": o.replay_of.map(|u| u.to_string()),
        "created_at": fmt_ts(o.created_at),
        "updated_at": fmt_ts(o.updated_at),
        "payload": o.payload,
    })
}

fn audit_json(row: &secstore::AuditRow) -> Value {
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

async fn identity_keys(svc: &Services) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: svc.config.pii_hash_key.clone(),
        master_key: svc.config.master_key.clone(),
        kdl: sec::kdl_pool(&svc.pool, &svc.config)
            .await
            .unwrap_or_else(|_| svc.pool.clone()),
    }
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

async fn overview(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let usage = usage_value(svc).await?;
    let db_ok = open_engage_storage::ping(&svc.pool).await.is_ok();
    let migrated = open_engage_storage::migrated(&svc.pool)
        .await
        .unwrap_or(false);
    let health = json!({
        "status": if db_ok && migrated { "ready" } else { "not_ready" },
        "checks": {
            "postgres": if db_ok { "ok" } else { "error" },
            "migrations": if migrated { "ok" } else { "error" },
            "worker": "ok",
        },
    });
    let segments_total = count_table(
        svc,
        "SELECT count(*) FROM segments.segment_defs WHERE status <> 'deleted'",
    )
    .await;
    let journeys_total = count_table(svc, "SELECT count(*) FROM journeys.journey_defs").await;
    let destinations_total = count_table(svc, "SELECT count(*) FROM delivery.destinations").await;
    let audit_rows = secstore::list_audit(
        &svc.pool,
        &secstore::AuditFilter {
            event_type: None,
            actor_type: None,
            subject_type: None,
            subject_id: None,
            from: None,
            to: None,
            before_seq: None,
            limit: 10,
        },
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    Ok(inertia::render(
        "Dashboard/Overview",
        props! {
            "health" => health,
            "usage" => usage,
            "counts" => json!({
                "segments": segments_total,
                "journeys": journeys_total,
                "destinations": destinations_total,
            }),
            "audit" => json!({
                "data": audit_rows.iter().map(audit_json).collect::<Vec<_>>(),
                "next_cursor": Value::Null,
            }),
            "limits" => limits_value(),
            "session" => session_json(&session),
        },
    ))
}

async fn profiles_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    Ok(inertia::render(
        "Dashboard/Profiles",
        props! { "session" => session_json(&session) },
    ))
}

async fn profile_detail(
    Params(params): Params<UserIdPath>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/ProfileDetail";
    if !valid_user_id(&params.user_id) {
        return Ok(fail(
            component,
            &session,
            422,
            "invalid_payload",
            "user_id must match ^usr_[0-9a-f]{32}$",
        ));
    }
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let include_pii =
        query.get("include_pii").map(String::as_str) == Some("true") && session.can_unmask;
    let actor = match &session.user_id {
        Some(u) => format!("user:{u}"),
        None => "console:api_key".to_string(),
    };
    let view = match identity::get_profile_view(
        &svc.pool,
        &identity_keys(svc).await,
        &params.user_id,
        include_pii,
        Some(&actor),
    )
    .await
    {
        Ok(v) => v,
        Err(IdentityError::ProfileNotFound) => {
            return Ok(fail(
                component,
                &session,
                404,
                "profile_not_found",
                "profile not found",
            ));
        }
        Err(IdentityError::UserErased) => {
            return Ok(inertia::render(
                component,
                props! {
                    "profile" => Value::Null,
                    "erased" => true,
                    "user_id" => params.user_id.clone(),
                    "events" => json!({"data": [], "next_cursor": Value::Null}),
                    "consents" => json!({"data": [], "next_cursor": Value::Null}),
                    "sends" => json!({"data": [], "next_cursor": Value::Null}),
                    "include_pii" => false,
                    "session" => session_json(&session),
                },
            )
            .with_status(410));
        }
        Err(_) => return Err(laravel::abort(500)),
    };
    let profile = json!({
        "user_id": view.user_id,
        "anonymous_id": view.anonymous_id,
        "identifiers": view.identifiers.iter().map(|i| json!({
            "type": i.type_,
            "value": i.value,
            "created_at": fmt_ts(i.created_at),
        })).collect::<Vec<_>>(),
        "attributes": view.attributes,
        "status": view.status,
        "merged_into": view.merged_into,
        "erased_at": fmt_opt(&view.erased_at),
        "first_seen_at": fmt_ts(view.first_seen_at),
        "last_seen_at": fmt_ts(view.last_seen_at),
        "created_at": fmt_ts(view.created_at),
        "updated_at": fmt_ts(view.updated_at),
        "event_count": view.event_count,
        "suppressed": view.suppressed,
        "suppression_reasons": view.suppression_reasons,
        "pii_unmasked": view.pii_unmasked,
    });

    // Events (offset-sliced over the storage cursor API).
    let mut conn = svc.pool.acquire().await.map_err(|_| laravel::abort(500))?;
    let group = idstore::merge_group(&mut conn, &params.user_id)
        .await
        .map_err(|_| laravel::abort(500))?;
    let type_filter = query.get("type").cloned();
    let from = query
        .get("from")
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));
    let to = query
        .get("to")
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));
    let fetch = offset + limit + 1;
    let event_rows = gdb::list_profile_events(
        &mut conn,
        &group,
        type_filter.as_deref(),
        from,
        to,
        None,
        fetch,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let (event_rows, events_more) = page_slice(event_rows, offset, limit);
    let events = json!({
        "data": event_rows.iter().map(|e| json!({
            "event_id": e.event_id.to_string(),
            "user_id": e.user_id,
            "type": e.type_,
            "occurred_at": fmt_ts(e.occurred_at),
            "received_at": fmt_ts(e.received_at),
            "properties": e.properties,
            "message_id": e.message_id,
            "anonymous_id": e.anonymous_id,
            "source": e.source,
        })).collect::<Vec<_>>(),
        "next_cursor": next_offset_cursor(offset, limit, events_more),
    });

    // Consents.
    let history = query.get("history").map(String::as_str) == Some("true");
    let consent_rows =
        identity::list_consents_api(&svc.pool, &params.user_id, history, offset + limit + 1, 0)
            .await
            .unwrap_or_default();
    let (consent_rows, consents_more) = page_slice(consent_rows, offset, limit);
    let consents = json!({
        "data": consent_rows.iter().map(|r| json!({
            "consent_id": r.consent_id.to_string(),
            "user_id": r.user_id,
            "channel": r.channel,
            "purpose": r.purpose,
            "status": r.status,
            "source": r.source,
            "occurred_at": fmt_ts(r.occurred_at),
            "recorded_at": fmt_ts(r.recorded_at),
        })).collect::<Vec<_>>(),
        "next_cursor": next_offset_cursor(offset, limit, consents_more),
        "history": history,
    });

    // Sends for this profile (signed cursor, first page of the shared query).
    let send_rows = dstore::list_ledger(
        &svc.pool,
        Some(&params.user_id),
        None,
        None,
        None,
        None,
        None,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let sends_more = send_rows.len() as i64 > limit;
    let send_rows: Vec<&dstore::LedgerRecord> = send_rows.iter().take(limit as usize).collect();
    let sends_next = if sends_more {
        send_rows
            .last()
            .map(|l| deng::encode_cursor(&svc.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    let sends = json!({
        "data": send_rows.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
        "next_cursor": sends_next,
    });

    Ok(inertia::render(
        component,
        props! {
            "profile" => profile,
            "erased" => false,
            "events" => events,
            "consents" => consents,
            "sends" => sends,
            "include_pii" => include_pii,
            "session" => session_json(&session),
        },
    ))
}

async fn segments_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let kind = query
        .get("kind")
        .filter(|k| *k == "dynamic" || *k == "static");
    let q = query.get("q").cloned();
    let mut rows = sstore::list_segments(
        &svc.pool,
        kind.map(String::as_str),
        q.as_deref(),
        offset,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    Ok(inertia::render(
        "Dashboard/Segments",
        props! {
            "segments" => json!({
                "data": rows.iter().map(seng::segment_to_json).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, has_more),
            }),
            "filters" => json!({"kind": kind, "q": q}),
            "session" => session_json(&session),
        },
    ))
}

async fn segment_detail(
    Params(params): Params<SegmentPath>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/SegmentDetail";
    let seg = match sstore::get_segment(&svc.pool, params.segment_id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(s) => s,
        None => {
            return Ok(fail(
                component,
                &session,
                404,
                "segment_not_found",
                &format!("No segment with segment_id '{}' exists.", params.segment_id),
            ));
        }
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let mut members = sstore::list_members(&svc.pool, params.segment_id, offset, limit + 1, false)
        .await
        .map_err(|_| laravel::abort(500))?;
    let members_more = members.len() as i64 > limit;
    if members_more {
        members.truncate(limit as usize);
    }
    let sample_rows = sstore::list_members(&svc.pool, params.segment_id, 0, 10, true)
        .await
        .map_err(|_| laravel::abort(500))?;
    let count = sstore::count_members(&svc.pool, params.segment_id)
        .await
        .map_err(|_| laravel::abort(500))?;
    Ok(inertia::render(
        component,
        props! {
            "segment" => seng::segment_to_json(&seg),
            "members" => json!({
                "data": members.iter().map(|m| json!({
                    "segment_id": m.segment_id,
                    "user_id": m.user_id,
                    "rule_version": m.rule_version,
                    "source": m.source,
                    "matched_at": seng::rfc3339(m.matched_at),
                    "evaluated_at": seng::rfc3339(m.evaluated_at),
                })).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, members_more),
            }),
            "preview" => json!({
                "segment_id": params.segment_id,
                "rule_version": seg.rule_version,
                "mode": seg.mode,
                "evaluated_at": seg.evaluated_at.map(seng::rfc3339),
                "reconciled_at": seg.reconciled_at.map(seng::rfc3339),
                "freshness_slo": format!("{}s", seg.freshness_slo_secs),
                "count": count,
                "count_exact": seg.member_count_exact,
                "estimate": false,
                "job_id": Value::Null,
                "sample": sample_rows.iter().map(|m| json!({
                    "user_id": m.user_id,
                    "attributes": m.attributes.clone().unwrap_or_else(|| json!({})),
                    "matched_at": seng::rfc3339(m.matched_at),
                })).collect::<Vec<_>>(),
            }),
            "session" => session_json(&session),
        },
    ))
}

async fn journeys_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let status = query
        .get("status")
        .filter(|s| matches!(s.as_str(), "draft" | "active" | "paused" | "archived"));
    let mut rows = jstore::list_journeys(&svc.pool, status.map(String::as_str), offset, limit + 1)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    Ok(inertia::render(
        "Dashboard/Journeys",
        props! {
            "journeys" => json!({
                "data": rows.iter().map(jeng::journey_to_json).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, has_more),
            }),
            "filters" => json!({"status": status}),
            "session" => session_json(&session),
        },
    ))
}

async fn journey_detail(
    Params(params): Params<JourneyPath>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/JourneyDetail";
    let journey = match jstore::get_journey(&svc.pool, params.journey_id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(j) => j,
        None => {
            return Ok(fail(
                component,
                &session,
                404,
                "journey_not_found",
                &format!("No journey with journey_id '{}' exists.", params.journey_id),
            ));
        }
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let status = query.get("status").cloned();
    let user_id = query.get("user_id").cloned();
    let mut runs = jstore::list_runs(
        &svc.pool,
        params.journey_id,
        status.as_deref(),
        user_id.as_deref(),
        offset,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let has_more = runs.len() as i64 > limit;
    if has_more {
        runs.truncate(limit as usize);
    }
    Ok(inertia::render(
        component,
        props! {
            "journey" => jeng::journey_to_json(&journey),
            "runs" => json!({
                "data": runs.iter().map(jeng::run_to_json).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, has_more),
            }),
            "filters" => json!({"status": status, "user_id": user_id}),
            "session" => session_json(&session),
        },
    ))
}

async fn sends_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let user_id = query.get("user_id").cloned();
    let status = query.get("status").cloned();
    let channel = query.get("channel").cloned();
    let journey_id = query
        .get("journey_id")
        .and_then(|v| Uuid::parse_str(v).ok());
    let run_id = query.get("run_id").and_then(|v| Uuid::parse_str(v).ok());
    let after = signed_after(svc, &query);
    let rows = dstore::list_ledger(
        &svc.pool,
        user_id.as_deref(),
        status.as_deref(),
        channel.as_deref(),
        journey_id,
        run_id,
        after,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&dstore::LedgerRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last()
            .map(|l| deng::encode_cursor(&svc.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    Ok(inertia::render(
        "Dashboard/Sends",
        props! {
            "sends" => json!({
                "data": page.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "filters" => json!({
                "user_id": user_id, "status": status, "channel": channel,
                "journey_id": journey_id, "run_id": run_id,
            }),
            "session" => session_json(&session),
        },
    ))
}

async fn destinations_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let status = query
        .get("status")
        .filter(|s| *s == "active" || *s == "disabled")
        .cloned();
    let after =
        signed_after(svc, &query).and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let rows = dstore::list_destinations(&svc.pool, status.as_deref(), after, limit + 1)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&dstore::DestinationRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|d| {
            deng::encode_cursor(
                &svc.config.master_key,
                d.created_at,
                &d.destination_id.to_string(),
            )
        })
    } else {
        None
    };
    let mut deliveries: Map<String, Value> = Map::new();
    for d in &page {
        let outs = dstore::list_outbound(&svc.pool, d.destination_id, None, None, None, 5)
            .await
            .unwrap_or_default();
        deliveries.insert(
            d.destination_id.to_string(),
            json!(outs.iter().map(outbound_json).collect::<Vec<_>>()),
        );
    }
    Ok(inertia::render(
        "Dashboard/Destinations",
        props! {
            "destinations" => json!({
                "data": page.iter().map(|d| destination_json(svc, d)).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "deliveries_by_destination" => Value::Object(deliveries),
            "filters" => json!({"status": status}),
            "session" => session_json(&session),
        },
    ))
}

async fn privacy_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let rows = secstore::list_requests(&svc.pool, limit)
        .await
        .map_err(|_| laravel::abort(500))?;
    Ok(inertia::render(
        "Dashboard/Privacy",
        props! {
            "erasures" => json!({
                "data": rows.iter().map(|(r, s)| erasure_json(r, s)).collect::<Vec<_>>(),
                "next_cursor": Value::Null,
            }),
            "session" => session_json(&session),
        },
    ))
}

async fn imports_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let cursor =
        signed_after(svc, &query).and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let state = query.get("state").cloned();
    let dry_run = query.get("dry_run").and_then(|v| v.parse::<bool>().ok());
    let source_type = query.get("source_type").cloned();
    let provider = query.get("provider").cloned();
    let filter = istore::JobFilter {
        state: state.clone(),
        dry_run,
        source_type: source_type.clone(),
        provider: provider.clone(),
        cursor,
        limit: limit + 1,
    };
    let mut rows = istore::list_jobs(&svc.pool, &filter)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let next_cursor = if has_more {
        rows.truncate(limit as usize);
        rows.last().map(|j| {
            deng::encode_cursor(
                &svc.config.master_key,
                j.created_at,
                &j.import_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(inertia::render(
        "Dashboard/Imports",
        props! {
            "imports" => json!({
                "data": rows.iter().map(|j| job_json(j, None)).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "filters" => json!({
                "state": state, "dry_run": dry_run,
                "source_type": source_type, "provider": provider,
            }),
            "session" => session_json(&session),
        },
    ))
}

async fn import_detail(
    Params(params): Params<ImportPath>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/ImportDetail";
    let id = match Uuid::parse_str(&params.import_id) {
        Ok(u) => u,
        Err(_) => {
            return Ok(fail(
                component,
                &session,
                404,
                "import_not_found",
                "import not found",
            ));
        }
    };
    let job = match istore::get_job(&svc.pool, id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(j) => j,
        None => {
            return Ok(fail(
                component,
                &session,
                404,
                "import_not_found",
                "import not found",
            ));
        }
    };
    let files = istore::get_files(&svc.pool, id)
        .await
        .map_err(|_| laravel::abort(500))?;
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let cursor =
        signed_after(svc, &query).and_then(|(ts, raw)| raw.parse::<Uuid>().ok().map(|u| (ts, u)));
    let mut errors = istore::list_errors(&svc.pool, id, None, None, None, None, cursor, limit + 1)
        .await
        .unwrap_or_default();
    let errors_more = errors.len() as i64 > limit;
    if errors_more {
        errors.truncate(limit as usize);
    }
    let errors_next = if errors_more {
        errors.last().map(|e| {
            deng::encode_cursor(
                &svc.config.master_key,
                e.created_at,
                &e.error_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(inertia::render(
        component,
        props! {
            "import" => job_json(&job, Some(&files)),
            "report" => job.report.clone().unwrap_or(Value::Null),
            "errors" => json!({
                "data": errors.iter().map(error_json).collect::<Vec<_>>(),
                "next_cursor": errors_next,
            }),
            "session" => session_json(&session),
        },
    ))
}

async fn usage_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let usage = usage_value(svc).await?;
    Ok(inertia::render(
        "Dashboard/Usage",
        props! {
            "usage" => usage,
            "limits" => limits_value(),
            "session" => session_json(&session),
        },
    ))
}

async fn audit_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let before_seq = query.get("cursor").and_then(|v| v.parse::<i64>().ok());
    let parse_ts = |name: &str| {
        query
            .get(name)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&Utc))
    };
    let filter = secstore::AuditFilter {
        event_type: query.get("event_type").cloned(),
        actor_type: query.get("actor_type").cloned(),
        subject_type: query.get("subject_type").cloned(),
        subject_id: query.get("subject_id").cloned(),
        from: parse_ts("from"),
        to: parse_ts("to"),
        before_seq,
        limit: limit + 1,
    };
    let mut rows = secstore::list_audit(&svc.pool, &filter)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let next_cursor = if has_more {
        rows.truncate(limit as usize);
        rows.last().map(|r| r.seq.to_string())
    } else {
        None
    };
    Ok(inertia::render(
        "Dashboard/Audit",
        props! {
            "audit" => json!({
                "data": rows.iter().map(audit_json).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "filters" => json!({
                "event_type": filter.event_type,
                "actor_type": filter.actor_type,
                "subject_type": filter.subject_type,
                "subject_id": filter.subject_id,
                "from": query.get("from"),
                "to": query.get("to"),
            }),
            "session" => session_json(&session),
        },
    ))
}

async fn login_page() -> laravel::Result<Page> {
    Ok(inertia::render("Login", props! {}))
}

pub fn register(route: &mut Router) {
    route.get("/console/login", login_page);
    route.get("/", overview);
    route.get("/profiles", profiles_index);
    route.get("/profiles/{user_id}", profile_detail);
    route.get("/segments", segments_index);
    route.get("/segments/{segment_id}", segment_detail);
    route.get("/journeys", journeys_index);
    route.get("/journeys/{journey_id}", journey_detail);
    route.get("/sends", sends_index);
    route.get("/destinations", destinations_index);
    route.get("/privacy", privacy_index);
    route.get("/imports", imports_index);
    route.get("/imports/{import_id}", import_detail);
    route.get("/usage", usage_index);
    route.get("/audit", audit_index);
}

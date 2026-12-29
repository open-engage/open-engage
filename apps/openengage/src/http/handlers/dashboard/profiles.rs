use super::*;
use chrono::{DateTime, Utc};
use laravel::inertia::{self, props};
use open_engage_engine::delivery as deng;
use open_engage_engine::identity::{self, IdentityError};
use open_engage_storage::dashboard as dashstore;
use open_engage_storage::delivery as dstore;
use open_engage_storage::identity as idstore;
use open_engage_storage::ingestion as gdb;
use serde_json::{Value, json};

const COMPONENT_PROFILES: &str = "Dashboard/Profiles";

/// Parse one profile-timeline RFC 3339 filter. Absent/empty is None;
/// malformed values are a 422 error rather than silently dropping the filter.
fn timeline_ts_filter(
    query: &HashMap<String, String>,
    name: &str,
) -> Result<Option<DateTime<Utc>>, String> {
    match query.get(name) {
        None => Ok(None),
        Some(raw) if raw.trim().is_empty() => Ok(None),
        Some(raw) => DateTime::parse_from_rfc3339(raw.trim())
            .map(|d| Some(d.with_timezone(&Utc)))
            .map_err(|_| format!("{name} must be an RFC 3339 date/time.")),
    }
}

fn valid_purpose(raw: &str) -> bool {
    let mut chars = raw.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
        && raw.len() <= 100
        && raw
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn valid_attribute_key(raw: &str) -> bool {
    let parts: Vec<&str> = raw.split('.').collect();
    (1..=4).contains(&parts.len())
        && parts.iter().all(|part| {
            let mut chars = part.chars();
            matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
                && part.len() <= 64
                && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
}

fn parse_attribute_chips(raw: &[String]) -> Result<Vec<(String, String)>, String> {
    let mut chips: Vec<(String, String)> = Vec::new();
    for entry in raw {
        let Some((key, value)) = entry.split_once('=') else {
            return Err("attr must use key=value".to_string());
        };
        let key = key.trim();
        let value = value.trim();
        if !valid_attribute_key(key) || value.is_empty() || value.chars().count() > 256 {
            return Err("attr must use a valid dotted key and a 1-256 character value".to_string());
        }
        // Multi-value chips ("country=FR, DE") match any listed value.
        for part in value.split(',') {
            let part = part.trim();
            if part.is_empty() || part.chars().count() > 256 {
                return Err("attr values must be 1-256 characters each".to_string());
            }
            if !chips.iter().any(|(k, v)| k == key && v == part) {
                chips.push((key.to_string(), part.to_string()));
            }
        }
    }
    if chips.len() > 10 {
        return Err("at most 10 attribute filters are allowed".to_string());
    }
    Ok(chips)
}

fn profile_view_json(view: &identity::ProfileView) -> Value {
    json!({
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
    })
}

pub(super) async fn profiles_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query).min(100);
    let offset = parse_offset(&query);
    let q = query
        .get("q")
        .map(|raw| raw.trim().to_string())
        .filter(|raw| !raw.is_empty());
    let status = match query.get("status").map(String::as_str) {
        None | Some("") => None,
        Some(value @ ("active" | "merged" | "erased")) => Some(value.to_string()),
        Some(_) => {
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                422,
                "invalid_filter",
                "status must be active, merged or erased",
            ));
        }
    };
    let consent_channel = match query.get("consent_channel").map(String::as_str) {
        None | Some("") => None,
        Some(value @ ("email" | "push" | "sms" | "webhook")) => Some(value.to_string()),
        Some(_) => {
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                422,
                "invalid_filter",
                "consent_channel must be email, push, sms or webhook",
            ));
        }
    };
    let consent_preset = match query.get("consent_preset").map(String::as_str) {
        None | Some("") | Some("all") => None,
        Some(value @ ("opted-in" | "email-only" | "suppressed")) => Some(value.to_string()),
        Some(_) => {
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                422,
                "invalid_filter",
                "consent_preset must be opted-in, email-only or suppressed",
            ));
        }
    };
    // Email/phone identifiers are stored as HMAC digests; hash the search text
    // the same way identify() does so contact search works without raw PII.
    let keys = identity_keys(svc).await;
    let mut identifier_values: Vec<String> = Vec::new();
    if let Some(raw_q) = &q {
        if let Ok(normalized) = identity::normalize_email(raw_q) {
            identifier_values.push(hex::encode(identity::pii_hash_bytes(
                &keys,
                "email",
                &normalized,
            )));
        }
        if let Ok(normalized) = identity::normalize_phone(raw_q) {
            identifier_values.push(hex::encode(identity::pii_hash_bytes(
                &keys,
                "phone",
                &normalized,
            )));
        }
    }
    let consent_status = match query.get("consent_status").map(String::as_str) {
        None | Some("") => None,
        Some(value @ ("granted" | "denied" | "revoked")) => Some(value.to_string()),
        Some(_) => {
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                422,
                "invalid_filter",
                "consent_status must be granted, denied or revoked",
            ));
        }
    };
    let consent_purpose = match query.get("consent_purpose").map(String::as_str) {
        None | Some("") => None,
        Some(value) if valid_purpose(value) => Some(value.to_string()),
        Some(_) => {
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                422,
                "invalid_filter",
                "consent_purpose must be lowercase snake_case",
            ));
        }
    };
    let attributes = match parse_attribute_chips(&query_values(&request, "attr")) {
        Ok(chips) => chips,
        Err(detail) => {
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                422,
                "invalid_filter",
                &detail,
            ));
        }
    };
    let page = match dashstore::profiles_index(
        &svc.pool,
        &dashstore::ProfileFilter {
            q: q.clone(),
            status: status.clone(),
            consent_channel: consent_channel.clone(),
            consent_purpose: consent_purpose.clone(),
            consent_status: consent_status.clone(),
            attributes: attributes.clone(),
            identifier_values: identifier_values.clone(),
            consent_preset: consent_preset.clone(),
            limit,
            offset,
        },
    )
    .await
    {
        Ok(page) => page,
        Err(error) => {
            tracing::error!(%error, "dashboard profiles read failed");
            return Ok(fail(
                COMPONENT_PROFILES,
                &session,
                500,
                "internal_error",
                "profiles could not be read",
            ));
        }
    };
    let ids: Vec<String> = page.rows.iter().map(|row| row.user_id.clone()).collect();
    let contacts = identity::masked_contacts(&svc.pool, &identity_keys(svc).await, &ids).await;
    let data: Vec<Value> = page
        .rows
        .iter()
        .map(|row| {
            let contact = contacts.get(&row.user_id);
            json!({
                "user_id": row.user_id,
                "status": row.status,
                "attributes": row.attributes,
                "tags": row.tags,
                "contacts": {
                    "email": contact.and_then(|c| c.email.clone()),
                    "phone": contact.and_then(|c| c.phone.clone()),
                },
                "segment_names": row.segment_names,
                "last_event": row.last_event_type.as_ref().map(|ty| json!({
                    "type": ty,
                    "occurred_at": row.last_event_at.map(fmt_ts),
                })),
                "merged_into": row.merged_into,
                "erased_at": fmt_opt(&row.erased_at),
                "first_seen_at": fmt_ts(row.first_seen_at),
                "last_seen_at": fmt_ts(row.last_seen_at),
                "event_count": row.event_count,
                "identifier_types": row.identifier_types,
                "consents": row.consents,
            })
        })
        .collect();
    let page_count = ((page.total + limit - 1) / limit).max(1);
    let mut attributes_grouped: Vec<Value> = Vec::new();
    for (key, value) in &attributes {
        if let Some(existing) = attributes_grouped
            .iter_mut()
            .find(|entry: &&mut Value| entry["key"] == *key)
        {
            let joined = format!(
                "{}, {}",
                existing["value"].as_str().unwrap_or_default(),
                value
            );
            existing["value"] = Value::String(joined);
        } else {
            attributes_grouped.push(json!({"key": key, "value": value}));
        }
    }
    Ok(inertia::render(
        "Dashboard/Profiles",
        props! {
            "profiles" => json!({
                "data": data,
                "total": page.total,
                "next_cursor": next_offset_cursor(offset, limit, page.has_more),
            }),
            "pagination" => json!({
                "offset": offset,
                "limit": limit,
                "total": page.total,
                "page": (offset / limit) + 1,
                "page_count": page_count,
            }),
            "filters" => json!({
                "q": q,
                "status": status,
                "consent_channel": consent_channel,
                "consent_purpose": consent_purpose,
                "consent_status": consent_status,
                "consent_preset": consent_preset,
                "attributes": attributes_grouped,
            }),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn profile_detail(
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
    let type_filter = query
        .get("type")
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    let from = match timeline_ts_filter(&query, "from") {
        Ok(value) => value,
        Err(detail) => return Ok(fail(component, &session, 422, "invalid_filter", &detail)),
    };
    let to = match timeline_ts_filter(&query, "to") {
        Ok(value) => value,
        Err(detail) => return Ok(fail(component, &session, 422, "invalid_filter", &detail)),
    };
    let filters = json!({
        "type": type_filter,
        "from": query.get("from").map(|v| v.trim()).filter(|v| !v.is_empty()),
        "to": query.get("to").map(|v| v.trim()).filter(|v| !v.is_empty()),
    });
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
    // Events are listed for the whole merge group below, so the headline count
    // must use the same scope instead of the single surviving profile row.
    let mut conn = svc.pool.acquire().await.map_err(|_| laravel::abort(500))?;
    let group = idstore::merge_group(&mut conn, &params.user_id)
        .await
        .map_err(|_| laravel::abort(500))?;
    let events_total: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM events.events WHERE user_id = ANY($1::text[])",
    )
    .bind(&group)
    .fetch_one(&mut *conn)
    .await
    .unwrap_or(view.event_count);
    let mut profile = json!({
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
    profile["event_count"] = json!(events_total);

    // Events (offset-sliced over the storage cursor API).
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
            .map_err(|error| {
                tracing::error!(%error, "dashboard profile consents read failed");
                laravel::abort(500)
            })?;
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

    // Sends for this profile (signed cursor over the shared ledger query).
    let sends_after = signed_after(svc, &query);
    let send_rows = dstore::list_ledger(
        &svc.pool,
        Some(&params.user_id),
        None,
        None,
        None,
        None,
        sends_after,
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

    let active_devices =
        open_engage_storage::workflows::count_active_devices(&svc.pool, &params.user_id)
            .await
            .unwrap_or(0);
    Ok(inertia::render(
        component,
        props! {
            "profile" => profile,
            "erased" => false,
            "events" => events,
            "consents" => consents,
            "sends" => sends,
            "filters" => filters,
            "active_devices" => active_devices,
            "include_pii" => include_pii,
            "session" => session_json(&session),
        },
    ))
}

/// JSON endpoint used by the 720px profile inspector sheet. Fetches only the
/// selected profile and its bounded event/consent/send slices.
pub(super) async fn profile_inspector(
    Params(params): Params<UserIdPath>,
    request: Request,
) -> laravel::Result<Response> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => {
            return Ok(Response::new(Json(json!({"error": {"status": 401, "code": "unauthorized", "detail": "Sign in to inspect profiles."}}))).with_status(401));
        }
    };
    let json_error = |status: u16, code: &str, detail: &str| {
        Response::new(Json(
            json!({"error": {"status": status, "code": code, "detail": detail}}),
        ))
        .with_status(status)
    };
    if !valid_user_id(&params.user_id) {
        return Ok(json_error(
            422,
            "invalid_payload",
            "user_id must match ^usr_[0-9a-f]{32}$",
        ));
    }
    let query = query_map(&request);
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
        Ok(view) => view,
        Err(IdentityError::ProfileNotFound) => {
            return Ok(json_error(404, "profile_not_found", "Profile not found."));
        }
        Err(IdentityError::UserErased) => {
            return Ok(Response::new(Json(json!({
                "profile": Value::Null,
                "erased": true,
                "user_id": params.user_id,
                "events": {"data": [], "next_cursor": Value::Null},
                "consents": {"data": [], "next_cursor": Value::Null},
                "sends": {"data": [], "next_cursor": Value::Null},
                "include_pii": false,
            })))
            .with_status(410));
        }
        Err(error) => {
            tracing::error!(%error, "dashboard profile inspector read failed");
            return Ok(json_error(
                500,
                "internal_error",
                "Profile could not be read.",
            ));
        }
    };
    let mut conn = svc.pool.acquire().await.map_err(|_| laravel::abort(500))?;
    let group = idstore::merge_group(&mut conn, &params.user_id)
        .await
        .map_err(|_| laravel::abort(500))?;
    let events_total: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM events.events WHERE user_id = ANY($1::text[])",
    )
    .bind(&group)
    .fetch_one(&mut *conn)
    .await
    .unwrap_or(view.event_count);
    // Keyset cursor: "<occurred_at RFC3339>|<event_id>" of the last shown row.
    let event_cursor = query.get("cursor").and_then(|raw| {
        let (at, id) = raw.split_once('|')?;
        Some((
            chrono::DateTime::parse_from_rfc3339(at)
                .ok()?
                .with_timezone(&Utc),
            uuid::Uuid::parse_str(id).ok()?,
        ))
    });
    let event_rows =
        gdb::list_profile_events(&mut conn, &group, None, None, None, event_cursor, 26)
            .await
            .map_err(|error| {
                tracing::error!(%error, "dashboard profile inspector events failed");
                laravel::abort(500)
            })?;
    let events_more = event_rows.len() > 25;
    let event_rows: Vec<_> = event_rows.into_iter().take(25).collect();
    let events_next_cursor = if events_more {
        event_rows
            .last()
            .map(|e| format!("{}|{}", e.occurred_at.to_rfc3339(), e.event_id))
    } else {
        None
    };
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
        "next_cursor": events_next_cursor,
        "has_more": events_more,
        "total": events_total,
    });
    let consent_rows = identity::list_consents_api(&svc.pool, &params.user_id, false, 51, 0)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard profile inspector consents failed");
            laravel::abort(500)
        })?;
    let consents_more = consent_rows.len() > 50;
    let consent_rows: Vec<_> = consent_rows.into_iter().take(50).collect();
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
        "next_cursor": if consents_more { Value::String("50".to_string()) } else { Value::Null },
        "has_more": consents_more,
        "history": false,
    });
    let send_rows = dstore::list_ledger(
        &svc.pool,
        Some(&params.user_id),
        None,
        None,
        None,
        None,
        None,
        26,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let sends_more = send_rows.len() > 25;
    let send_rows: Vec<_> = send_rows.iter().take(25).collect();
    let sends_next_cursor = if sends_more {
        send_rows
            .last()
            .map(|l| format!("{}|{}", l.created_at.to_rfc3339(), l.message_id))
    } else {
        None
    };
    let sends = json!({
        "data": send_rows.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
        "next_cursor": sends_next_cursor,
        "has_more": sends_more,
    });
    let (orders, ltv) = dashstore::profile_order_stats(&svc.pool, &group)
        .await
        .unwrap_or((0, 0.0));
    let active_devices =
        open_engage_storage::workflows::count_active_devices(&svc.pool, &params.user_id)
            .await
            .unwrap_or(0);
    let mut profile_json = profile_view_json(&view);
    profile_json["event_count"] = json!(events_total);
    Ok(Response::new(Json(json!({
        "profile": profile_json,
        "erased": false,
        "events": events,
        "consents": consents,
        "sends": sends,
        "active_devices": active_devices,
        "orders": orders,
        "ltv": ltv,
        "include_pii": include_pii,
        "session": session_json(&session),
    }))))
}

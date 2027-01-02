use crate::services::ServiceState;
use chrono::Utc;
use open_engage_domain::{ChannelKind, Scope};
use open_engage_engine::delivery as eng;
use open_engage_storage::delivery as store;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::common::{
    authorize_scope, field_err, internal, json_resp, prob, problem_field, query_map, route_param,
    svc_or_internal,
};
use crate::http::handlers::channels::common as chcommon;

use super::*;

fn template_connection_error(code: &str, detail: &str) -> Response {
    problem_field(
        422,
        code,
        "Unprocessable Entity",
        detail,
        "connection_id",
        code,
        detail,
    )
}

// ---------------------------------------------------------------------------
// Templates (01 section 9.3)
// ---------------------------------------------------------------------------

pub(super) async fn create_template(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let value = parse_json_body(request, body_bytes(request), false)?;
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(
        &obj,
        &[
            "name",
            "channel",
            "subject",
            "body",
            "from_email",
            "from_name",
            "reply_to",
            "status",
            "connection_id",
        ],
    ) {
        return Err(p);
    }
    let name = str_field(&obj, "name").unwrap_or("");
    if name.is_empty() || name.chars().count() > 200 {
        return Err(field_err(
            "name",
            "invalid_payload",
            "name must be 1..200 chars",
        ));
    }
    let channel_raw = str_field(&obj, "channel").unwrap_or("");
    let channel = direct_send_channel(channel_raw)?;
    let subject = obj
        .get("subject")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    if channel == ChannelKind::Email {
        match &subject {
            Some(s) if !s.is_empty() && s.chars().count() <= 500 => {}
            _ => {
                return Err(field_err(
                    "subject",
                    "invalid_payload",
                    "email templates require subject 1..500 chars",
                ));
            }
        }
    } else if subject.is_some() {
        return Err(field_err(
            "subject",
            "invalid_payload",
            "only email templates may have a subject",
        ));
    }
    let template_body = str_field(&obj, "body").unwrap_or("");
    if template_body.is_empty() {
        return Err(field_err("body", "invalid_payload", "body is required"));
    }
    if template_body.len() > 512_000 {
        return Err(field_err(
            "body",
            "invalid_template",
            "body exceeds 512000 bytes",
        ));
    }
    if channel == ChannelKind::Sms && template_body.chars().count() > 1600 {
        return Err(field_err(
            "body",
            "invalid_payload",
            "sms body must be <= 1600 chars",
        ));
    }
    let from_email = str_field(&obj, "from_email").map(|s| s.to_string());
    let from_name = str_field(&obj, "from_name").map(|s| s.to_string());
    let reply_to = str_field(&obj, "reply_to").map(|s| s.to_string());
    if channel != ChannelKind::Email
        && (from_email.is_some() || from_name.is_some() || reply_to.is_some())
    {
        return Err(field_err(
            "from_email",
            "invalid_payload",
            "from_* fields are email only",
        ));
    }
    let connection_id = chcommon::parse_uuid_value(obj.get("connection_id"), "connection_id")?;
    let status = str_field(&obj, "status").unwrap_or("active");
    if !["draft", "active", "archived"].contains(&status) {
        return Err(problem_field(
            422,
            "invalid_template",
            "Invalid template",
            "status must be draft, active or archived",
            "status",
            "invalid_template",
            "status must be draft, active or archived",
        ));
    }
    if let Err(message) = eng::validate_template(template_body) {
        return Err(problem_field(
            422,
            "invalid_template",
            "Invalid template",
            &message,
            "body",
            "invalid_template",
            &message,
        ));
    }
    if let Some(s) = &subject
        && let Err(message) = eng::validate_template(s)
    {
        return Err(problem_field(
            422,
            "invalid_template",
            "Invalid template",
            &message,
            "subject",
            "invalid_template",
            &message,
        ));
    }
    let svc = svc_or_internal(state).await?;
    if let Some(conn_id) = connection_id {
        let connection = cstore::get_channel_connection(&svc.pool, conn_id)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "template connection lookup failed");
                internal()
            })?
            .ok_or_else(|| {
                template_connection_error("connection_not_found", "connection not found")
            })?;
        if connection.channel != channel {
            return Err(template_connection_error(
                "connection_channel_mismatch",
                "connection belongs to a different channel",
            ));
        }
        if connection.status == "disabled" || connection.health_status == "unhealthy" {
            return Err(template_connection_error(
                "connection_unhealthy",
                "connection is disabled or unhealthy",
            ));
        }
    }
    let created_by = principal.actor.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let record = store::insert_template(
        &mut *tx,
        name,
        channel.as_str(),
        status,
        subject.as_deref(),
        template_body,
        from_email.as_deref(),
        from_name.as_deref(),
        reply_to.as_deref(),
        &created_by,
    )
    .await
    .map_err(|_| internal())?;
    if let Some(conn_id) = connection_id {
        store::set_template_connection(&mut *tx, record.template_id, conn_id)
            .await
            .map_err(|_| internal())?;
    }
    store::insert_audit(
        &mut tx,
        "template.created",
        "api_key",
        Some(&created_by),
        Some("template"),
        Some(&record.template_id.to_string()),
        &json!({
            "name": record.name,
            "channel": record.channel,
            "connection_id": connection_id.map(|u| u.to_string()),
        }),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(Response::new(Json(template_json(&record, connection_id)))
        .with_status(201)
        .with_header("location", format!("/v1/templates/{}", record.template_id)))
}

pub(super) async fn list_templates(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let query = query_map(request);
    let limit = parse_limit(&query)?;
    let channel = match query.get("channel").filter(|s| !s.is_empty()) {
        Some(raw) => Some(write_channel(raw)?),
        None => None,
    };
    let svc = svc_or_internal(state).await?;
    let cursor = parse_cursor_str(&svc, &query)?;
    let after = cursor.and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let rows = store::list_templates(
        &svc.pool,
        channel.map(ChannelKind::as_str),
        after,
        limit + 1,
    )
    .await
    .map_err(|_| internal())?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&store::TemplateRecord> = rows.iter().take(limit as usize).collect();
    let ids: Vec<Uuid> = page.iter().map(|t| t.template_id).collect();
    let conn_map = template_connection_ids(&svc.pool, &ids)
        .await
        .map_err(|_| internal())?;
    let next_cursor = if has_more {
        page.last().map(|t| {
            eng::encode_cursor(
                &svc.config.master_key,
                t.created_at,
                &t.template_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(json_resp(
        json!({
            "data": page
                .iter()
                .map(|t| template_json(t, conn_map.get(&t.template_id).copied()))
                .collect::<Vec<_>>(),
            "next_cursor": next_cursor,
        }),
        200,
    ))
}

pub(super) async fn get_template(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let id = route_param(request, "template_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let svc = svc_or_internal(state).await?;
    let record = store::get_template(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    let connection_id = template_connection_id(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?;
    Ok(json_resp(template_json(&record, connection_id), 200))
}

pub(super) async fn preview_template(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let id = route_param(request, "template_id");
    let Ok(uuid) = id.parse::<Uuid>() else {
        return Err(template_not_found());
    };
    let svc = svc_or_internal(state).await?;
    let template = store::get_template(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?
        .ok_or_else(template_not_found)?;
    let body = body_bytes(request);
    let value = if body.is_none_or(|b| b.is_empty()) {
        json!({})
    } else {
        parse_json_body(request, body, false)?
    };
    let obj = value.as_object().cloned().unwrap_or_default();
    if let Some(p) = reject_unknown(&obj, &["user_id", "profile", "data", "event", "vars"]) {
        return Err(p);
    }
    let mut profile = json!({ "attributes": {} });
    if let Some(user_id) = str_field(&obj, "user_id") {
        let info = store::profile_info(&svc.pool, user_id)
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
        let mut p = json!({ "user_id": user_id, "attributes": info.attributes });
        if let Some((ct, nonce, tag)) = store::pii_vault(&svc.pool, user_id)
            .await
            .map_err(|_| internal())?
            && let Some(vault) = eng::decrypt_pii_vault(&svc.config.master_key, &ct, &nonce, &tag)
            && let Some(o) = p.as_object_mut()
        {
            if let Some(email) = vault.get("email") {
                o.insert("email".into(), email.clone());
            }
            if let Some(phone) = vault.get("phone") {
                o.insert("phone".into(), phone.clone());
            }
        }
        profile = p;
    }
    if let Some(inline) = obj.get("profile") {
        if let Some(inline_obj) = inline.as_object() {
            if let Some(p) = profile.as_object_mut() {
                for (k, v) in inline_obj {
                    p.insert(k.clone(), v.clone());
                }
            }
        } else if inline.is_object() {
            profile = inline.clone();
        }
    }
    let context = json!({
        "profile": profile,
        "data": obj.get("data").cloned().unwrap_or_else(|| json!({})),
        "event": obj.get("event").cloned().unwrap_or(Value::Null),
        "vars": obj.get("vars").cloned().unwrap_or_else(|| json!({})),
        "now": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    let is_email = template.channel == "email";
    let rendered_body =
        eng::render_template(&template.body, &context, is_email).map_err(|message| {
            problem_field(
                422,
                "invalid_template",
                "Invalid template",
                &message,
                "body",
                "invalid_template",
                &message,
            )
        })?;
    let mut missing: Vec<String> = rendered_body.missing_variables.clone();
    let subject_out = match &template.subject {
        Some(s) => {
            let r = eng::render_template(s, &context, false).map_err(|message| {
                problem_field(
                    422,
                    "invalid_template",
                    "Invalid template",
                    &message,
                    "subject",
                    "invalid_template",
                    &message,
                )
            })?;
            for m in r.missing_variables {
                if !missing.contains(&m) {
                    missing.push(m);
                }
            }
            Some(r.text)
        }
        None => None,
    };
    let title = match template.channel.as_str() {
        "email" => subject_out.clone(),
        "push" | "in_app" => Some(template.name.clone()),
        _ => None,
    };
    let connection_id = template_connection_id(&svc.pool, uuid)
        .await
        .map_err(|_| internal())?;
    Ok(json_resp(
        json!({
            "template_id": template.template_id.to_string(),
            "channel": template.channel,
            "subject": subject_out,
            "title": title,
            "body": rendered_body.text,
            "connection_id": connection_id.map(|u| u.to_string()),
            "missing_variables": missing,
        }),
        200,
    ))
}

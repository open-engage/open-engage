#![allow(clippy::result_large_err)]

use crate::services::ServiceState;

use std::collections::HashMap;
use std::time::Instant;

use super::common::*;

fn log_db<E: std::fmt::Display>(e: E) -> Response {
    tracing::warn!(error = %e, "connector db error");
    internal()
}

fn flow_not_found() -> Response {
    prob(404, "not_found", "Not Found", "flow not found")
}

fn conn_not_found() -> Response {
    prob(404, "not_found", "Not Found", "connection not found")
}

fn req_str(target: &Value, key: &str) -> Option<String> {
    target
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn check_opt_str(target: &Value, key: &str, max: usize) -> Result<(), String> {
    match target.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(s)) => {
            if s.chars().count() > max {
                Err(format!("{key} must be at most {max} characters"))
            } else {
                Ok(())
            }
        }
        Some(_) => Err(format!("{key} must be a string")),
    }
}

fn check_str_array(
    target: &Value,
    key: &str,
    max_items: usize,
    max_len: usize,
) -> Result<Vec<String>, String> {
    match target.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(arr)) => {
            if arr.len() > max_items {
                return Err(format!("{key} must have at most {max_items} entries"));
            }
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(s) = item.as_str() else {
                    return Err(format!("{key} entries must be strings"));
                };
                if s.trim().is_empty() || s.chars().count() > max_len {
                    return Err(format!(
                        "{key} entries must be non-empty and at most {max_len} characters"
                    ));
                }
                out.push(s.to_string());
            }
            Ok(out)
        }
        Some(_) => Err(format!("{key} must be an array of strings")),
    }
}

fn check_str_map(
    target: &Value,
    key: &str,
    max_entries: usize,
    max_key_len: usize,
    max_value_len: usize,
) -> Result<(), String> {
    match target.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Object(obj)) => {
            if obj.len() > max_entries {
                return Err(format!("{key} must have at most {max_entries} entries"));
            }
            for (k, v) in obj {
                if k.trim().is_empty() || k.chars().count() > max_key_len {
                    return Err(format!(
                        "{key} keys must be non-empty and at most {max_key_len} characters"
                    ));
                }
                let Some(s) = v.as_str() else {
                    return Err(format!("{key} values must be strings"));
                };
                if s.trim().is_empty() || s.chars().count() > max_value_len {
                    return Err(format!(
                        "{key} values must be non-empty and at most {max_value_len} characters"
                    ));
                }
            }
            Ok(())
        }
        Some(_) => Err(format!("{key} must be an object of string to string")),
    }
}

/// Pure validation of a flow `target` against the provider capability
/// matrix and the per-kind rules. Unit-testable without a database.
pub(crate) fn validate_flow_target(
    provider: &str,
    kind: &str,
    segment_id: Option<Uuid>,
    target: &Value,
) -> Result<(), String> {
    let supported = matches!(
        (provider, kind),
        ("meta", "audience_sync" | "event_forward")
            | ("tiktok", "audience_sync" | "event_forward")
            | ("google_ads", "audience_sync")
            | ("mailchimp", "audience_sync")
            | ("google_analytics", "event_forward")
            | ("hubspot", "record_sync")
            | ("slack", "notification")
    );
    if !supported {
        return Err(format!("provider {provider} does not support {kind}"));
    }
    if !target.is_object() {
        return Err("target must be a JSON object".to_string());
    }
    let size = serde_json::to_string(target)
        .map(|s| s.len())
        .unwrap_or(usize::MAX);
    if size > 32_768 {
        return Err("target must be at most 32768 bytes".to_string());
    }

    match kind {
        "audience_sync" => {
            if segment_id.is_none() {
                return Err("segment_id is required for audience_sync flows".to_string());
            }
            if let Some(mode) = target.get("sync_mode").filter(|v| !v.is_null()) {
                match mode.as_str() {
                    Some("add") => {}
                    _ => {
                        return Err(
                            "replace sync mode is not supported; removed members are reconciled from local delivery history"
                                .to_string(),
                        );
                    }
                }
            }
            match target.get("identifier_priority") {
                None | Some(Value::Null) => {}
                Some(Value::Array(arr)) => {
                    if arr.is_empty() || arr.len() > 3 {
                        return Err("identifier_priority must have 1 to 3 entries".to_string());
                    }
                    let mut has_email = false;
                    for item in arr {
                        let Some(s) = item.as_str() else {
                            return Err("identifier_priority entries must be strings".to_string());
                        };
                        if !["email", "phone", "external_id"].contains(&s) {
                            return Err(format!("identifier_priority entry '{s}' is not allowed"));
                        }
                        if s == "email" {
                            has_email = true;
                        }
                        if s == "external_id" && provider != "meta" {
                            return Err(format!(
                                "identifier_priority entry 'external_id' is not supported for {provider}"
                            ));
                        }
                    }
                    if provider == "mailchimp" && !has_email {
                        return Err(
                            "Mailchimp audience sync requires the email identifier".to_string()
                        );
                    }
                }
                Some(_) => {
                    return Err("identifier_priority must be an array of strings".to_string());
                }
            }
            if provider == "mailchimp" && req_str(target, "list_id").is_none() {
                return Err("list_id is required for Mailchimp audience sync".to_string());
            }
            if provider == "google_ads" {
                for key in ["ad_user_data_consent", "ad_personalization_consent"] {
                    if let Some(v) = target.get(key).filter(|v| !v.is_null()) {
                        let ok = matches!(
                            v.as_str(),
                            Some("GRANTED") | Some("DENIED") | Some("UNSPECIFIED")
                        );
                        if !ok {
                            return Err(format!("{key} must be GRANTED, DENIED or UNSPECIFIED"));
                        }
                    }
                }
            }
            if provider == "tiktok"
                && let Some(v) = target.get("calculate_type")
                && !v.is_null()
            {
                let ok = v.as_str() == Some("EMAIL_SHA256") || v.as_str() == Some("PHONE_SHA256");
                if !ok {
                    return Err("calculate_type must be EMAIL_SHA256 or PHONE_SHA256".to_string());
                }
            }
            check_opt_str(target, "audience_id", 120)?;
            check_opt_str(target, "audience_name", 128)?;
            check_opt_str(target, "user_list_resource_name", 300)?;
            check_opt_str(target, "user_list_name", 200)?;
        }
        "event_forward" => {
            if segment_id.is_some() {
                return Err(
                    "event_forward flows are not bound to a segment (leave segment_id empty)"
                        .to_string(),
                );
            }
            check_str_array(target, "event_names", 200, 120)?;
            check_str_array(target, "lifecycle_events", 50, 120)?;
            check_str_map(target, "event_mappings", 200, 120, 120)?;
            check_str_map(target, "param_mapping", 200, 120, 200)?;
        }
        "record_sync" => {
            if segment_id.is_none() {
                return Err("segment_id is required for record_sync flows".to_string());
            }
            match target.get("field_mappings") {
                None | Some(Value::Null) => {}
                Some(Value::Object(obj)) => {
                    if obj.len() > 100 {
                        return Err("field_mappings must have at most 100 entries".to_string());
                    }
                    for (k, v) in obj {
                        let lower = k.to_lowercase();
                        if ["token", "secret", "password", "credential"]
                            .iter()
                            .any(|bad| lower.contains(bad))
                        {
                            return Err(format!("field_mappings source key '{k}' is not allowed"));
                        }
                        if k.trim().is_empty() || k.chars().count() > 100 {
                            return Err(
                                "field_mappings keys must be non-empty and at most 100 characters"
                                    .to_string(),
                            );
                        }
                        let Some(s) = v.as_str() else {
                            return Err("field_mappings values must be strings".to_string());
                        };
                        if s.trim().is_empty()
                            || s.chars().count() > 100
                            || !s
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
                        {
                            return Err(format!(
                                "field_mappings value for '{k}' must be a property name of letters, digits, underscore or dot (max 100)"
                            ));
                        }
                    }
                }
                Some(_) => {
                    return Err("field_mappings must be an object of string to string".to_string());
                }
            }
            match target.get("default_properties") {
                None | Some(Value::Null) => {}
                Some(Value::Object(obj)) => {
                    if obj.len() > 50 {
                        return Err("default_properties must have at most 50 entries".to_string());
                    }
                    for v in obj.values() {
                        match v {
                            Value::String(s) => {
                                if s.chars().count() > 512 {
                                    return Err(
                                        "default_properties values must be at most 512 characters"
                                            .to_string(),
                                    );
                                }
                            }
                            Value::Number(_) | Value::Bool(_) => {}
                            _ => {
                                return Err(
                                    "default_properties values must be strings, numbers or booleans"
                                        .to_string(),
                                );
                            }
                        }
                    }
                }
                Some(_) => {
                    return Err("default_properties must be an object".to_string());
                }
            }
            check_opt_str(target, "id_property", 100)?;
            if let Some(Value::String(s)) = target.get("id_property")
                && s.trim().is_empty()
            {
                return Err("id_property must be non-empty".to_string());
            }
        }
        "notification" => {
            match req_str(target, "channel") {
                None => {
                    return Err("channel is required for Slack notification flows".to_string());
                }
                Some(ch) => {
                    if ch.chars().count() > 80 {
                        return Err("channel must be at most 80 characters".to_string());
                    }
                }
            }
            check_opt_str(target, "text_template", 2000)?;
            check_str_array(target, "event_types", 50, 120)?;
        }
        _ => return Err(format!("provider {provider} does not support {kind}")),
    }
    Ok(())
}

/// Activation-time checks for controls that may be absent on older drafts.
fn validate_activation_target(provider: &str, kind: &str, target: &Value) -> Result<(), Response> {
    if kind == "audience_sync" {
        match target.get("sync_mode").filter(|v| !v.is_null()) {
            Some(mode) if mode.as_str() != Some("add") => {
                return Err(field_err(
                    "target",
                    "replace_sync_unsupported",
                    "replace sync mode is not supported; removals reconcile from local delivery history",
                ));
            }
            _ => {}
        }
    }
    if provider != "google_ads" || kind != "audience_sync" {
        return Ok(());
    }
    for key in ["ad_user_data_consent", "ad_personalization_consent"] {
        let value = target.get(key).and_then(Value::as_str);
        if !matches!(
            value,
            Some("GRANTED") | Some("DENIED") | Some("UNSPECIFIED")
        ) {
            return Err(field_err(
                key,
                "google_ads_consent_required",
                &format!(
                    "{key} must be explicitly set to GRANTED, DENIED or UNSPECIFIED before activation"
                ),
            ));
        }
    }
    Ok(())
}

fn pixel_check(
    provider: &str,
    kind: &str,
    target: &Value,
    conn: &dstore::ConnectionRecord,
) -> Result<(), Response> {
    if kind != "event_forward" {
        return Ok(());
    }
    match provider {
        "meta" => {
            if req_str(target, "pixel_id").is_none()
                && req_str(&conn.public_config, "pixel_id").is_none()
            {
                return Err(field_err(
                    "target",
                    "pixel_required",
                    "pixel_id is required for Meta Conversions API (set on connection or target)",
                ));
            }
        }
        "tiktok" => {
            if req_str(target, "pixel_code").is_none()
                && req_str(&conn.public_config, "pixel_code").is_none()
            {
                return Err(field_err(
                    "target",
                    "pixel_code_required",
                    "pixel_code is required for TikTok Events API",
                ));
            }
        }
        "google_analytics"
            if req_str(target, "measurement_id").is_none()
                && req_str(&conn.public_config, "measurement_id").is_none() =>
        {
            return Err(field_err(
                "target",
                "measurement_id_required",
                "measurement_id is required for GA4",
            ));
        }
        _ => {}
    }
    Ok(())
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

async fn get_flow_required(pool: &sqlx::PgPool, id: Uuid) -> Result<dstore::FlowRecord, Response> {
    match dstore::get_flow(pool, id).await.map_err(log_db)? {
        Some(f) => Ok(f),
        None => Err(flow_not_found()),
    }
}

async fn get_conn_required(
    pool: &sqlx::PgPool,
    id: Uuid,
) -> Result<dstore::ConnectionRecord, Response> {
    match dstore::get_connection(pool, id).await.map_err(log_db)? {
        Some(c) => Ok(c),
        None => Err(conn_not_found()),
    }
}

pub(crate) async fn list_flows(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let q = query_map(request);
    let conn_id = strict_query_uuid(&q, "connection_id")?;
    let seg_id = strict_query_uuid(&q, "segment_id")?;
    let flows = dstore::list_flows(&svc.pool, conn_id, seg_id)
        .await
        .map_err(log_db)?;
    let conns = dstore::list_connections(&svc.pool).await.map_err(log_db)?;
    let map: HashMap<Uuid, dstore::ConnectionRecord> =
        conns.into_iter().map(|c| (c.connection_id, c)).collect();
    Ok(json_resp(
        json!({
            "data": flows.iter().map(|f| flow_json_with_map(f, &map)).collect::<Vec<_>>()
        }),
        200,
    ))
}

pub(crate) async fn create_flow(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;

    let obj = body_object(request)?;
    if let Some(resp) = reject_unknown_fields(
        &obj,
        &["connection_id", "name", "kind", "segment_id", "target"],
    ) {
        return Err(resp);
    }

    let cid_raw = obj
        .get("connection_id")
        .and_then(Value::as_str)
        .ok_or_else(|| field_err("connection_id", "invalid_uuid", "connection_id is required"))?;
    let connection_id = Uuid::parse_str(cid_raw.trim())
        .map_err(|_| field_err("connection_id", "invalid_uuid", "invalid UUID"))?;
    let conn = match dstore::get_connection(&svc.pool, connection_id)
        .await
        .map_err(log_db)?
    {
        Some(c) => c,
        None => {
            return Err(field_err(
                "connection_id",
                "not_found",
                "connection not found",
            ));
        }
    };
    if conn.status == "disconnected" {
        return Err(field_err(
            "connection_id",
            "connection_disconnected",
            "connection is disconnected",
        ));
    }
    let provider = conn.provider.clone();

    let name_raw = obj
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| field_err("name", "invalid_name", "name is required"))?;
    let name = name_raw.trim().to_string();
    if name.is_empty() || name.chars().count() > 200 {
        return Err(field_err(
            "name",
            "invalid_name",
            "name must be 1 to 200 characters",
        ));
    }

    let kind_raw = obj
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| field_err("kind", "invalid_kind", "kind is required"))?;
    let kind = kind_raw.trim().to_string();
    if !dstore::FLOW_KINDS.contains(&kind.as_str()) {
        return Err(field_err("kind", "invalid_kind", "invalid kind"));
    }

    let seg_id: Option<Uuid> = if kind == "event_forward" {
        None
    } else {
        match obj.get("segment_id") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let s = v
                    .as_str()
                    .ok_or_else(|| field_err("segment_id", "invalid_uuid", "invalid UUID"))?;
                Some(
                    Uuid::parse_str(s.trim())
                        .map_err(|_| field_err("segment_id", "invalid_uuid", "invalid UUID"))?,
                )
            }
        }
    };
    if let Some(su) = seg_id {
        let exists = dstore::segment_exists(&svc.pool, su)
            .await
            .map_err(log_db)?;
        if !exists {
            return Err(field_err(
                "segment_id",
                "segment_not_found",
                "segment not found",
            ));
        }
    }

    let mut target = obj.get("target").cloned().unwrap_or_else(|| json!({}));
    if provider == "slack"
        && kind == "notification"
        && let Some(o) = target.as_object_mut()
    {
        let has_tpl = o
            .get("text_template")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if !has_tpl {
            o.insert(
                "text_template".to_string(),
                json!("Open-Engage: {{event_type}} for user {{user_id}}"),
            );
        }
        if seg_id.is_none() {
            let has_types = o
                .get("event_types")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            if !has_types {
                o.insert("event_types".to_string(), json!(["journey.entered"]));
            }
        }
    }

    validate_flow_target(&provider, &kind, seg_id, &target)
        .map_err(|m| field_err("target", "invalid_target", &m))?;
    pixel_check(&provider, &kind, &target, &conn)?;
    // Drafts may omit Google Ads operator consent choices; activation
    // requires explicit choices even for existing drafts.

    let mut tx = svc.pool.begin().await.map_err(log_db)?;
    let flow = dstore::insert_flow(
        &mut tx,
        &dstore::NewFlow {
            connection_id,
            name,
            kind: kind.clone(),
            segment_id: seg_id,
            target,
        },
    )
    .await
    .map_err(log_db)?;
    audit_conn(
        &mut tx,
        "flow.created",
        &actor,
        "connector_flow",
        &flow.flow_id.to_string(),
        &json!({
            "kind": flow.kind,
            "provider": provider,
            "connection_id": connection_id.to_string(),
        }),
    )
    .await
    .map_err(log_db)?;
    tx.commit().await.map_err(log_db)?;
    Ok(json_resp(flow_json(&flow, Some(&conn)), 201))
}

pub(crate) async fn get_flow(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let flow_id = parse_uuid_route(request, "flow_id")?;
    let flow = get_flow_required(&svc.pool, flow_id).await?;
    let conn = dstore::get_connection(&svc.pool, flow.connection_id)
        .await
        .map_err(log_db)?;
    Ok(json_resp(flow_json(&flow, conn.as_ref()), 200))
}

pub(crate) async fn patch_flow(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;
    let flow_id = parse_uuid_route(request, "flow_id")?;
    let flow = get_flow_required(&svc.pool, flow_id).await?;
    let conn = get_conn_required(&svc.pool, flow.connection_id).await?;
    let provider = conn.provider.clone();
    let kind = flow.kind.clone();

    let obj = body_object(request)?;
    if let Some(resp) = reject_unknown_fields(&obj, &["name", "status", "segment_id", "target"]) {
        return Err(resp);
    }

    // Prospective segment after the patch (event_forward is always unbound).
    let mut new_seg_id = flow.segment_id;
    let mut segment_present = false;
    if obj.contains_key("segment_id") {
        segment_present = true;
        match obj.get("segment_id") {
            None | Some(Value::Null) => new_seg_id = None,
            Some(v) => {
                let s = v
                    .as_str()
                    .ok_or_else(|| field_err("segment_id", "invalid_uuid", "invalid UUID"))?;
                let u = Uuid::parse_str(s.trim())
                    .map_err(|_| field_err("segment_id", "invalid_uuid", "invalid UUID"))?;
                let exists = dstore::segment_exists(&svc.pool, u).await.map_err(log_db)?;
                if !exists {
                    return Err(field_err(
                        "segment_id",
                        "segment_not_found",
                        "segment not found",
                    ));
                }
                new_seg_id = Some(u);
            }
        }
    }
    if kind == "event_forward" {
        new_seg_id = None;
        if flow.segment_id.is_some() {
            segment_present = true;
        }
    }

    let mut patch = dstore::FlowPatch::default();
    if let Some(v) = obj.get("name") {
        let s = v
            .as_str()
            .ok_or_else(|| field_err("name", "invalid_name", "name must be a string"))?;
        let name = s.trim().to_string();
        if name.is_empty() || name.chars().count() > 200 {
            return Err(field_err(
                "name",
                "invalid_name",
                "name must be 1 to 200 characters",
            ));
        }
        patch.name = Some(name);
    }
    if segment_present {
        patch.segment_id = Some(new_seg_id);
    }

    let mut requested_status: Option<String> = None;
    if let Some(v) = obj.get("status") {
        let s = v
            .as_str()
            .ok_or_else(|| field_err("status", "invalid_status", "status must be a string"))?;
        if s != "active" && s != "paused" {
            return Err(field_err(
                "status",
                "invalid_status",
                "status must be active or paused",
            ));
        }
        requested_status = Some(s.to_string());
    }

    if let Some(t) = obj.get("target") {
        validate_flow_target(&provider, &kind, new_seg_id, t)
            .map_err(|m| field_err("target", "invalid_target", &m))?;
        pixel_check(&provider, &kind, t, &conn)?;
        patch.target = Some(t.clone());
    }

    // Apply edits without activating first: a material edit (target/segment
    // change) auto-pauses and clears the test fingerprint in `update_flow`,
    // so the activation gate below judges the post-edit state.
    patch.status = if requested_status.as_deref() == Some("paused") {
        Some("paused".to_string())
    } else {
        None
    };

    let mut changed: Vec<&str> = Vec::new();
    if patch.name.is_some() {
        changed.push("name");
    }
    if patch.target.is_some() {
        changed.push("target");
    }
    if segment_present {
        changed.push("segment_id");
    }
    if requested_status.is_some() {
        changed.push("status");
    }

    // Preflight segment readiness for an automatic reconciliation snapshot on
    // re-activation (e.g. after a pause/reconnect). New flows without export
    // history keep the explicit backfill choice.
    let auto_reconcile_members: Option<i64> = if requested_status.as_deref() == Some("active")
        && flow.status != "active"
        && matches!(kind.as_str(), "audience_sync" | "record_sync")
    {
        match new_seg_id {
            Some(seg) => match dstore::segment_sync_readiness(&svc.pool, seg).await {
                Ok(dstore::SegmentSyncReadiness::Ready { member_count, .. }) => Some(member_count),
                _ => None,
            },
            None => None,
        }
    } else {
        None
    };

    let mut tx = svc.pool.begin().await.map_err(log_db)?;
    match dstore::get_flow_tx(&mut tx, flow_id)
        .await
        .map_err(log_db)?
    {
        Some(_) => {}
        None => return Err(flow_not_found()),
    }
    let updated = match dstore::update_flow(&mut tx, flow_id, &patch)
        .await
        .map_err(log_db)?
    {
        Some(f) => f,
        None => return Err(flow_not_found()),
    };

    let conn_cur = match dstore::get_connection_tx(&mut tx, updated.connection_id)
        .await
        .map_err(log_db)?
    {
        Some(c) => c,
        None => return Err(conn_not_found()),
    };

    let final_flow = if requested_status.as_deref() == Some("active") {
        validate_activation_target(&provider, &kind, &updated.target)?;
        if conn_cur.status != "connected" || !dstore::flow_tested_ok(&updated, &conn_cur) {
            return Err(prob(
                409,
                "flow_test_required",
                "Flow test required",
                "Run a successful flow test with the current settings before activating.",
            ));
        }
        let activate = dstore::FlowPatch {
            status: Some("active".to_string()),
            ..Default::default()
        };
        match dstore::update_flow(&mut tx, flow_id, &activate)
            .await
            .map_err(log_db)?
        {
            Some(f) => f,
            None => return Err(flow_not_found()),
        }
    } else {
        updated
    };

    let mut auto_delivery_id: Option<Uuid> = None;
    let auto_reconcile_active = final_flow.status == "active"
        && matches!(final_flow.kind.as_str(), "audience_sync" | "record_sync");
    let auto_members = auto_reconcile_members.filter(|_| auto_reconcile_active);
    if auto_members.is_some()
        && dstore::has_previous_exported_history(&mut tx, final_flow.flow_id)
            .await
            .map_err(log_db)?
        && dstore::active_snapshot_for_flow(&mut tx, final_flow.flow_id)
            .await
            .map_err(log_db)?
            .is_none()
    {
        let member_count = auto_members.unwrap_or(0);
        let op = if final_flow.kind == "record_sync" {
            "upsert"
        } else {
            "add"
        };
        auto_delivery_id = dstore::insert_delivery_and_job(
            &mut tx,
            &dstore::NewDelivery {
                flow_id: final_flow.flow_id,
                kind: "audience_snapshot".to_string(),
                op: op.to_string(),
                subject_id: None,
                dedupe_key: format!(
                    "snapshot:{}:activation:{}",
                    final_flow.flow_id.simple(),
                    Uuid::now_v7().simple()
                ),
                payload: json!({"trigger": "activation_reconcile"}),
                max_attempts: None,
                due_at: None,
                item_count: member_count.clamp(0, i32::MAX as i64) as i32,
            },
        )
        .await
        .map_err(log_db)?;
        if let Some(did) = auto_delivery_id {
            audit_conn(
                &mut tx,
                "flow.reconcile_queued",
                &actor,
                "connector_flow",
                &flow_id.to_string(),
                &json!({"delivery_id": did.to_string(), "trigger": "activation_reconcile"}),
            )
            .await
            .map_err(log_db)?;
        }
    }

    audit_conn(
        &mut tx,
        "flow.updated",
        &actor,
        "connector_flow",
        &flow_id.to_string(),
        &json!({"changed": changed}),
    )
    .await
    .map_err(log_db)?;
    tx.commit().await.map_err(log_db)?;
    let mut body = flow_json(&final_flow, Some(&conn_cur));
    if let Some(obj) = body.as_object_mut() {
        obj.insert(
            "reconcile_queued".to_string(),
            json!(auto_delivery_id.map(|u| u.to_string())),
        );
    }
    Ok(json_resp(body, 200))
}

pub(crate) async fn delete_flow(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;
    let flow_id = parse_uuid_route(request, "flow_id")?;

    let mut tx = svc.pool.begin().await.map_err(log_db)?;
    match dstore::get_flow_tx(&mut tx, flow_id)
        .await
        .map_err(log_db)?
    {
        Some(_) => {}
        None => return Err(flow_not_found()),
    }
    let _deleted = dstore::delete_flow(&mut tx, flow_id)
        .await
        .map_err(log_db)?;
    audit_conn(
        &mut tx,
        "flow.deleted",
        &actor,
        "connector_flow",
        &flow_id.to_string(),
        &json!({}),
    )
    .await
    .map_err(log_db)?;
    tx.commit().await.map_err(log_db)?;
    Ok(json_resp(json!({"deleted": true}), 200))
}

fn elapsed_ms(t0: Instant) -> i32 {
    t0.elapsed().as_millis().min(2_147_483_647) as i32
}

pub(crate) async fn test_flow(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;
    let flow_id = parse_uuid_route(request, "flow_id")?;
    let flow = get_flow_required(&svc.pool, flow_id).await?;
    let conn = get_conn_required(&svc.pool, flow.connection_id).await?;

    let obj = body_object(request)?;
    if let Some(resp) = reject_unknown_fields(&obj, &["send_test_event"]) {
        return Err(resp);
    }
    let send_test_event = obj
        .get("send_test_event")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let creds = decrypt_credentials_json(&svc.config.master_key, &conn).ok_or_else(internal)?;

    let t0 = Instant::now();
    let (pass, detail, auth_bad, latency_ms, status_code, new_creds) = if send_test_event {
        let supported = (conn.provider == "meta" && flow.kind == "event_forward")
            || (conn.provider == "slack" && flow.kind == "notification");
        if !supported {
            return Err(field_err(
                "send_test_event",
                "not_supported",
                "Explicit test send is only supported for Meta Conversions API (with test_event_code) and Slack notifications",
            ));
        }
        if conn.provider == "meta" {
            let test_code = flow
                .target
                .get("test_event_code")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if test_code.is_none() {
                return Err(field_err(
                    "test_event_code",
                    "test_event_code_required",
                    "Set target.test_event_code before sending a test event to Meta Test Events",
                ));
            }
            let base_name: String = flow
                .target
                .get("event_mappings")
                .and_then(Value::as_object)
                .and_then(|m| m.keys().next().cloned())
                .or_else(|| {
                    flow.target
                        .get("event_names")
                        .and_then(Value::as_array)
                        .and_then(|a| a.first())
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_else(|| "PageView".to_string());
            let mapped = pcommon::map_event_name(&flow.target, &base_name);
            let item = providers::EventItem {
                event_id: format!("oe_test_{}", Uuid::now_v7().simple()),
                event_name: mapped,
                occurred_at: Utc::now(),
                user: Some(providers::UserIdentifiers {
                    user_id: "openengage_test".to_string(),
                    email: None,
                    phone: None,
                    external_id: Some("openengage-test-user".to_string()),
                    attributes: json!({}),
                }),
                properties: json!({"value": 1.0, "currency": "USD"}),
                event_source_url: None,
                ip_address: None,
                user_agent: None,
                extra: json!({}),
            };
            let batch = providers::EventBatch {
                target: flow.target.clone(),
                conn_config: conn.public_config.clone(),
                credentials: creds.clone(),
                events: vec![item],
            };
            match providers::send_events_for("meta", shared_client(), &batch).await {
                Ok(out) => {
                    let ok = out.failed_count == 0;
                    let msg = if ok {
                        "Test event sent to Meta Test Events.".to_string()
                    } else {
                        format!("Meta returned {} failed event(s)", out.failed_count)
                    };
                    (
                        ok,
                        msg,
                        false,
                        elapsed_ms(t0),
                        Some(out.status_code),
                        out.new_credentials.clone(),
                    )
                }
                Err(e) => (
                    false,
                    e.safe_message(),
                    e.is_auth_invalid(),
                    elapsed_ms(t0),
                    e.status_code(),
                    None,
                ),
            }
        } else {
            // slack notification test send
            let batch = providers::NotificationBatch {
                target: flow.target.clone(),
                conn_config: conn.public_config.clone(),
                credentials: creds.clone(),
                text: format!(
                    "[Open-Engage test] Flow '{}' connected successfully.",
                    flow.name
                ),
                user_ids_sample: Vec::new(),
            };
            match providers::send_notification_for("slack", shared_client(), &batch).await {
                Ok(out) => {
                    let ok = out.failed_count == 0;
                    let msg = if ok {
                        "Test Slack message sent.".to_string()
                    } else {
                        format!("Slack returned {} failed message(s)", out.failed_count)
                    };
                    (
                        ok,
                        msg,
                        false,
                        elapsed_ms(t0),
                        Some(out.status_code),
                        out.new_credentials.clone(),
                    )
                }
                Err(e) => (
                    false,
                    e.safe_message(),
                    e.is_auth_invalid(),
                    elapsed_ms(t0),
                    e.status_code(),
                    None,
                ),
            }
        }
    } else {
        match providers::test_target_for(
            &conn.provider,
            shared_client(),
            &flow.target,
            &conn.public_config,
            &creds,
        )
        .await
        {
            Ok(out) => {
                let lat = if out.latency_ms > 0 {
                    out.latency_ms.clamp(0, i32::MAX as i64) as i32
                } else {
                    elapsed_ms(t0)
                };
                (
                    out.ok,
                    out.detail.clone(),
                    false,
                    lat,
                    None,
                    out.new_credentials.clone(),
                )
            }
            Err(e) => (
                false,
                e.safe_message(),
                e.is_auth_invalid(),
                elapsed_ms(t0),
                e.status_code(),
                None,
            ),
        }
    };

    let fp = dstore::flow_fingerprint(
        &flow.kind,
        &flow.target,
        flow.connection_id,
        conn.secret_version,
        &conn.public_config,
    );

    let mut tx = svc.pool.begin().await.map_err(log_db)?;
    if let Some(nc) = &new_creds
        && let Some((ct, nonce)) = encrypt_credentials_json(&svc.config.master_key, nc)
    {
        dstore::save_connection_credentials(&mut tx, conn.connection_id, &ct, &nonce)
            .await
            .map_err(log_db)?;
    }
    dstore::record_flow_test(
        &mut tx,
        flow.flow_id,
        &fp,
        pass,
        if pass { None } else { Some(detail.as_str()) },
    )
    .await
    .map_err(log_db)?;
    if !pass && auth_bad {
        dstore::mark_connection_auth_failed(&mut tx, conn.connection_id, &detail)
            .await
            .map_err(log_db)?;
    }
    audit_conn(
        &mut tx,
        "flow.test",
        &actor,
        "connector_flow",
        &flow.flow_id.to_string(),
        &json!({"ok": pass}),
    )
    .await
    .map_err(log_db)?;
    let updated_flow = match dstore::get_flow_tx(&mut tx, flow.flow_id)
        .await
        .map_err(log_db)?
    {
        Some(f) => f,
        None => return Err(internal()),
    };
    tx.commit().await.map_err(log_db)?;

    let updated_conn = dstore::get_connection(&svc.pool, conn.connection_id)
        .await
        .ok()
        .flatten()
        .unwrap_or(conn);

    let error_kind: Value = if pass {
        Value::Null
    } else if auth_bad {
        json!("auth_invalid")
    } else {
        json!("permanent_or_provider")
    };
    Ok(json_resp(
        json!({
            "ok": pass,
            "latency_ms": latency_ms,
            "detail": detail,
            "status_code": status_code,
            "error_kind": error_kind,
            "flow": flow_json(&updated_flow, Some(&updated_conn)),
        }),
        200,
    ))
}

pub(crate) async fn sync_flow_now(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let svc = svc_or_internal(state).await?;
    let flow_id = parse_uuid_route(request, "flow_id")?;
    let flow = get_flow_required(&svc.pool, flow_id).await?;
    let conn = get_conn_required(&svc.pool, flow.connection_id).await?;

    if flow.status != "active" {
        return Err(prob(
            409,
            "flow_not_active",
            "Flow is not active",
            "Activate the flow before running a manual sync.",
        ));
    }
    if conn.status != "connected" {
        return Err(prob(
            409,
            "connection_not_ready",
            "Connection not connected",
            "Reconnect or resume the connection before syncing.",
        ));
    }
    if !dstore::flow_tested_ok(&flow, &conn) {
        return Err(prob(
            409,
            "flow_test_required",
            "Flow test required",
            "Run flow test before syncing.",
        ));
    }
    if flow.target.get("sync_mode").and_then(Value::as_str) == Some("replace") {
        return Err(prob(
            422,
            "replace_sync_unsupported",
            "Replace sync unsupported",
            "Replace sync is blocked; Sync now adds current members and reconciles removals from local delivery history.",
        ));
    }
    let seg_id = match (flow.segment_id, flow.kind.as_str()) {
        (Some(s), "audience_sync" | "record_sync") => s,
        _ => {
            return Err(prob(
                422,
                "segment_required_for_sync",
                "Segment flow required",
                "Sync now requires an active audience_sync or record_sync flow bound to a segment.",
            ));
        }
    };
    let member_count = match dstore::segment_sync_readiness(&svc.pool, seg_id)
        .await
        .map_err(log_db)?
    {
        dstore::SegmentSyncReadiness::Ready { member_count, .. } => member_count,
        dstore::SegmentSyncReadiness::NotReady {
            membership_status,
            reason,
        } => {
            return Err(prob(
                409,
                "segment_not_ready",
                "Segment membership is not ready",
                &format!(
                    "Segment membership is {membership_status} ({reason}); wait for the current rule version capture/reconcile before syncing."
                ),
            ));
        }
        dstore::SegmentSyncReadiness::NotFound => {
            return Err(prob(
                404,
                "segment_not_found",
                "Segment not found",
                "The bound segment no longer exists.",
            ));
        }
    };
    let op = if flow.kind == "record_sync" {
        "upsert"
    } else {
        "add"
    };
    let item_count = member_count.clamp(0, i32::MAX as i64) as i32;

    let mut tx = svc.pool.begin().await.map_err(log_db)?;
    // Serialize mutation creation per flow so overlapping Sync now clicks
    // coalesce to the same active snapshot instead of racing.
    open_engage_storage::advisory::xact_lock(&mut tx, &format!("connector-sync:{}", flow.flow_id))
        .await
        .map_err(log_db)?;
    if let Some((existing_id, existing_status, existing_members)) =
        dstore::active_snapshot_for_flow(&mut tx, flow.flow_id)
            .await
            .map_err(log_db)?
    {
        tx.rollback().await.map_err(log_db)?;
        return Ok(json_resp(
            json!({
                "delivery_id": existing_id.to_string(),
                "status": if existing_status == "processing" { "processing" } else { "queued" },
                "members": existing_members,
                "coalesced": true,
                "acceptance": "already_queued",
            }),
            202,
        ));
    }
    let delivery_id = dstore::insert_delivery_and_job(
        &mut tx,
        &dstore::NewDelivery {
            flow_id: flow.flow_id,
            kind: "audience_snapshot".to_string(),
            op: op.to_string(),
            subject_id: None,
            dedupe_key: format!(
                "snapshot:{}:{}",
                flow.flow_id.simple(),
                Uuid::now_v7().simple()
            ),
            payload: json!({"trigger": "manual_sync_now"}),
            max_attempts: None,
            due_at: None,
            item_count,
        },
    )
    .await
    .map_err(log_db)?;
    if delivery_id.is_none() {
        return Err(internal());
    }
    audit_conn(
        &mut tx,
        "flow.sync_now",
        &actor,
        "connector_flow",
        &flow.flow_id.to_string(),
        &json!({"members": member_count, "delivery_id": delivery_id.map(|u| u.to_string())}),
    )
    .await
    .map_err(log_db)?;
    tx.commit().await.map_err(log_db)?;

    match delivery_id {
        Some(did) => Ok(json_resp(
            json!({
                "delivery_id": did.to_string(),
                "status": "queued",
                "members": member_count,
                "coalesced": false,
                "acceptance": "queued_capture_pending",
                "note": "Worker captures one consistent segment view; the parent remains processing until all child batches are terminal.",
            }),
            202,
        )),
        None => Err(internal()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seg() -> Uuid {
        Uuid::parse_str("01900000-0000-7000-8000-000000000001").unwrap_or_else(|_| Uuid::nil())
    }

    #[test]
    fn meta_audience_sync_ok_with_segment() {
        let r = validate_flow_target("meta", "audience_sync", Some(seg()), &json!({}));
        assert!(r.is_ok(), "expected ok, got {r:?}");
    }

    #[test]
    fn google_ads_event_forward_rejected() {
        let r = validate_flow_target("google_ads", "event_forward", None, &json!({}));
        assert!(r.is_err());
    }

    #[test]
    fn mailchimp_missing_list_id_rejected() {
        let bad = validate_flow_target("mailchimp", "audience_sync", Some(seg()), &json!({}));
        assert!(bad.is_err());
        let ok = validate_flow_target(
            "mailchimp",
            "audience_sync",
            Some(seg()),
            &json!({"list_id": "abc123"}),
        );
        assert!(ok.is_ok(), "expected ok, got {ok:?}");
    }

    #[test]
    fn slack_channel_required() {
        let bad = validate_flow_target("slack", "notification", None, &json!({}));
        assert!(bad.is_err());
        let ok = validate_flow_target(
            "slack",
            "notification",
            None,
            &json!({"channel": "#growth-alerts"}),
        );
        assert!(ok.is_ok(), "expected ok, got {ok:?}");
    }

    #[test]
    fn record_sync_token_source_key_rejected() {
        let r = validate_flow_target(
            "hubspot",
            "record_sync",
            Some(seg()),
            &json!({"field_mappings": {"api_token": "firstname"}}),
        );
        assert!(r.is_err());
        let ok = validate_flow_target(
            "hubspot",
            "record_sync",
            Some(seg()),
            &json!({"field_mappings": {"first_name": "firstname"}}),
        );
        assert!(ok.is_ok(), "expected ok, got {ok:?}");
    }

    #[test]
    fn event_forward_with_segment_rejected() {
        let r = validate_flow_target("meta", "event_forward", Some(seg()), &json!({}));
        assert!(r.is_err());
    }

    #[test]
    fn audience_sync_without_segment_rejected() {
        let r = validate_flow_target("meta", "audience_sync", None, &json!({}));
        assert!(r.is_err());
    }
}

use super::common::*;
use crate::services::ServiceState;

fn not_found() -> Response {
    prob(404, "not_found", "Not Found", "connection not found")
}

pub(crate) async fn list_connections(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let svc = svc_or_internal(state).await?;
    let rows = dstore::list_connections(&svc.pool).await.map_err(|e| {
        tracing::warn!(error=%e, "connector list_connections failed");
        internal()
    })?;
    Ok(json_resp(
        json!({"data": rows.iter().map(conn_json).collect::<Vec<_>>() }),
        200,
    ))
}

pub(crate) async fn get_connection_detail(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let _principal = authorize_scope(request, Scope::Read, state).await?;
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let conn = dstore::get_connection(&svc.pool, id)
        .await
        .map_err(|e| {
            tracing::warn!(error=%e, "connector get_connection failed");
            internal()
        })?
        .ok_or_else(not_found)?;
    let flows = dstore::list_flows(&svc.pool, Some(id), None)
        .await
        .map_err(|e| {
            tracing::warn!(error=%e, "connector list_flows failed");
            internal()
        })?;
    Ok(json_resp(
        json!({
            "connection": conn_json(&conn),
            "flows": flows.iter().map(|f| flow_json(f, Some(&conn))).collect::<Vec<_>>()
        }),
        200,
    ))
}

pub(crate) async fn create_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let obj = body_object(request)?;
    if let Some(p) = reject_unknown_fields(
        &obj,
        &[
            "provider",
            "name",
            "auth_type",
            "credentials",
            "public_config",
        ],
    ) {
        return Err(p);
    }
    let provider = obj
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if !dstore::CONNECTOR_PROVIDERS.contains(&provider.as_str()) {
        return Err(field_err(
            "provider",
            "invalid_provider",
            "unsupported connector provider",
        ));
    }
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string();
    if name.is_empty() || name.chars().count() > 200 {
        return Err(field_err(
            "name",
            "invalid_payload",
            "name must be 1..200 chars",
        ));
    }
    let auth_type = match obj.get("auth_type") {
        None => {
            if matches!(
                provider.as_str(),
                "google_analytics" | "mailchimp" | "hubspot"
            ) {
                "api_key".to_string()
            } else {
                "token".to_string()
            }
        }
        Some(v) => {
            let s = v.as_str().unwrap_or_default();
            if !matches!(s, "oauth" | "token" | "api_key" | "basic") {
                return Err(field_err(
                    "auth_type",
                    "invalid_auth_type",
                    "auth_type must be oauth, token, api_key, or basic",
                ));
            }
            s.to_string()
        }
    };
    let credentials = obj.get("credentials").cloned().unwrap_or(Value::Null);
    if let Err(msg) = validate_credentials_for(&provider, &credentials) {
        return Err(field_err("credentials", "invalid_credentials", &msg));
    }
    let public_config = obj
        .get("public_config")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if let Err(msg) = validate_public_config(&public_config) {
        return Err(field_err("public_config", "invalid_public_config", &msg));
    }
    let svc = svc_or_internal(state).await?;
    let (ct, nonce) =
        encrypt_credentials_json(&svc.config.master_key, &credentials).ok_or_else(internal)?;
    let audit_provider = provider.clone();
    let audit_name = name.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let record = dstore::insert_connection(
        &mut tx,
        &dstore::NewConnection {
            provider,
            name,
            auth_type,
            credentials_ciphertext: ct,
            credentials_nonce: nonce,
            public_config,
            created_by: Some(actor.clone()),
            initial_status: None,
        },
    )
    .await
    .map_err(|e| {
        tracing::warn!(error=%e, "connector insert_connection failed");
        internal()
    })?;
    audit_conn(
        &mut tx,
        "connection.created",
        &actor,
        "connector_connection",
        &record.connection_id.to_string(),
        &json!({"provider": audit_provider, "name": audit_name}),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(json_resp(conn_json(&record), 201))
}

pub(crate) async fn patch_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let existing = dstore::get_connection(&svc.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let obj = body_object(request)?;
    if let Some(p) =
        reject_unknown_fields(&obj, &["name", "status", "public_config", "credentials"])
    {
        return Err(p);
    }
    let mut patch = dstore::ConnectionPatch::default();
    let mut fields: Vec<String> = Vec::new();
    if let Some(v) = obj.get("name") {
        let s = v.as_str().unwrap_or_default().trim().to_string();
        if s.is_empty() || s.chars().count() > 200 {
            return Err(field_err(
                "name",
                "invalid_payload",
                "name must be 1..200 chars",
            ));
        }
        patch.name = Some(s);
        fields.push("name".to_string());
    }
    if let Some(v) = obj.get("status") {
        let s = v.as_str().unwrap_or_default();
        if !matches!(s, "connected" | "paused" | "needs_attention") {
            return Err(field_err(
                "status",
                "invalid_status",
                "status must be connected, paused, or needs_attention",
            ));
        }
        patch.status = Some(s.to_string());
        fields.push("status".to_string());
    }
    if let Some(v) = obj.get("public_config") {
        if let Err(msg) = validate_public_config(v) {
            return Err(field_err("public_config", "invalid_public_config", &msg));
        }
        patch.public_config = Some(v.clone());
        fields.push("public_config".to_string());
    }
    if let Some(v) = obj.get("credentials") {
        let Some(incoming) = v.as_object() else {
            return Err(field_err(
                "credentials",
                "invalid_credentials",
                "credentials must be a JSON object",
            ));
        };
        if incoming.is_empty() || incoming.len() > 20 {
            return Err(field_err(
                "credentials",
                "invalid_credentials",
                "credentials must have between 1 and 20 entries",
            ));
        }
        for value in incoming.values() {
            if value.as_str().is_none() {
                return Err(field_err(
                    "credentials",
                    "invalid_credentials",
                    "credential values must be strings",
                ));
            }
        }
        let mut merged = decrypt_credentials_json(&svc.config.master_key, &existing)
            .unwrap_or_else(|| json!({}));
        if merged.as_object().is_none() {
            merged = json!({});
        }
        let Some(merged_obj) = merged.as_object_mut() else {
            return Err(field_err(
                "credentials",
                "invalid_credentials",
                "credentials must be a JSON object",
            ));
        };
        for (k, val) in incoming {
            match val.as_str() {
                Some(s) if s.trim().is_empty() => {}
                Some(_) => {
                    merged_obj.insert(k.clone(), val.clone());
                }
                None => {
                    return Err(field_err(
                        "credentials",
                        "invalid_credentials",
                        "credential values must be strings",
                    ));
                }
            }
        }
        if let Err(msg) = validate_credentials_for(&existing.provider, &merged) {
            return Err(field_err("credentials", "invalid_credentials", &msg));
        }
        let (ct, nonce) =
            encrypt_credentials_json(&svc.config.master_key, &merged).ok_or_else(internal)?;
        patch.credentials_ciphertext = Some(ct);
        patch.credentials_nonce = Some(nonce);
        fields.push("credentials".to_string());
    }
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let updated = dstore::update_connection(&mut tx, id, &patch)
        .await
        .map_err(|e| {
            tracing::warn!(error=%e, "connector update_connection failed");
            internal()
        })?
        .ok_or_else(not_found)?;
    audit_conn(
        &mut tx,
        "connection.updated",
        &actor,
        "connector_connection",
        &id.to_string(),
        &json!({"fields": fields}),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(json_resp(conn_json(&updated), 200))
}

pub(crate) async fn delete_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let existing = dstore::get_connection(&svc.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let q = query_map(request);
    let force = q
        .get("force")
        .is_some_and(|s| s.as_str() == "true" || s.as_str() == "1");
    if !force && existing.active_flow_count > 0 {
        return Err(prob(
            409,
            "active_flows_exist",
            "Active flows exist",
            "Pause or remove active flows on this connection first, or confirm removal with force=true.",
        ));
    }
    let provider = existing.provider.clone();
    let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
    let deleted = dstore::delete_connection_tx(&mut tx, id)
        .await
        .map_err(|_| internal())?;
    if !deleted {
        return Err(not_found());
    }
    audit_conn(
        &mut tx,
        "connection.deleted",
        &actor,
        "connector_connection",
        &id.to_string(),
        &json!({"provider": provider, "force": force}),
    )
    .await
    .map_err(|_| internal())?;
    tx.commit().await.map_err(|_| internal())?;
    Ok(json_resp(json!({"deleted": true}), 200))
}

pub(crate) async fn test_connection(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    let principal = authorize_scope(request, Scope::Admin, state).await?;
    let actor = actor_id_of(&principal);
    let id = parse_uuid_route(request, "connection_id")?;
    let svc = svc_or_internal(state).await?;
    let conn = dstore::get_connection(&svc.pool, id)
        .await
        .map_err(|_| internal())?
        .ok_or_else(not_found)?;
    let creds = decrypt_credentials_json(&svc.config.master_key, &conn).ok_or_else(internal)?;
    let t0 = std::time::Instant::now();
    let result = providers::test_connection_for(
        &conn.provider,
        shared_client(),
        &conn.public_config,
        &creds,
    )
    .await;
    match result {
        Ok(out) => {
            let ok = out.ok;
            let measured = t0.elapsed().as_millis().min(600_000) as i64;
            let latency = if out.latency_ms > 0 {
                out.latency_ms.clamp(1, 600_000) as i32
            } else {
                measured.clamp(1, 600_000) as i32
            };
            let detail = out.detail.clone();
            let provider_ref = out.provider_ref.clone();
            let status_after: &str = if ok {
                if conn.status == "paused" {
                    "paused"
                } else {
                    "connected"
                }
            } else {
                "needs_attention"
            };
            let new_pair = match &out.new_credentials {
                Some(nc) => encrypt_credentials_json(&svc.config.master_key, nc),
                None => None,
            };
            let error_opt: Option<&str> = if ok { None } else { Some(&detail) };
            let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
            let updated = dstore::touch_connection_test(
                &mut tx,
                id,
                ok,
                latency,
                error_opt,
                status_after,
                new_pair
                    .as_ref()
                    .map(|(ct, n)| (ct.as_slice(), n.as_slice())),
                None,
            )
            .await
            .map_err(|_| internal())?;
            audit_conn(
                &mut tx,
                "connection.test",
                &actor,
                "connector_connection",
                &id.to_string(),
                &json!({"ok": ok}),
            )
            .await
            .map_err(|_| internal())?;
            tx.commit().await.map_err(|_| internal())?;
            let conn_value = match &updated {
                Some(u) => conn_json(u),
                None => conn_json(&conn),
            };
            Ok(json_resp(
                json!({
                    "ok": ok,
                    "latency_ms": latency,
                    "detail": detail,
                    "provider_ref": provider_ref,
                    "connection": conn_value
                }),
                200,
            ))
        }
        Err(e) => {
            let latency = t0.elapsed().as_millis().min(600_000) as i32;
            let detail = e.safe_message();
            let status_after = "needs_attention";
            let error_kind = if e.is_auth_invalid() {
                "auth_invalid"
            } else if matches!(&e, providers::ProviderError::Retryable { .. }) {
                "retryable"
            } else {
                "permanent"
            };
            let status_code = e.status_code();
            let mut tx = svc.pool.begin().await.map_err(|_| internal())?;
            let updated = dstore::touch_connection_test(
                &mut tx,
                id,
                false,
                latency,
                Some(&detail),
                status_after,
                None,
                None,
            )
            .await
            .map_err(|_| internal())?;
            audit_conn(
                &mut tx,
                "connection.test",
                &actor,
                "connector_connection",
                &id.to_string(),
                &json!({"ok": false}),
            )
            .await
            .map_err(|_| internal())?;
            tx.commit().await.map_err(|_| internal())?;
            let conn_value = match &updated {
                Some(u) => conn_json(u),
                None => conn_json(&conn),
            };
            Ok(json_resp(
                json!({
                    "ok": false,
                    "latency_ms": latency,
                    "detail": detail,
                    "status_code": status_code,
                    "error_kind": error_kind,
                    "connection": conn_value
                }),
                200,
            ))
        }
    }
}

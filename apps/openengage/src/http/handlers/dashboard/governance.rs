use super::*;
use chrono::{DateTime, Utc};
use laravel::inertia::{self, props};
use open_engage_engine::ingestion::{
    DEFAULT_BATCH_REQUESTS_PER_MINUTE, DEFAULT_BATCH_REQUESTS_PER_SECOND, DEFAULT_EVENTS_PER_HOUR,
    DEFAULT_EVENTS_PER_MINUTE, DEFAULT_EVENTS_PER_SECOND, DEFAULT_INGEST_BYTES_PER_SECOND,
    DEFAULT_SINGLE_REQUESTS_PER_MINUTE, DEFAULT_SINGLE_REQUESTS_PER_SECOND,
};
use open_engage_storage::accounts as acctstore;
use open_engage_storage::dashboard as dashstore;
use open_engage_storage::security as secstore;
use open_engage_storage::workflows as wstore;
use serde_json::{Value, json};
use uuid::Uuid;

fn role_label(role: open_engage_domain::Role) -> &'static str {
    match role {
        open_engage_domain::Role::Owner => "Owner",
        open_engage_domain::Role::Admin => "Admin",
        open_engage_domain::Role::Growth => "Growth / CRM",
        open_engage_domain::Role::Analyst => "Analyst",
        open_engage_domain::Role::Member => "Member",
    }
}

#[cfg(test)]
fn role_matrix() -> Vec<Value> {
    build_role_matrix(&[])
}

fn build_role_matrix(overrides: &[Value]) -> Vec<Value> {
    use open_engage_domain::{Role, Scope};
    [Role::Owner, Role::Admin, Role::Growth, Role::Analyst, Role::Member]
        .into_iter()
        .map(|role| {
            let is_owner = role == Role::Owner;
            let override_row = overrides
                .iter()
                .find(|row| row.get("role").and_then(Value::as_str) == Some(role.as_str()));
            let scopes = crate::http::auth::apply_role_overrides(
                role,
                role.scopes(),
                override_row,
            );
            let has = |scope: Scope| scopes.contains(&scope);
            let edit = has(Scope::Admin);
            let dlq_retry = edit
                && override_row
                    .and_then(|row| row.get("can_dlq_retry"))
                    .and_then(Value::as_bool)
                    .unwrap_or(matches!(role, Role::Owner | Role::Admin));
            json!({
                "role": role.as_str(),
                "label": role_label(role),
                "editable": role != Role::Owner,
                "version": override_row.and_then(|row| row.get("version")).cloned().unwrap_or(Value::Null),
                "updated_at": override_row.and_then(|row| row.get("updated_at")).cloned().unwrap_or(Value::Null),
                "scopes": scopes.iter().map(|scope| scope.as_str()).collect::<Vec<_>>(),
                "capabilities": {
                    "read": has(Scope::Read),
                    "ingest_write": has(Scope::IngestWrite),
                    "edit": edit,
                    // Compatibility aliases for older clients: Edit is the single
                    // Admin-scope capability.
                    "author": edit,
                    "import_manage": has(Scope::ImportManage),
                    "dlq_retry": dlq_retry,
                    "privacy_erase": has(Scope::PrivacyErase),
                    "admin": edit,
                    "manage_team": is_owner,
                    "manage_api_keys": is_owner,
                    "verify_audit_chain": is_owner,
                    "update_limits": is_owner,
                },
            })
        })
        .collect()
}

/// Owner-only console metadata (API key records, invitations, identity
/// providers) is sent only to a real owner console session. An API-key
/// session or a non-owner role never satisfies this, whatever it claims.
fn owner_metadata_visible(session: &DashSession) -> bool {
    session.user_id.is_some() && session.role.as_deref() == Some("owner")
}

/// Parse one audit date filter. Absent is fine; malformed is an error the
/// handler surfaces as 422 instead of silently dropping the filter.
fn audit_ts_filter(
    query: &HashMap<String, String>,
    name: &str,
) -> Result<Option<DateTime<Utc>>, String> {
    match query.get(name) {
        None => Ok(None),
        Some(raw) if raw.trim().is_empty() => Ok(None),
        Some(raw) => DateTime::parse_from_rfc3339(raw)
            .map(|d| Some(d.with_timezone(&Utc)))
            .map_err(|_| format!("{name} must be an RFC 3339 date/time.")),
    }
}

async fn role_matrix_with_overrides(svc: &super::Services) -> Vec<Value> {
    let overrides = wstore::list_role_permissions(&svc.pool)
        .await
        .unwrap_or_default();
    build_role_matrix(&overrides)
}

const MUTABLE_LIMIT_META: [(&str, &str, &str, i64, &str); 8] = [
    (
        "ingest.events_per_second",
        "Ingest",
        "Events per second",
        DEFAULT_EVENTS_PER_SECOND,
        "events/s",
    ),
    (
        "ingest.events_per_minute",
        "Ingest",
        "Events per minute",
        DEFAULT_EVENTS_PER_MINUTE,
        "events/min",
    ),
    (
        "ingest.events_per_hour",
        "Ingest",
        "Events per hour",
        DEFAULT_EVENTS_PER_HOUR,
        "events/hour",
    ),
    (
        "ingest.single_requests_per_second",
        "Ingest",
        "Single requests per second",
        DEFAULT_SINGLE_REQUESTS_PER_SECOND,
        "requests/s",
    ),
    (
        "ingest.single_requests_per_minute",
        "Ingest",
        "Single requests per minute",
        DEFAULT_SINGLE_REQUESTS_PER_MINUTE,
        "requests/min",
    ),
    (
        "ingest.batch_requests_per_second",
        "Ingest",
        "Batch requests per second",
        DEFAULT_BATCH_REQUESTS_PER_SECOND,
        "requests/s",
    ),
    (
        "ingest.batch_requests_per_minute",
        "Ingest",
        "Batch requests per minute",
        DEFAULT_BATCH_REQUESTS_PER_MINUTE,
        "requests/min",
    ),
    (
        "ingest.bytes_per_second",
        "Ingest",
        "Ingest bytes per second",
        DEFAULT_INGEST_BYTES_PER_SECOND,
        "bytes/s",
    ),
];

async fn limit_rows(svc: &super::Services, retention_days: i64) -> Vec<Value> {
    let overrides = secstore::list_limit_overrides(&svc.pool)
        .await
        .unwrap_or_default();
    let mut rows: Vec<Value> = Vec::new();
    for (key, group, label, default_value, unit) in MUTABLE_LIMIT_META {
        let existing = overrides.iter().find(|row| row.limit_key == key);
        let value = existing.map(|row| row.limit_value).unwrap_or(default_value);
        rows.push(json!({
            "key": key,
            "group": group,
            "label": label,
            "unit": unit,
            "default_value": default_value,
            "value": value,
            "source": if existing.is_some() { "database override" } else { "contract default" },
            "mutable": true,
            "enforced": true,
            "enforcement": "Ingestion admission checks this key on every request (worker/API-enforced).",
            "min": 1,
            "max": 1_000_000_000,
            "version": existing.map(|row| row.version).unwrap_or(0),
            "updated_at": existing.map(|row| fmt_ts(row.updated_at)),
            "updated_by": existing.and_then(|row| row.updated_by.clone()),
        }));
    }
    rows.push(json!({
        "key": "retention.raw_events_days",
        "group": "Retention",
        "label": "Raw event retention",
        "unit": "days",
        "default_value": open_engage_engine::ingestion::RETENTION_DAYS,
        "value": retention_days,
        "source": "database policy",
        "mutable": false,
        "enforced": true,
        "enforcement": "The retention lifecycle cutoff and ingestion timestamp validation use this policy.",
        "min": open_engage_engine::ingestion::MIN_RETENTION_DAYS,
        "max": open_engage_engine::ingestion::MAX_RETENTION_DAYS,
    }));
    // Delivery caps live in app.settings and are enforced by SendPolicyGate;
    // no console mutation contract exists yet, so keep them read-only.
    let cap_rows = [
        (
            "delivery.caps.global",
            "Delivery",
            "Global user cap",
            5,
            "sends / window",
        ),
        (
            "delivery.caps.channel.email",
            "Delivery",
            "Email user cap",
            5,
            "sends / window",
        ),
        (
            "delivery.caps.channel.sms",
            "Delivery",
            "SMS user cap",
            2,
            "sends / window",
        ),
        (
            "delivery.caps.channel.push",
            "Delivery",
            "Push user cap",
            5,
            "sends / window",
        ),
        (
            "delivery.caps.channel.in_app",
            "Delivery",
            "In-app messages user cap",
            5,
            "sends / window",
        ),
        (
            "delivery.caps.channel.webhook",
            "Delivery",
            "Webhook user cap",
            5,
            "sends / window",
        ),
    ];
    for (key, group, label, default_max, unit) in cap_rows {
        let setting = open_engage_storage::delivery::get_setting(&svc.pool, key)
            .await
            .ok()
            .flatten();
        let max = setting
            .as_ref()
            .and_then(|value| value.get("max"))
            .and_then(Value::as_i64)
            .unwrap_or(default_max);
        let window = setting
            .as_ref()
            .and_then(|value| value.get("window"))
            .and_then(Value::as_str)
            .unwrap_or("P1D");
        rows.push(json!({
            "key": key,
            "group": group,
            "label": label,
            "unit": unit,
            "default_value": default_max,
            "value": max,
            "window": window,
            "source": if setting.is_some() { "app.settings" } else { "contract default" },
            "mutable": false,
            "enforced": true,
            "enforcement": "SendPolicyGate enforces this cap at claim time (settings-managed; read-only in console v1).",
        }));
    }
    rows
}

fn channel_source(row: &ChannelSummary) -> &'static str {
    if row.builtin {
        "builtin"
    } else if let Some(source) = row.default_credential_source.as_deref() {
        match source {
            "environment" => "environment connection (read-only)",
            "builtin" => "builtin",
            _ => "persisted connection",
        }
    } else if row.channel == ChannelKind::Webhook {
        "database (signed webhook destinations)"
    } else {
        "not configured"
    }
}

async fn channel_rows(svc: &super::Services) -> Vec<Value> {
    let registry = open_engage_engine::channels::build_registry(&svc.pool)
        .await
        .map_err(|error| tracing::warn!(%error, "governance registry build failed"))
        .ok();
    let report = cstore::channel_summary(&svc.pool).await;
    match report {
        Ok(report) => report
            .channels
            .iter()
            .map(|row| {
                let mut value = summary_channel_json(row, registry.as_ref());
                if let Some(obj) = value.as_object_mut() {
                    obj.insert("key".into(), json!(row.channel.as_str()));
                    obj.insert("source".into(), json!(channel_source(row)));
                }
                value
            })
            .collect(),
        Err(error) => {
            tracing::warn!(%error, "governance channel summary read failed");
            ChannelKind::ALL
                .iter()
                .map(|channel| {
                    let mut value = unknown_channel_json(*channel);
                    if let Some(obj) = value.as_object_mut() {
                        obj.insert("source".into(), json!("unavailable"));
                    }
                    value
                })
                .collect()
        }
    }
}

pub(super) async fn privacy_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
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

pub(super) async fn usage_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let usage = usage_value(&svc).await?;
    let owner_metadata = owner_metadata_visible(&session);
    let own_user_id = session
        .user_id
        .as_deref()
        .and_then(|id| Uuid::parse_str(id).ok());
    let team_rows: Vec<_> = dashstore::team_members(&svc.pool)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard team read failed");
            laravel::abort(500)
        })?
        .into_iter()
        // Non-owners only ever receive their own team row.
        .filter(|row| owner_metadata || own_user_id == Some(row.user_id))
        .collect();
    let mut team: Vec<Value> = Vec::with_capacity(team_rows.len());
    for row in &team_rows {
        {
            let mfa = wstore::get_mfa(&svc.pool, row.user_id).await.ok().flatten();
            let totp_enabled = mfa
                .as_ref()
                .and_then(|value| value.get("totp_enabled"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let webauthn_count = mfa
                .as_ref()
                .and_then(|value| value.get("webauthn_credentials"))
                .and_then(Value::as_array)
                .map(Vec::len)
                .unwrap_or(0);
            let team_row = json!({
                "user_id": row.user_id.to_string(),
                "email": row.email,
                "display_name": row.display_name,
                "status": row.status,
                "role": row.role,
                "mfa": {
                    "totp_enabled": totp_enabled,
                    "webauthn_count": webauthn_count,
                    "method": if webauthn_count > 0 { "WebAuthn" } else if totp_enabled { "TOTP" } else { "Pending" },
                    "last_verified_at": mfa.as_ref().and_then(|value| value.get("last_verified_at")).cloned().unwrap_or(Value::Null),
                },
                "last_login_at": fmt_opt(&row.last_login_at),
                "created_at": fmt_ts(row.created_at),
            });
            team.push(team_row);
        }
    }
    let invitations: Vec<Value> = if owner_metadata {
        wstore::list_invitations(&svc.pool)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|invitation| {
                let status = if invitation.accepted_at.is_some() {
                    "accepted"
                } else if invitation.revoked_at.is_some() {
                    "revoked"
                } else if invitation.expires_at <= Utc::now() {
                    "expired"
                } else {
                    "pending"
                };
                json!({
                    "invitation_id": invitation.invitation_id.to_string(),
                    "email": invitation.email,
                    "display_name": invitation.display_name,
                    "role": invitation.role,
                    "status": status,
                    "expires_at": fmt_ts(invitation.expires_at),
                    "accepted_at": fmt_opt(&invitation.accepted_at),
                    "created_at": fmt_ts(invitation.created_at),
                })
            })
            .collect()
    } else {
        Vec::new()
    };
    let identity_providers = if owner_metadata {
        wstore::list_identity_providers(&svc.pool)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let channel_limits = wstore::list_channel_limits(&svc.pool)
        .await
        .unwrap_or_default();
    let team_info: HashMap<Uuid, (String, Option<String>, Option<String>)> = team_rows
        .iter()
        .map(|row| {
            (
                row.user_id,
                (
                    row.email.clone(),
                    row.display_name.clone(),
                    row.role.clone(),
                ),
            )
        })
        .collect();
    let now = chrono::Utc::now();
    let api_keys: Vec<Value> = if owner_metadata {
        acctstore::list_api_keys(&svc.pool)
            .await
            .map_err(|error| {
                tracing::error!(%error, "dashboard api keys read failed");
                laravel::abort(500)
            })?
            .iter()
            .map(|key| {
                let effective_status = if key.status == "active"
                    && key.expires_at.is_some_and(|expires_at| expires_at <= now)
                {
                    "expired"
                } else {
                    key.status.as_str()
                };
                let creator = key
                    .created_by
                    .and_then(|creator_id| team_info.get(&creator_id));
                json!({
                    "api_key_id": key.api_key_id.to_string(),
                    "name": key.name,
                    "key_prefix": key.key_prefix,
                    "scopes": key.scopes,
                    "status": key.status,
                    "effective_status": effective_status,
                    "created_by": key.created_by.map(|id| id.to_string()),
                    "created_by_email": creator.map(|info| info.0.clone()),
                    "created_by_display_name": creator.and_then(|info| info.1.clone()),
                    "created_by_role": creator.and_then(|info| info.2.clone()),
                    "created_at": fmt_ts(key.created_at),
                    "last_used_at": fmt_opt(&key.last_used_at),
                    "revoked_at": fmt_opt(&key.revoked_at),
                    "expires_at": fmt_opt(&key.expires_at),
                })
            })
            .collect()
    } else {
        Vec::new()
    };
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
            limit: 8,
        },
    )
    .await
    .map_err(|error| {
        tracing::error!(%error, "dashboard audit read failed");
        laravel::abort(500)
    })?;
    let retention_days = raw_event_retention_days(&svc.pool).await?;
    Ok(inertia::render(
        "Dashboard/Usage",
        props! {
            "usage" => usage,
            "limits" => limits_value_for_days(retention_days),
            "roles" => role_matrix_with_overrides(&svc).await,
            "invitations" => invitations,
            "identity_providers" => identity_providers,
            "channel_limits" => channel_limits,
            "limit_rows" => limit_rows(&svc, retention_days).await,
            "channels" => channel_rows(&svc).await,
            "team" => team,
            "api_keys" => api_keys,
            "api_key_policy" => json!({
                "default_ttl_days": open_engage_engine::accounts::default_key_ttl_days(),
                "max_ttl_days": open_engage_engine::accounts::API_KEY_MAX_TTL_DAYS,
                "default_grace_hours": open_engage_engine::accounts::ROTATE_GRACE_DEFAULT_HOURS,
                "max_grace_hours": open_engage_engine::accounts::ROTATE_GRACE_MAX_HOURS,
            }),
            "audit" => json!({
                "data": audit_rows.iter().map(audit_json).collect::<Vec<_>>(),
                "next_cursor": Value::Null,
            }),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn audit_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let mut query = query_map(&request);
    query.retain(|_, value| !value.trim().is_empty());
    let limit = parse_limit(&query);
    let before_seq = query.get("cursor").and_then(|v| v.parse::<i64>().ok());
    let (from, to) = match (
        audit_ts_filter(&query, "from"),
        audit_ts_filter(&query, "to"),
    ) {
        (Ok(from), Ok(to)) => (from, to),
        (Err(detail), _) | (_, Err(detail)) => {
            return Ok(inertia::render(
                "Dashboard/Audit",
                props! {
                    "error" => json!({"status":422,"code":"invalid_filter","detail":detail}),
                    "filters" => json!(query),
                    "audit" => json!({"data":[],"next_cursor":null}),
                    "session" => session_json(&session),
                },
            )
            .with_status(422));
        }
    };
    let filter = secstore::AuditFilter {
        event_type: query.get("event_type").cloned(),
        actor_type: query.get("actor_type").cloned(),
        subject_type: query.get("subject_type").cloned(),
        subject_id: query.get("subject_id").cloned(),
        from,
        to,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_matrix_separates_owner_only_capabilities_from_admin() {
        let rows = role_matrix();
        assert_eq!(rows.len(), 5);
        let owner = &rows[0];
        let admin = &rows[1];
        let growth = &rows[2];
        let analyst = &rows[3];
        let member = &rows[4];
        assert_eq!(growth["role"], "growth");
        assert_eq!(analyst["role"], "analyst");
        assert_eq!(owner["role"], "owner");
        assert_eq!(admin["role"], "admin");
        assert_eq!(member["role"], "member");
        assert_eq!(owner["capabilities"]["manage_team"], true);
        assert_eq!(owner["capabilities"]["manage_api_keys"], true);
        assert_eq!(owner["capabilities"]["update_limits"], true);
        assert_eq!(admin["capabilities"]["manage_team"], false);
        assert_eq!(admin["capabilities"]["manage_api_keys"], false);
        assert_eq!(admin["capabilities"]["update_limits"], false);
        assert_eq!(admin["capabilities"]["admin"], true);
        assert_eq!(admin["capabilities"]["dlq_retry"], true);
        assert_eq!(owner["editable"], false);
        assert_eq!(admin["editable"], true);
        assert_eq!(growth["editable"], true);
        assert_eq!(growth["capabilities"]["edit"], true);
        assert_eq!(growth["capabilities"]["author"], true);
        assert_eq!(growth["capabilities"]["dlq_retry"], false);
        assert_eq!(growth["capabilities"]["privacy_erase"], false);
        assert_eq!(analyst["editable"], true);
        assert_eq!(analyst["capabilities"]["edit"], false);
        assert_eq!(analyst["capabilities"]["read"], true);
        assert_eq!(member["editable"], true);
        assert_eq!(member["capabilities"]["admin"], false);
        assert_eq!(member["capabilities"]["ingest_write"], true);
        assert_eq!(member["capabilities"]["read"], true);
    }

    #[test]
    fn role_matrix_reports_effective_scopes_and_clamps_legacy_overrides() {
        let overrides = vec![
            json!({
                "role": "growth",
                "version": 2,
                "can_read": true,
                "can_author": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_admin": false
            }),
            json!({
                "role": "analyst",
                "version": 2,
                "can_read": true,
                "can_author": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_admin": true
            }),
            json!({
                "role": "admin",
                "version": 4,
                "can_read": true,
                "can_author": false,
                "can_import": false,
                "can_dlq_retry": false,
                "can_privacy_erase": false,
                "can_admin": false
            }),
            json!({
                "role": "member",
                "version": 4,
                "can_read": false,
                "can_author": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_admin": true
            }),
        ];
        let rows = build_role_matrix(&overrides);
        let growth = &rows[2];
        assert_eq!(growth["capabilities"]["edit"], false);
        assert_eq!(growth["capabilities"]["admin"], false);
        assert_eq!(growth["capabilities"]["dlq_retry"], false);
        assert_eq!(growth["capabilities"]["privacy_erase"], false);
        assert_eq!(
            growth["scopes"],
            json!(["read", "ingest:write", "import:manage"])
        );
        let analyst = &rows[3];
        assert_eq!(analyst["capabilities"]["edit"], false);
        assert_eq!(analyst["capabilities"]["import_manage"], false);
        assert_eq!(analyst["capabilities"]["privacy_erase"], false);
        assert_eq!(analyst["capabilities"]["dlq_retry"], false);
        assert_eq!(analyst["scopes"], json!(["read"]));
        // Owner-set restrictions on Admin and Member are visible and effective.
        let admin = &rows[1];
        assert_eq!(admin["editable"], true);
        assert_eq!(admin["scopes"], json!(["ingest:write", "read"]));
        assert_eq!(admin["capabilities"]["read"], true);
        assert_eq!(admin["capabilities"]["edit"], false);
        assert_eq!(admin["capabilities"]["import_manage"], false);
        assert_eq!(admin["capabilities"]["privacy_erase"], false);
        assert_eq!(admin["capabilities"]["dlq_retry"], false);
        let member = &rows[4];
        assert_eq!(member["editable"], true);
        assert_eq!(member["scopes"], json!(["ingest:write"]));
        assert_eq!(member["capabilities"]["read"], false);
        assert_eq!(member["capabilities"]["edit"], false);
        assert_eq!(member["capabilities"]["import_manage"], false);
        assert_eq!(member["capabilities"]["privacy_erase"], false);
        assert_eq!(member["capabilities"]["dlq_retry"], false);
    }

    fn dash_session(user_id: Option<&str>, role: Option<&str>) -> DashSession {
        DashSession {
            user_id: user_id.map(str::to_string),
            email: None,
            display_name: None,
            role: role.map(str::to_string),
            scopes: Vec::new(),
            csrf: None,
            can_unmask: false,
        }
    }

    #[test]
    fn owner_metadata_visible_only_to_owner_console_sessions() {
        assert!(owner_metadata_visible(&dash_session(
            Some("u1"),
            Some("owner")
        )));
        assert!(!owner_metadata_visible(&dash_session(
            Some("u1"),
            Some("admin")
        )));
        assert!(!owner_metadata_visible(&dash_session(
            Some("u1"),
            Some("analyst")
        )));
        // API-key session: role claim without a console user is not enough.
        assert!(!owner_metadata_visible(&dash_session(None, Some("owner"))));
        assert!(!owner_metadata_visible(&dash_session(None, None)));
    }

    #[test]
    fn audit_ts_filter_parses_valid_and_rejects_malformed() {
        let mut query: HashMap<String, String> = HashMap::new();
        assert_eq!(audit_ts_filter(&query, "from"), Ok(None));
        query.insert("from".to_string(), "2026-12-29T00:00:00Z".to_string());
        assert!(matches!(audit_ts_filter(&query, "from"), Ok(Some(_))));
        query.insert("to".to_string(), "not-a-date".to_string());
        assert!(audit_ts_filter(&query, "to").is_err());
    }
}

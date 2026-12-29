use super::*;
use chrono::{DateTime, Utc};
use laravel::inertia::{self, props};
use open_engage_engine::ingestion::{
    DEFAULT_BATCH_REQUESTS_PER_MINUTE, DEFAULT_EVENTS_PER_HOUR, DEFAULT_EVENTS_PER_MINUTE,
    DEFAULT_EVENTS_PER_SECOND, DEFAULT_SINGLE_REQUESTS_PER_MINUTE,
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
            let scopes = role.scopes();
            let has = |scope: Scope| scopes.contains(&scope);
            let is_owner = role == Role::Owner;
            let override_row = overrides
                .iter()
                .find(|row| row.get("role").and_then(Value::as_str) == Some(role.as_str()));
            let capability = |key: &str, default: bool| -> bool {
                override_row
                    .and_then(|row| row.get(key))
                    .and_then(Value::as_bool)
                    .unwrap_or(default)
            };
            json!({
                "role": role.as_str(),
                "label": role_label(role),
                "editable": matches!(role, Role::Growth | Role::Analyst),
                "version": override_row.and_then(|row| row.get("version")).cloned().unwrap_or(Value::Null),
                "updated_at": override_row.and_then(|row| row.get("updated_at")).cloned().unwrap_or(Value::Null),
                "scopes": scopes.iter().map(|scope| scope.as_str()).collect::<Vec<_>>(),
                "capabilities": {
                    "read": capability("can_read", has(Scope::Read)),
                    "ingest_write": has(Scope::IngestWrite),
                    "author": capability("can_author", has(Scope::Admin)),
                    "import_manage": capability("can_import", has(Scope::ImportManage)),
                    "dlq_retry": capability("can_dlq_retry", has(Scope::Admin)),
                    "privacy_erase": capability("can_privacy_erase", has(Scope::PrivacyErase)),
                    "admin": capability("can_admin", has(Scope::Admin)),
                    "manage_team": is_owner,
                    "manage_api_keys": is_owner,
                    "verify_audit_chain": is_owner,
                    "update_limits": is_owner,
                },
            })
        })
        .collect()
}

async fn role_matrix_with_overrides(svc: &super::Services) -> Vec<Value> {
    let overrides = wstore::list_role_permissions(&svc.pool)
        .await
        .unwrap_or_default();
    build_role_matrix(&overrides)
}

const MUTABLE_LIMIT_META: [(&str, &str, &str, i64, &str); 5] = [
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
        "ingest.single_requests_per_minute",
        "Ingest",
        "Single requests per minute",
        DEFAULT_SINGLE_REQUESTS_PER_MINUTE,
        "requests/min",
    ),
    (
        "ingest.batch_requests_per_minute",
        "Ingest",
        "Batch requests per minute",
        DEFAULT_BATCH_REQUESTS_PER_MINUTE,
        "requests/min",
    ),
];

async fn limit_rows(svc: &super::Services) -> Vec<Value> {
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
    let env_days_set = std::env::var("OPENENGAGE_RAW_RETENTION_DAYS")
        .ok()
        .is_some_and(|value| !value.trim().is_empty());
    rows.push(json!({
        "key": "retention.raw_events_days",
        "group": "Retention",
        "label": "Raw event retention",
        "unit": "days",
        "default_value": open_engage_engine::ingestion::RETENTION_DAYS,
        "value": open_engage_engine::ingestion::event_retention_days(),
        "source": if env_days_set { "environment" } else { "contract default" },
        "mutable": false,
        "enforced": true,
        "enforcement": "Ingestion parser/clamps event expiry; environment-owned and read-only.",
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

async fn channel_rows(svc: &super::Services) -> Vec<Value> {
    let env_set = |names: &[&str]| {
        names.iter().all(|name| {
            std::env::var(name)
                .ok()
                .is_some_and(|value| !value.trim().is_empty())
        })
    };
    let ses = (env_set(&["OPENENGAGE_SES_ACCESS_KEY_ID"]) || env_set(&["AWS_ACCESS_KEY_ID"]))
        && (env_set(&["OPENENGAGE_SES_SECRET_ACCESS_KEY"]) || env_set(&["AWS_SECRET_ACCESS_KEY"]));
    let twilio = env_set(&[
        "TWILIO_ACCOUNT_SID",
        "TWILIO_AUTH_TOKEN",
        "TWILIO_FROM_NUMBER",
    ]);
    let active_destinations = dstore::list_destinations(&svc.pool, Some("active"), None, 200)
        .await
        .map(|rows| rows.len())
        .ok();
    let fcm_configured = env_set(&["OPENENGAGE_FCM_SERVER_KEY"]);
    let apns_configured = env_set(&["OPENENGAGE_APNS_BEARER_TOKEN", "OPENENGAGE_APNS_ENDPOINT"]);
    let push_configured = fcm_configured || apns_configured;
    let push_detail = match (fcm_configured, apns_configured) {
        (true, true) => "FCM and APNs credentials are present in the environment; connectivity is not probed.",
        (true, false) => "FCM credentials are present; APNs credentials are not set in the environment.",
        (false, true) => "APNs credentials are present; FCM credentials are not set in the environment.",
        (false, false) => {
            "No FCM or APNs credentials in the environment; push sends fail as unconfigured until set."
        }
    }
    .to_string();
    vec![
        json!({
            "key": "email", "label": "Email (SES)",
            "status": if ses { "configured" } else { "not_configured" },
            "source": "environment (AWS SES credentials)",
            "detail": "Provider connectivity is not probed; credentials are environment-owned and read-only.",
        }),
        json!({
            "key": "sms", "label": "SMS (Twilio)",
            "status": if twilio { "configured" } else { "not_configured" },
            "source": "environment (Twilio credentials)",
            "detail": "Provider connectivity is not probed; credentials are environment-owned and read-only.",
        }),
        json!({
            "key": "webhook", "label": "Webhooks",
            "status": if active_destinations.unwrap_or(0) > 0 { "configured" } else { "not_configured" },
            "source": "database (delivery.destinations)",
            "detail": match active_destinations {
                Some(n) => format!("{n} active webhook destination(s)."),
                None => "Destinations could not be read.".to_string(),
            },
        }),
        json!({
            "key": "push", "label": "Push (FCM / APNs)",
            "status": if push_configured { "configured" } else { "not_configured" },
            "source": "environment (FCM / APNs credentials)",
            "detail": push_detail,
        }),
        json!({
            "key": "in_app", "label": "In-App Messages",
            "status": "configured",
            "source": "database (delivery.in_app_messages)",
            "detail": "In-app messages are stored and served over the token-authenticated SDK/API; no external provider credentials are required.",
        }),
    ]
}

pub(super) async fn privacy_index(request: Request) -> laravel::Result<Page> {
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

pub(super) async fn usage_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let usage = usage_value(svc).await?;
    let team_rows = dashstore::team_members(&svc.pool).await.map_err(|error| {
        tracing::error!(%error, "dashboard team read failed");
        laravel::abort(500)
    })?;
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
    let invitations: Vec<Value> = wstore::list_invitations(&svc.pool)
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
        .collect();
    let identity_providers = wstore::list_identity_providers(&svc.pool)
        .await
        .unwrap_or_default();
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
    let api_keys: Vec<Value> = acctstore::list_api_keys(&svc.pool)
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
        .collect();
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
    Ok(inertia::render(
        "Dashboard/Usage",
        props! {
            "usage" => usage,
            "limits" => limits_value(),
            "roles" => role_matrix_with_overrides(svc).await,
            "invitations" => invitations,
            "identity_providers" => identity_providers,
            "channel_limits" => channel_limits,
            "limit_rows" => limit_rows(svc).await,
            "channels" => channel_rows(svc).await,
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

pub(super) async fn audit_index(request: Request) -> laravel::Result<Page> {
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
        assert_eq!(owner["editable"], false);
        assert_eq!(admin["editable"], false);
        assert_eq!(growth["editable"], true);
        assert_eq!(analyst["editable"], true);
        assert_eq!(member["editable"], false);
        assert_eq!(member["capabilities"]["admin"], false);
        assert_eq!(member["capabilities"]["ingest_write"], true);
        assert_eq!(member["capabilities"]["read"], true);
    }
}

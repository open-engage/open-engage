//! admin handlers: audit-log listing (hash-chained, signed cursor),
//! usage summary, limits registry, and console session helpers
//! (login/logout/session). Ported from the axum `apps/api` admin_ops
//! routes and the `GET /v1/limits` handler in axum `lib.rs`.
//!
//! The /v1 endpoints register in the api group via `register`; the three
//! console endpoints are ungrouped web paths registered via
//! `register_plain` (wired by the orchestrator in routes/plain.rs).

use crate::services::ServiceState;
use chrono::{DateTime, Utc};
use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_contracts::codes;
use open_engage_domain::Scope;
use open_engage_engine::security as sec;
use open_engage_engine::workflows as wf;
use open_engage_storage::security as store;
use open_engage_storage::workflows as wstore;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;

use super::common::{
    auth_problem, b64url_decode, b64url_encode, internal, json_resp, prob, query_limit,
    query_param, session_cookie, svc_or_internal,
};
use crate::http::auth::authorize;

/// HMAC-SHA-256 over `msg` with `key` (audit cursor signature).
fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key) else {
        return Vec::new();
    };
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

fn cursor_sign(master_key: &[u8], seq: i64) -> String {
    let payload = b64url_encode(seq.to_string().as_bytes());
    let sig = b64url_encode(&hmac_sha256(master_key, payload.as_bytes()));
    format!("{payload}.{sig}")
}

fn cursor_parse(master_key: &[u8], cursor: &str) -> Result<i64, Response> {
    let invalid = || {
        prob(
            422,
            codes::INVALID_CURSOR,
            "Invalid cursor",
            "The pagination cursor is invalid.",
        )
    };
    let (payload, sig) = cursor.split_once('.').ok_or_else(invalid)?;
    let expected = b64url_encode(&hmac_sha256(master_key, payload.as_bytes()));
    let eq: bool = subtle::ConstantTimeEq::ct_eq(expected.as_bytes(), sig.as_bytes()).into();
    if !eq {
        return Err(invalid());
    }
    let raw = b64url_decode(payload).ok_or_else(invalid)?;
    let text = String::from_utf8(raw).map_err(|_| invalid())?;
    text.parse::<i64>().map_err(|_| invalid())
}

fn parse_ts(v: &Option<String>, field: &str) -> Result<Option<DateTime<Utc>>, Response> {
    match v {
        None => Ok(None),
        Some(s) => DateTime::parse_from_rfc3339(s)
            .map(|d| Some(d.with_timezone(&Utc)))
            .map_err(|_| {
                prob(
                    422,
                    codes::INVALID_PAYLOAD,
                    "Invalid payload",
                    &format!("{field} must be an RFC 3339 timestamp."),
                )
            }),
    }
}

fn audit_json(row: &store::AuditRow) -> Value {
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
        "created_at": row.created_at,
    })
}

async fn list_audit_log(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    if let Err(err) = authorize(&request, Scope::Read, &state).await {
        return Ok(auth_problem(err));
    }
    let limit = match query_limit(&request) {
        Ok(n) => n,
        Err(resp) => return Ok(resp),
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let before_seq = match query_param(&request, "cursor") {
        Some(c) => match cursor_parse(&svc.config.master_key, &c) {
            Ok(seq) => Some(seq),
            Err(resp) => return Ok(resp),
        },
        None => None,
    };
    let from_raw = query_param(&request, "from");
    let to_raw = query_param(&request, "to");
    let from = match parse_ts(&from_raw, "from") {
        Ok(v) => v,
        Err(resp) => return Ok(resp),
    };
    let to = match parse_ts(&to_raw, "to") {
        Ok(v) => v,
        Err(resp) => return Ok(resp),
    };
    let filter = store::AuditFilter {
        // Canonical names win; CARD-010 action/resource_* are aliases.
        event_type: query_param(&request, "event_type").or_else(|| query_param(&request, "action")),
        actor_type: query_param(&request, "actor_type"),
        subject_type: query_param(&request, "subject_type")
            .or_else(|| query_param(&request, "resource_type")),
        subject_id: query_param(&request, "subject_id")
            .or_else(|| query_param(&request, "resource_id")),
        from,
        to,
        before_seq,
        limit,
    };
    match store::list_audit(&svc.pool, &filter).await {
        Ok(rows) => {
            let next_cursor = if (rows.len() as i64) >= limit {
                rows.last()
                    .map(|r| json!(cursor_sign(&svc.config.master_key, r.seq)))
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            let data: Vec<Value> = rows.iter().map(audit_json).collect();
            Ok(json_resp(
                json!({"data": data, "next_cursor": next_cursor}),
                200,
            ))
        }
        Err(_) => Ok(internal()),
    }
}

async fn usage(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    if let Err(err) = authorize(&request, Scope::Read, &state).await {
        return Ok(auth_problem(err));
    }
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let rows = match store::usage_summary(&svc.pool).await {
        Ok(r) => r,
        Err(_) => return Ok(internal()),
    };
    let profiles_total = match store::count_profiles(&svc.pool).await {
        Ok(n) => n,
        Err(_) => return Ok(internal()),
    };
    let events_total = match store::count_events(&svc.pool).await {
        Ok(n) => n,
        Err(_) => return Ok(internal()),
    };
    let counters: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "counter_key": r.counter_key,
                "bucket_kind": r.bucket_kind,
                "bucket_start": r.bucket_start,
                "used": r.used,
            })
        })
        .collect();
    Ok(json_resp(
        json!({
            "counters": counters,
            "profiles_total": profiles_total,
            "events_total": events_total,
        }),
        200,
    ))
}

async fn limits(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    if let Err(err) = authorize(&request, Scope::Read, &state).await {
        return Ok(auth_problem(err));
    }
    let svc = match svc_or_internal(&state).await {
        Ok(svc) => svc,
        Err(response) => return Ok(response),
    };
    match super::dashboard::limits_value(&svc.pool).await? {
        Value::Null => Ok(internal()),
        limits => Ok(json_resp(limits, 200)),
    }
}

// ---------------------------------------------------------------------------
// Console session (04 §2.2). Ungrouped web paths (/console/*).
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, laravel::validation::Validate)]
struct LoginForm {
    email: String,
    password: String,
    #[serde(default)]
    mfa_code: Option<String>,
    #[serde(default)]
    recovery_code: Option<String>,
}

fn dev_mode() -> bool {
    std::env::var("OPENENGAGE_DEV_MODE")
        .map(|v| v == "true")
        .unwrap_or(false)
}

fn session_cookie_value(cookie_value: &str) -> String {
    let secure = if dev_mode() { "" } else { "; Secure" };
    format!("oe_session={cookie_value}; HttpOnly{secure}; SameSite=Lax; Path=/; Max-Age=43200")
}

fn unauthorized(detail: &str) -> Response {
    prob(401, codes::UNAUTHORIZED, "Unauthorized", detail)
}

/// Console login failure throttles (04 §2.2): 10 failed attempts / 5 min
/// per email address, 100 / 5 min per client IP.
const LOGIN_WINDOW_SECS: u64 = 300;
const LOGIN_EMAIL_FAILURE_LIMIT: usize = 10;
const LOGIN_IP_FAILURE_LIMIT: usize = 100;
static LOGIN_EMAIL_FAILURES: std::sync::LazyLock<crate::http::throttle::SlidingWindowLimiter> =
    std::sync::LazyLock::new(|| {
        crate::http::throttle::SlidingWindowLimiter::new(
            LOGIN_EMAIL_FAILURE_LIMIT,
            LOGIN_WINDOW_SECS,
        )
    });
static LOGIN_IP_FAILURES: std::sync::LazyLock<crate::http::throttle::SlidingWindowLimiter> =
    std::sync::LazyLock::new(|| {
        crate::http::throttle::SlidingWindowLimiter::new(LOGIN_IP_FAILURE_LIMIT, LOGIN_WINDOW_SECS)
    });

fn login_rate_limited(retry_after: u64) -> Response {
    prob(
        429,
        codes::RATE_LIMITED,
        "Too Many Requests",
        "Too many failed login attempts. Retry later.",
    )
    .with_header("retry-after", retry_after.to_string())
}

async fn console_login(state: Inject<ServiceState>, request: Request) -> laravel::Result<Response> {
    let content_type_ok = request
        .header("content-type")
        .is_some_and(|ct| ct.contains("application/x-www-form-urlencoded"));
    if !content_type_ok {
        return Ok(prob(
            415,
            "unsupported_media_type",
            "Unsupported Media Type",
            "Expected application/x-www-form-urlencoded.",
        ));
    }
    let form: LoginForm = match request.parse() {
        Ok(f) => f,
        Err(_) => {
            return Ok(prob(
                415,
                "unsupported_media_type",
                "Unsupported Media Type",
                "Expected application/x-www-form-urlencoded.",
            ));
        }
    };
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let email = form.email.trim().to_lowercase();
    let ip = request.ip().to_string();
    if let Err(retry) = LOGIN_EMAIL_FAILURES.check(&email) {
        return Ok(login_rate_limited(retry));
    }
    if let Err(retry) = LOGIN_IP_FAILURES.check(&ip) {
        return Ok(login_rate_limited(retry));
    }
    let user = match store::find_user_by_email(&svc.pool, &email).await {
        Ok(u) => u,
        Err(_) => return Ok(internal()),
    };
    let (user_id, _user_email, password_hash, status) = match user {
        Some(u) => u,
        None => {
            LOGIN_EMAIL_FAILURES.record(&email);
            LOGIN_IP_FAILURES.record(&ip);
            return Ok(unauthorized("Invalid email or password."));
        }
    };
    let password_ok = match &password_hash {
        Some(phc) => sec::verify_password(&form.password, phc),
        None => false,
    };
    if !password_ok || status != "active" {
        LOGIN_EMAIL_FAILURES.record(&email);
        LOGIN_IP_FAILURES.record(&ip);
        let _ = sec::record_audit(
            &svc.pool,
            store::NewAudit {
                event_type: "auth.login.failed".to_string(),
                actor_type: "user".to_string(),
                actor_id: Some(format!("user:{user_id}")),
                subject_type: Some("user".to_string()),
                subject_id: Some(user_id.to_string()),
                payload: json!({"reason": "invalid_credentials"}),
            },
        )
        .await;
        return Ok(unauthorized("Invalid email or password."));
    }
    // MFA gate: accounts with an enabled second factor must present a
    // valid TOTP code or a single-use recovery code.
    let mfa = wstore::get_mfa(&svc.pool, user_id).await.ok().flatten();
    let mfa_enabled = mfa.as_ref().is_some_and(|value| {
        value
            .get("totp_enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || value
                .get("webauthn_credentials")
                .and_then(Value::as_array)
                .is_some_and(|items| !items.is_empty())
    });
    if mfa_enabled {
        let Some(value) = mfa.as_ref() else {
            return Ok(prob(
                401,
                codes::UNAUTHORIZED,
                "Unauthorized",
                "MFA code required.",
            ));
        };
        let totp_enabled = value
            .get("totp_enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let stored_secret = value
            .get("totp_secret")
            .and_then(Value::as_str)
            .unwrap_or("");
        let secret = wf::decrypt_totp_secret(&svc.config.master_key, stored_secret)
            .unwrap_or_else(|| stored_secret.to_string());
        let code_ok = form.mfa_code.as_deref().map(|code| {
            totp_enabled
                && !code.trim().is_empty()
                && wf::verify_totp(
                    &secret,
                    code.trim(),
                    chrono::Utc::now().timestamp().max(0) as u64,
                )
        });
        let mut recovery_ok = false;
        if code_ok != Some(true)
            && let Some(code) = form.recovery_code.as_deref()
        {
            let code = code.trim();
            if !code.is_empty() {
                let hashes: Vec<String> = value
                    .get("recovery_codes_hashed")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|v| v.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                if let Some(remaining) = wf::consume_recovery_code(code, &hashes) {
                    let webauthn = value
                        .get("webauthn_credentials")
                        .cloned()
                        .unwrap_or_else(|| json!([]));
                    let _ = wstore::upsert_mfa(
                        &svc.pool,
                        user_id,
                        None,
                        totp_enabled,
                        &remaining,
                        &webauthn,
                        true,
                    )
                    .await;
                    recovery_ok = true;
                }
            }
        }
        if code_ok != Some(true) && !recovery_ok {
            LOGIN_EMAIL_FAILURES.record(&email);
            LOGIN_IP_FAILURES.record(&ip);
            let detail = if form.mfa_code.is_none() && form.recovery_code.is_none() {
                "MFA code required."
            } else {
                "Invalid email, password, or MFA code."
            };
            let _ = sec::record_audit(
                &svc.pool,
                store::NewAudit {
                    event_type: "auth.login.failed".to_string(),
                    actor_type: "user".to_string(),
                    actor_id: Some(format!("user:{user_id}")),
                    subject_type: Some("user".to_string()),
                    subject_id: Some(user_id.to_string()),
                    payload: json!({"reason": "mfa_required_or_invalid"}),
                },
            )
            .await;
            return Ok(prob(401, codes::UNAUTHORIZED, "Unauthorized", detail));
        }
        let _ = sec::record_audit(
            &svc.pool,
            store::NewAudit {
                event_type: "auth.mfa.verified".to_string(),
                actor_type: "user".to_string(),
                actor_id: Some(format!("user:{user_id}")),
                subject_type: Some("user".to_string()),
                subject_id: Some(user_id.to_string()),
                payload: json!({"via": if recovery_ok { "recovery_code" } else { "totp" }}),
            },
        )
        .await;
    }
    LOGIN_EMAIL_FAILURES.reset(&email);
    let role = match store::user_role(&svc.pool, user_id).await {
        Ok(r) => r,
        Err(_) => return Ok(internal()),
    };
    let _ = store::touch_last_login(&svc.pool, user_id).await;
    let _ = sec::record_audit(
        &svc.pool,
        store::NewAudit {
            event_type: "auth.login.succeeded".to_string(),
            actor_type: "user".to_string(),
            actor_id: Some(format!("user:{user_id}")),
            subject_type: Some("user".to_string()),
            subject_id: Some(user_id.to_string()),
            payload: json!({"role": role.clone()}),
        },
    )
    .await;
    let (cookie_value, _csrf) = sec::sign_session(&svc.config, user_id);
    Ok(
        Response::new(Json(json!({"user_id": user_id.to_string(), "role": role})))
            .with_status(200)
            .with_header("set-cookie", session_cookie_value(&cookie_value)),
    )
}

async fn console_logout(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    if let Some(cookie) = session_cookie(&request)
        && let Some(session) = sec::verify_session(&svc.config, &cookie)
    {
        let csrf_header = request.header("x-csrf-token").unwrap_or_default();
        let eq: bool =
            subtle::ConstantTimeEq::ct_eq(csrf_header.as_bytes(), session.csrf.as_bytes()).into();
        if !eq {
            return Ok(prob(
                403,
                codes::FORBIDDEN,
                "Forbidden",
                "CSRF token mismatch.",
            ));
        }
        let _ = sec::record_audit(
            &svc.pool,
            store::NewAudit {
                event_type: "auth.logout".to_string(),
                actor_type: "user".to_string(),
                actor_id: Some(format!("user:{}", session.user_id)),
                subject_type: Some("user".to_string()),
                subject_id: Some(session.user_id.to_string()),
                payload: json!({}),
            },
        )
        .await;
    }
    Ok(json_resp(json!({"ok": true}), 200))
}

async fn console_session(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Response> {
    let svc = match svc_or_internal(&state).await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let cookie = match session_cookie(&request) {
        Some(c) => c,
        None => return Ok(unauthorized("No console session.")),
    };
    let session = match sec::verify_session(&svc.config, &cookie) {
        Some(s) => s,
        None => return Ok(unauthorized("Invalid console session.")),
    };
    let user = match store::find_console_user(&svc.pool, session.user_id).await {
        Ok(Some(u)) => u,
        Ok(None) | Err(_) => return Ok(unauthorized("Invalid console session.")),
    };
    if user.status != "active" {
        return Ok(unauthorized("Invalid console session."));
    }
    let scopes: Vec<String> = match user
        .role
        .as_deref()
        .and_then(open_engage_domain::Role::parse)
    {
        Some(r) => crate::http::auth::effective_role_scopes(&svc.pool, r)
            .await
            .into_iter()
            .map(|s| s.as_str().to_string())
            .collect(),
        None => Vec::new(),
    };
    Ok(json_resp(
        json!({
            "user_id": session.user_id.to_string(),
            "email": user.email,
            "display_name": user.display_name,
            "role": user.role,
            "scopes": scopes,
            "csrf": session.csrf,
            "expires_at": session.exp,
        }),
        200,
    ))
}

pub fn register(route: &mut Router) {
    route.get("/audit-log", list_audit_log);
    route.get("/usage", usage);
    route.get("/limits", limits);
}

/// Ungrouped console routes (no /v1 prefix). The orchestrator wires this
/// from routes/plain.rs.
pub fn register_plain(route: &mut Router) {
    route.post("/console/login", console_login);
    route.post("/console/logout", console_logout);
    route.get("/console/session", console_session);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn b64url_roundtrip_and_cursor() {
        assert_eq!(b64url_encode(b"1024"), "MTAyNA");
        assert!(matches!(b64url_decode("MTAyNA"), Some(ref v) if v == b"1024"));
        assert!(b64url_decode("MTAyNA==").is_none());
        assert!(b64url_decode("A").is_none());
        let key = [7u8; 32];
        let cursor = cursor_sign(&key, 42);
        assert!(matches!(cursor_parse(&key, &cursor), Ok(42)));
        assert!(cursor_parse(&key, "tampered.cursor").is_err());
        assert!(cursor_parse(&[9u8; 32], &cursor).is_err());
    }
}

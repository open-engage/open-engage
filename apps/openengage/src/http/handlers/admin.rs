//! admin handlers: audit-log listing (hash-chained, signed cursor),
//! usage summary, limits registry, and console session helpers
//! (login/logout/session). Ported from the axum `apps/api` admin_ops
//! routes and the `GET /v1/limits` handler in axum `lib.rs`.
//!
//! The /v1 endpoints register in the api group via `register`; the three
//! console endpoints are ungrouped web paths registered via
//! `register_plain` (wired by the orchestrator in routes/plain.rs).

use chrono::{DateTime, Utc};
use laravel::prelude::*;
use open_engage_contracts::codes;
use open_engage_domain::Scope;
use open_engage_engine::security as sec;
use open_engage_storage::security as store;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::problem_response;
use crate::http::auth::authorize;
use crate::services::{Services, services};

fn prob(status: u16, code: &str, title: &str, detail: &str) -> Response {
    problem_response(status, code, title, detail)
}

fn internal() -> Response {
    prob(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

fn invalid_payload() -> Response {
    prob(
        422,
        codes::INVALID_PAYLOAD,
        "Invalid payload",
        "Request body failed validation.",
    )
}

fn json_resp(value: Value, status: u16) -> Response {
    Response::new(Json(value)).with_status(status)
}

fn auth_problem(err: laravel::Error) -> Response {
    match err.status().as_u16() {
        401 => prob(401, codes::UNAUTHORIZED, "Unauthorized", &err.to_string()),
        403 => prob(
            403,
            codes::INSUFFICIENT_SCOPE,
            "Forbidden",
            &err.to_string(),
        ),
        _ => internal(),
    }
}

async fn svc_or_internal() -> Result<&'static Services, Response> {
    services().await.map_err(|_| internal())
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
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
                        out.push(hi * 16 + lo);
                        i += 3;
                    }
                    _ => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_param(request: &Request, name: &str) -> Option<String> {
    let query = request.uri().query()?;
    for pair in query.split('&') {
        let (key, value) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        if percent_decode(key) == name {
            return Some(percent_decode(value));
        }
    }
    None
}

/// `limit` query param: default 50, clamped 1..=200 (axum behaviour).
fn query_limit(request: &Request) -> Result<i64, Response> {
    match query_param(request, "limit") {
        None => Ok(50),
        Some(raw) => match raw.parse::<i64>() {
            Ok(n) => Ok(n.clamp(1, 200)),
            Err(_) => Err(invalid_payload()),
        },
    }
}

// ---------------------------------------------------------------------------
// Signed audit cursor (identical wire format to axum admin_ops:
// `{b64url(seq)}.{b64url(HMAC-SHA256(master_key, payload))}`, no padding).
// `base64` is not a direct dependency of this crate, so the URL-safe
// no-pad codec is implemented here.
// ---------------------------------------------------------------------------

const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn b64url_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64URL[(n >> 18) as usize & 63] as char);
        out.push(B64URL[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(B64URL[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(B64URL[n as usize & 63] as char);
        }
    }
    out
}

fn b64url_decode(text: &str) -> Option<Vec<u8>> {
    fn value(b: u8) -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some(u32::from(b - b'A')),
            b'a'..=b'z' => Some(u32::from(b - b'a' + 26)),
            b'0'..=b'9' => Some(u32::from(b - b'0' + 52)),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    }
    let bytes = text.as_bytes();
    if bytes.len() % 4 == 1 {
        return None;
    }
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len() * 3 / 4 + 3);
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        acc = (acc << 6) | value(b)?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

/// HMAC-SHA-256 built on `sha2` (the `hmac` crate is not an api dep).
fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let digest = Sha256::digest(key);
        block[..32].copy_from_slice(&digest);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let ipad: Vec<u8> = block.iter().map(|b| b ^ 0x36).collect();
    let opad: Vec<u8> = block.iter().map(|b| b ^ 0x5c).collect();
    let mut inner = Sha256::new();
    inner.update(&ipad);
    inner.update(msg);
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(&opad);
    outer.update(inner_hash);
    outer.finalize().to_vec()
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

async fn list_audit_log(request: Request) -> laravel::Result<Response> {
    if let Err(err) = authorize(&request, Scope::Read).await {
        return Ok(auth_problem(err));
    }
    let limit = match query_limit(&request) {
        Ok(n) => n,
        Err(resp) => return Ok(resp),
    };
    let svc = match svc_or_internal().await {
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

async fn usage(request: Request) -> laravel::Result<Response> {
    if let Err(err) = authorize(&request, Scope::Read).await {
        return Ok(auth_problem(err));
    }
    let svc = match svc_or_internal().await {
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

async fn limits(request: Request) -> laravel::Result<Response> {
    if let Err(err) = authorize(&request, Scope::Read).await {
        return Ok(auth_problem(err));
    }
    // Mirrors the axum lib.rs handler: serve the checked-in registry JSON.
    match serde_json::from_str::<Value>(open_engage_contracts::LIMITS_JSON) {
        Ok(v) => Ok(json_resp(v, 200)),
        Err(_) => Ok(internal()),
    }
}

// ---------------------------------------------------------------------------
// Console session (04 §2.2). Ungrouped web paths (/console/*).
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, laravel::validation::Validate)]
struct LoginForm {
    email: String,
    password: String,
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

fn parse_session_cookie(request: &Request) -> Option<String> {
    let raw = request.header("cookie")?;
    for part in raw.split(';') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("oe_session=") {
            return Some(v.to_string());
        }
    }
    None
}

fn unauthorized(detail: &str) -> Response {
    prob(401, codes::UNAUTHORIZED, "Unauthorized", detail)
}

async fn console_login(request: Request) -> laravel::Result<Response> {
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
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let email = form.email.trim().to_lowercase();
    let user = match store::find_user_by_email(&svc.pool, &email).await {
        Ok(u) => u,
        Err(_) => return Ok(internal()),
    };
    let (user_id, _user_email, password_hash, status) = match user {
        Some(u) => u,
        None => return Ok(unauthorized("Invalid email or password.")),
    };
    let password_ok = match &password_hash {
        Some(phc) => sec::verify_password(&form.password, phc),
        None => false,
    };
    if !password_ok || status != "active" {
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

async fn console_logout(request: Request) -> laravel::Result<Response> {
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    if let Some(cookie) = parse_session_cookie(&request)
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

async fn console_session(request: Request) -> laravel::Result<Response> {
    let svc = match svc_or_internal().await {
        Ok(s) => s,
        Err(resp) => return Ok(resp),
    };
    let cookie = match parse_session_cookie(&request) {
        Some(c) => c,
        None => return Ok(unauthorized("No console session.")),
    };
    let session = match sec::verify_session(&svc.config, &cookie) {
        Some(s) => s,
        None => return Ok(unauthorized("Invalid console session.")),
    };
    let user = match store::find_user_by_id(&svc.pool, session.user_id).await {
        Ok(u) => u,
        Err(_) => return Ok(internal()),
    };
    let user = match user {
        Some(u) => u,
        None => return Ok(unauthorized("Invalid console session.")),
    };
    if user.1 != "active" {
        return Ok(unauthorized("Invalid console session."));
    }
    let role = match store::user_role(&svc.pool, session.user_id).await {
        Ok(r) => r,
        Err(_) => return Ok(internal()),
    };
    Ok(json_resp(
        json!({
            "user_id": session.user_id.to_string(),
            "email": user.0,
            "role": role,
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

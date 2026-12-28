//! CARD-010 admin ops: audit-log listing (hash-chained, signed cursor),
//! usage summary, and console session helpers (login/logout/session).
//! Console routes here are the CARD-011 wiring seam: the dashboard worker
//! reuses these handlers rather than re-registering the paths.

// ProblemDetails is the house error type (same pattern as lib.rs).
#![allow(clippy::result_large_err)]

use axum::extract::rejection::FormRejection;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::{Form, Json, Router};
use chrono::{DateTime, Utc};
use open_engage_contracts::{codes, ProblemDetails};
use open_engage_domain::Scope;
use open_engage_engine::security as sec;
use open_engage_storage::security as store;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{authenticate, require_scope, AppState};

fn problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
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

fn b64url(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn cursor_sign(master_key: &[u8], seq: i64) -> String {
    let payload = b64url(seq.to_string().as_bytes());
    let sig = b64url(&hmac_sha256(master_key, payload.as_bytes()));
    format!("{payload}.{sig}")
}

fn cursor_parse(master_key: &[u8], cursor: &str) -> Result<i64, ProblemDetails> {
    let invalid = || {
        problem(
            422,
            codes::INVALID_CURSOR,
            "Invalid cursor",
            "The pagination cursor is invalid.",
        )
    };
    let (payload, sig) = cursor.split_once('.').ok_or_else(invalid)?;
    let expected = b64url(&hmac_sha256(master_key, payload.as_bytes()));
    let eq: bool = subtle::ConstantTimeEq::ct_eq(expected.as_bytes(), sig.as_bytes()).into();
    if !eq {
        return Err(invalid());
    }
    use base64::Engine;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| invalid())?;
    let text = String::from_utf8(raw).map_err(|_| invalid())?;
    text.parse::<i64>().map_err(|_| invalid())
}

#[derive(Debug, Deserialize)]
struct AuditQuery {
    event_type: Option<String>,
    action: Option<String>,
    actor_type: Option<String>,
    subject_type: Option<String>,
    resource_type: Option<String>,
    subject_id: Option<String>,
    resource_id: Option<String>,
    from: Option<String>,
    to: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
}

fn parse_ts(v: &Option<String>, field: &str) -> Result<Option<DateTime<Utc>>, ProblemDetails> {
    match v {
        None => Ok(None),
        Some(s) => DateTime::parse_from_rfc3339(s)
            .map(|d| Some(d.with_timezone(&Utc)))
            .map_err(|_| {
                problem(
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
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let before_seq = match &q.cursor {
        Some(c) => Some(cursor_parse(&state.config.master_key, c)?),
        None => None,
    };
    let filter = store::AuditFilter {
        // Canonical DDL names win; CARD-010 action/resource_* are aliases.
        event_type: q.event_type.clone().or_else(|| q.action.clone()),
        actor_type: q.actor_type.clone(),
        subject_type: q.subject_type.clone().or_else(|| q.resource_type.clone()),
        subject_id: q.subject_id.clone().or_else(|| q.resource_id.clone()),
        from: parse_ts(&q.from, "from")?,
        to: parse_ts(&q.to, "to")?,
        before_seq,
        limit,
    };
    let rows = store::list_audit(&state.pool, &filter)
        .await
        .map_err(|_| crate::internal())?;
    let next_cursor = if (rows.len() as i64) >= limit {
        rows.last()
            .map(|r| json!(cursor_sign(&state.config.master_key, r.seq)))
            .unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let data: Vec<Value> = rows.iter().map(audit_json).collect();
    Ok(Json(json!({"data": data, "next_cursor": next_cursor})))
}

async fn usage(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ProblemDetails> {
    let principal = authenticate(&state, &headers).await?;
    require_scope(&principal, Scope::Read)?;
    let rows = store::usage_summary(&state.pool)
        .await
        .map_err(|_| crate::internal())?;
    let profiles_total = store::count_profiles(&state.pool)
        .await
        .map_err(|_| crate::internal())?;
    let events_total = store::count_events(&state.pool)
        .await
        .map_err(|_| crate::internal())?;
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
    Ok(Json(json!({
        "counters": counters,
        "profiles_total": profiles_total,
        "events_total": events_total,
    })))
}

// ---------------------------------------------------------------------------
// Console session (04 §2.2). Dashboard worker (CARD-011) mounts pages;
// session plumbing lives here.
// WIRING NOTE: /console/login, /console/logout, /console/session are
// registered below — CARD-011 must reuse these handlers, not re-add them.
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct LoginForm {
    email: String,
    password: String,
}

fn dev_mode() -> bool {
    std::env::var("OPENENGAGE_DEV_MODE")
        .map(|v| v == "true")
        .unwrap_or(false)
}

fn session_cookie_value(state: &AppState, cookie_value: &str) -> String {
    let secure = if dev_mode() { "" } else { "; Secure" };
    let _ = state;
    format!("oe_session={cookie_value}; HttpOnly{secure}; SameSite=Lax; Path=/; Max-Age=43200")
}

fn parse_session_cookie(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("cookie")?.to_str().ok()?;
    for part in raw.split(';') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("oe_session=") {
            return Some(v.to_string());
        }
    }
    None
}

async fn console_login(
    State(state): State<AppState>,
    form: Result<Form<LoginForm>, FormRejection>,
) -> Result<axum::response::Response, ProblemDetails> {
    let Form(form) = form.map_err(|_| {
        problem(
            415,
            "unsupported_media_type",
            "Unsupported Media Type",
            "Expected application/x-www-form-urlencoded.",
        )
    })?;
    let email = form.email.trim().to_lowercase();
    let unauthorized = || {
        problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "Invalid email or password.",
        )
    };
    let user = store::find_user_by_email(&state.pool, &email)
        .await
        .map_err(|_| crate::internal())?;
    let Some((user_id, _user_email, password_hash, status)) = user else {
        return Err(unauthorized());
    };
    let password_ok = match &password_hash {
        Some(phc) => sec::verify_password(&form.password, phc),
        None => false,
    };
    if !password_ok || status != "active" {
        let _ = sec::record_audit(
            &state.pool,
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
        return Err(unauthorized());
    }
    let role = store::user_role(&state.pool, user_id)
        .await
        .map_err(|_| crate::internal())?;
    let _ = store::touch_last_login(&state.pool, user_id).await;
    let _ = sec::record_audit(
        &state.pool,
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
    let (cookie_value, _csrf) = sec::sign_session(&state.config, user_id);
    use axum::response::IntoResponse;
    let mut resp = Json(json!({"user_id": user_id.to_string(), "role": role})).into_response();
    resp.headers_mut().insert(
        "set-cookie",
        session_cookie_value(&state, &cookie_value)
            .parse()
            .map_err(|_| crate::internal())?,
    );
    Ok(resp)
}

async fn console_logout(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ProblemDetails> {
    if let Some(cookie) = parse_session_cookie(&headers) {
        if let Some(session) = sec::verify_session(&state.config, &cookie) {
            let csrf_header = headers
                .get("x-csrf-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let eq: bool =
                subtle::ConstantTimeEq::ct_eq(csrf_header.as_bytes(), session.csrf.as_bytes())
                    .into();
            if !eq {
                return Err(problem(
                    403,
                    codes::FORBIDDEN,
                    "Forbidden",
                    "CSRF token mismatch.",
                ));
            }
            let _ = sec::record_audit(
                &state.pool,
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
    }
    Ok(Json(json!({"ok": true})))
}

async fn console_session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ProblemDetails> {
    let cookie = parse_session_cookie(&headers).ok_or_else(|| {
        problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "No console session.",
        )
    })?;
    let session = sec::verify_session(&state.config, &cookie).ok_or_else(|| {
        problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "Invalid console session.",
        )
    })?;
    let user = store::find_user_by_id(&state.pool, session.user_id)
        .await
        .map_err(|_| crate::internal())?
        .ok_or_else(|| {
            problem(
                401,
                codes::UNAUTHORIZED,
                "Unauthorized",
                "Invalid console session.",
            )
        })?;
    if user.1 != "active" {
        return Err(problem(
            401,
            codes::UNAUTHORIZED,
            "Unauthorized",
            "Invalid console session.",
        ));
    }
    let role = store::user_role(&state.pool, session.user_id)
        .await
        .map_err(|_| crate::internal())?;
    Ok(Json(json!({
        "user_id": session.user_id.to_string(),
        "email": user.0,
        "role": role,
        "csrf": session.csrf,
        "expires_at": session.exp,
    })))
}

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
        .route("/v1/audit-log", axum::routing::get(list_audit_log))
        .route("/v1/usage", axum::routing::get(usage))
        .route("/console/login", axum::routing::post(console_login))
        .route("/console/logout", axum::routing::post(console_logout))
        .route("/console/session", axum::routing::get(console_session))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn test_config() -> Arc<open_engage_contracts::Config> {
        Arc::new(open_engage_contracts::Config {
            database_url: String::new(),
            master_key: vec![7u8; 32],
            pii_hash_key: vec![9u8; 32],
            kdl_dsn: None,
            export_dir: String::new(),
            http_addr: "127.0.0.1:0".to_string(),
            metrics_public: false,
            allow_insecure_webhooks: true,
        })
    }

    fn bearer(raw: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("authorization", format!("Bearer {raw}").parse().unwrap());
        h
    }

    async fn seed_key(pool: &sqlx::PgPool, raw: &str, scopes: &[&str]) {
        let ids: Vec<String> = scopes.iter().map(|s| s.to_string()).collect();
        sqlx::query(
            "INSERT INTO app.api_keys (name, key_prefix, key_hash, scopes, status) \
             VALUES ('test', $1, $2, $3, 'active')",
        )
        .bind(&raw[..12.min(raw.len())])
        .bind(crate::hash_api_key(raw))
        .bind(&ids)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn audit_log_scope_filter_and_cursor() {
        let Some(db) = open_engage_testkit::TestDb::fresh().await.unwrap() else {
            return;
        };
        let state = AppState {
            pool: db.pool.clone(),
            config: test_config(),
        };
        seed_key(&db.pool, "oe_test_readkey3", &["read"]).await;
        seed_key(&db.pool, "oe_test_ingestkey", &["ingest:write"]).await;
        for i in 0..3 {
            sec::record_audit(
                &db.pool,
                store::NewAudit {
                    event_type: "segment.updated".to_string(),
                    actor_type: "api_key".to_string(),
                    actor_id: Some("api_key:test".to_string()),
                    subject_type: Some("segment".to_string()),
                    subject_id: Some("seg-1".to_string()),
                    payload: json!({"i": i}),
                },
            )
            .await
            .unwrap();
        }

        // ingest-only key -> 403.
        let denied = list_audit_log(
            State(state.clone()),
            bearer("oe_test_ingestkey"),
            Query(AuditQuery {
                event_type: None,
                action: None,
                actor_type: None,
                subject_type: None,
                resource_type: None,
                subject_id: None,
                resource_id: None,
                from: None,
                to: None,
                limit: None,
                cursor: None,
            }),
        )
        .await;
        assert_eq!(denied.unwrap_err().status, 403);

        // read key, limit 2 -> page + cursor; follow cursor -> remainder.
        let Json(page1) = list_audit_log(
            State(state.clone()),
            bearer("oe_test_readkey3"),
            Query(AuditQuery {
                event_type: Some("segment.updated".to_string()),
                action: None,
                actor_type: None,
                subject_type: None,
                resource_type: None,
                subject_id: None,
                resource_id: None,
                from: None,
                to: None,
                limit: Some(2),
                cursor: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(page1["data"].as_array().unwrap().len(), 2);
        let cursor = page1["next_cursor"].as_str().unwrap().to_string();
        let Json(page2) = list_audit_log(
            State(state.clone()),
            bearer("oe_test_readkey3"),
            Query(AuditQuery {
                event_type: None,
                action: None,
                actor_type: None,
                subject_type: None,
                resource_type: None,
                subject_id: None,
                resource_id: None,
                from: None,
                to: None,
                limit: Some(2),
                cursor: Some(cursor),
            }),
        )
        .await
        .unwrap();
        assert_eq!(page2["data"].as_array().unwrap().len(), 1);

        // Tampered cursor -> 422 invalid_cursor.
        let bad = list_audit_log(
            State(state.clone()),
            bearer("oe_test_readkey3"),
            Query(AuditQuery {
                event_type: None,
                action: None,
                actor_type: None,
                subject_type: None,
                resource_type: None,
                subject_id: None,
                resource_id: None,
                from: None,
                to: None,
                limit: None,
                cursor: Some("tampered.cursor".to_string()),
            }),
        )
        .await;
        let err = bad.unwrap_err();
        assert_eq!(err.status, 422);
        assert_eq!(err.code, codes::INVALID_CURSOR);
        db.teardown().await;
    }

    #[tokio::test]
    async fn console_login_session_flow() {
        let Some(db) = open_engage_testkit::TestDb::fresh().await.unwrap() else {
            return;
        };
        let state = AppState {
            pool: db.pool.clone(),
            config: test_config(),
        };
        // Fix dev-mode cookies for the test (no Secure requirement either way).
        let phc = sec::hash_password("correct horse battery staple").unwrap();
        let (user_id,): (uuid::Uuid,) = sqlx::query_as(
            "INSERT INTO app.users (email, password_hash, status) \
             VALUES ('owner@example.com', $1, 'active') RETURNING user_id",
        )
        .bind(&phc)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO app.roles (user_id, role) VALUES ($1,'owner')")
            .bind(user_id)
            .execute(&db.pool)
            .await
            .unwrap();

        // Wrong password -> 401, no cookie.
        let bad = console_login(
            State(state.clone()),
            Ok(Form(LoginForm {
                email: "owner@example.com".to_string(),
                password: "wrong password value".to_string(),
            })),
        )
        .await;
        assert_eq!(bad.unwrap_err().status, 401);

        // Correct -> 200 + oe_session cookie; cookie verifies via engine.
        let resp = console_login(
            State(state.clone()),
            Ok(Form(LoginForm {
                email: "Owner@Example.com".to_string(),
                password: "correct horse battery staple".to_string(),
            })),
        )
        .await
        .unwrap();
        let set_cookie = resp
            .headers()
            .get("set-cookie")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(set_cookie.starts_with("oe_session="));
        let cookie_value = set_cookie
            .strip_prefix("oe_session=")
            .unwrap()
            .split(';')
            .next()
            .unwrap();
        let session = sec::verify_session(&state.config, cookie_value).unwrap();
        assert_eq!(session.user_id, user_id);

        // Session endpoint with the cookie -> principal JSON.
        let mut headers = HeaderMap::new();
        headers.insert(
            "cookie",
            format!("oe_session={cookie_value}").parse().unwrap(),
        );
        let Json(principal) = console_session(State(state.clone()), headers)
            .await
            .unwrap();
        assert_eq!(principal["role"], "owner");
        assert_eq!(principal["user_id"], user_id.to_string());
        db.teardown().await;
    }
}

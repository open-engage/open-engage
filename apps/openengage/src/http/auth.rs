//! API key + console-session authentication (04 §2.1–2.3, single org).
//!
//! API keys: format `oe_(live|test)_[A-Za-z0-9_]{8,64}`; only the SHA-256
//! hex of the full key is stored. A key's effective scopes are
//! `creator role ceiling AND key scopes`; a key whose creator has no role
//! (or is disabled) is rejected with the same generic 401 as an unknown key.
//! `X-Write-Key` and HTTP Basic are accepted only on ingest endpoints.
//!
//! Console sessions: `oe_session` is an HMAC-signed payload (see
//! `open_engage_engine::security::verify_session`); mutating requests must
//! echo the session CSRF token in `X-CSRF-Token`.

use laravel::prelude::*;
use open_engage_contracts::codes;
use open_engage_domain::{Role, Scope};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use super::throttle::SlidingWindowLimiter;
use crate::services::services;

/// Paths where `X-Write-Key` and HTTP Basic are accepted in addition to
/// `Authorization: Bearer` (04 §2.1.2 step 1).
pub const INGEST_PATHS: [&str; 7] = [
    "/v1/identify",
    "/v1/track",
    "/v1/page",
    "/v1/screen",
    "/v1/group",
    "/v1/alias",
    "/v1/batch",
];

#[derive(Debug, Clone)]
pub struct Principal {
    pub api_key_id: Uuid,
    /// Audit actor label: `api_key:<id>` for API keys, `user:<id>` for
    /// console sessions.
    pub actor: String,
    pub scopes: Vec<Scope>,
}

/// Typed authentication failure; mapped to Problem Details by the handler
/// helpers (`auth_problem` / `req_auth_problem` / `pd_auth_problem`).
#[derive(Debug, Clone)]
pub struct AuthError {
    pub status: u16,
    pub code: &'static str,
    pub detail: String,
    /// Seconds for the `Retry-After` header on 429 throttles.
    pub retry_after: Option<u64>,
}

impl AuthError {
    fn new(status: u16, code: &'static str, detail: impl Into<String>) -> Self {
        AuthError {
            status,
            code,
            detail: detail.into(),
            retry_after: None,
        }
    }
    pub fn missing_credentials() -> Self {
        Self::new(
            401,
            codes::MISSING_CREDENTIALS,
            "An API key is required in the Authorization header (or X-Write-Key on ingest endpoints).",
        )
    }
    pub fn invalid_api_key() -> Self {
        Self::new(
            401,
            codes::INVALID_API_KEY,
            "The supplied API key is unknown, expired or revoked.",
        )
    }
    pub fn insufficient_scope(scope: Scope) -> Self {
        Self::new(
            403,
            codes::INSUFFICIENT_SCOPE,
            format!(
                "The API key is missing the required scope '{}'.",
                scope.as_str()
            ),
        )
    }
    pub fn csrf() -> Self {
        Self::new(403, codes::FORBIDDEN, "CSRF token mismatch.")
    }
    pub fn internal() -> Self {
        Self::new(500, "internal_error", "internal error")
    }
    pub fn rate_limited(retry_after: u64) -> Self {
        let mut e = Self::new(
            429,
            codes::RATE_LIMITED,
            "Too many failed authentication attempts. Retry later.",
        );
        e.retry_after = Some(retry_after);
        e
    }
}

/// Failed-authentication throttles (01 §14.3): 20 failures / 5 min per key
/// prefix, 100 / 5 min per client IP.
const AUTH_FAILURE_WINDOW_SECS: u64 = 300;
pub const API_KEY_PREFIX_FAILURE_LIMIT: usize = 20;
pub const API_KEY_IP_FAILURE_LIMIT: usize = 100;
static KEY_PREFIX_FAILURES: std::sync::LazyLock<SlidingWindowLimiter> =
    std::sync::LazyLock::new(|| {
        SlidingWindowLimiter::new(API_KEY_PREFIX_FAILURE_LIMIT, AUTH_FAILURE_WINDOW_SECS)
    });
static KEY_IP_FAILURES: std::sync::LazyLock<SlidingWindowLimiter> =
    std::sync::LazyLock::new(|| {
        SlidingWindowLimiter::new(API_KEY_IP_FAILURE_LIMIT, AUTH_FAILURE_WINDOW_SECS)
    });

fn client_ip(request: &Request) -> String {
    request.ip().to_string()
}

/// Throttle key for the first 12 characters of a presented key (the spec
/// "key prefix"); malformed keys are still bucketed by their first chars.
fn presented_prefix(raw: &str) -> String {
    raw.chars().take(12).collect()
}

fn check_key_throttle(prefix: &str, ip: &str) -> Result<(), AuthError> {
    if let Err(retry) = KEY_PREFIX_FAILURES.check(prefix) {
        return Err(AuthError::rate_limited(retry));
    }
    if let Err(retry) = KEY_IP_FAILURES.check(ip) {
        return Err(AuthError::rate_limited(retry));
    }
    Ok(())
}

async fn record_key_failure(prefix: Option<&str>, ip: &str) {
    let count = prefix.map(|p| KEY_PREFIX_FAILURES.record(p));
    KEY_IP_FAILURES.record(ip);
    // One aggregated audit entry when the threshold trips (not per request).
    if count == Some(API_KEY_PREFIX_FAILURE_LIMIT)
        && let Some(prefix) = prefix
        && let Ok(svc) = services().await
    {
        let _ = open_engage_engine::security::record_audit(
            &svc.pool,
            open_engage_storage::security::NewAudit {
                event_type: "api_key.auth_failed".to_string(),
                actor_type: "system".to_string(),
                actor_id: None,
                subject_type: Some("api_key".to_string()),
                subject_id: Some(prefix.to_string()),
                payload: serde_json::json!({
                    "key_prefix": prefix,
                    "failures": API_KEY_PREFIX_FAILURE_LIMIT,
                    "window_seconds": AUTH_FAILURE_WINDOW_SECS,
                }),
            },
        )
        .await;
    }
}

pub fn hash_api_key(raw: &str) -> String {
    hex::encode(Sha256::digest(raw.as_bytes()))
}

/// `^oe_(live|test)_[A-Za-z0-9_]{8,64}$` (04 §2.1.1).
pub fn valid_api_key_format(raw: &str) -> bool {
    let Some(secret) = raw
        .strip_prefix("oe_live_")
        .or_else(|| raw.strip_prefix("oe_test_"))
    else {
        return false;
    };
    (8..=64).contains(&secret.len())
        && secret
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

enum KeyExtraction {
    Missing,
    Key(String),
    Invalid,
}

fn extract_from_parts(
    path: &str,
    authorization: Option<&str>,
    x_write_key: Option<&str>,
) -> KeyExtraction {
    let ingest = INGEST_PATHS.contains(&path);
    if let Some(auth) = authorization {
        let auth = auth.trim();
        if auth
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("bearer "))
        {
            let token = auth[7..].trim();
            if token.is_empty() {
                return KeyExtraction::Invalid;
            }
            return KeyExtraction::Key(token.to_string());
        }
        if auth
            .get(..6)
            .is_some_and(|p| p.eq_ignore_ascii_case("basic "))
        {
            // Basic is ignored outside ingest endpoints.
            if !ingest {
                return KeyExtraction::Missing;
            }
            use base64::Engine;
            let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(auth[6..].trim())
            else {
                return KeyExtraction::Invalid;
            };
            let text = String::from_utf8_lossy(&decoded);
            let username = text.split(':').next().unwrap_or("").trim();
            if username.is_empty() {
                return KeyExtraction::Invalid;
            }
            return KeyExtraction::Key(username.to_string());
        }
        // Any other Authorization scheme is malformed.
        return KeyExtraction::Invalid;
    }
    if ingest && let Some(value) = x_write_key {
        let key = value.trim();
        if key.is_empty() {
            return KeyExtraction::Invalid;
        }
        return KeyExtraction::Key(key.to_string());
    }
    KeyExtraction::Missing
}

fn extract_key(request: &Request) -> KeyExtraction {
    extract_from_parts(
        request.path(),
        request.header("authorization"),
        request.header("x-write-key"),
    )
}

pub async fn authenticate(request: &Request) -> Result<Principal, AuthError> {
    let ip = client_ip(request);
    match extract_key(request) {
        KeyExtraction::Key(raw) => {
            let prefix = presented_prefix(&raw);
            check_key_throttle(&prefix, &ip)?;
            match authenticate_raw(&raw).await {
                Ok(principal) => {
                    // A successful authentication resets the per-prefix window.
                    KEY_PREFIX_FAILURES.reset(&prefix);
                    Ok(principal)
                }
                Err(e) if e.status == 401 => {
                    record_key_failure(Some(&prefix), &ip).await;
                    Err(e)
                }
                Err(e) => Err(e),
            }
        }
        KeyExtraction::Invalid => {
            check_key_throttle(&presented_prefix("<malformed>"), &ip)?;
            record_key_failure(None, &ip).await;
            Err(AuthError::invalid_api_key())
        }
        KeyExtraction::Missing => match authenticate_session(request).await? {
            Some(principal) => Ok(principal),
            None => {
                if let Err(retry) = KEY_IP_FAILURES.check(&ip) {
                    return Err(AuthError::rate_limited(retry));
                }
                Err(AuthError::missing_credentials())
            }
        },
    }
}

/// Effective scopes for an API key: the creator role's ceiling AND the
/// scopes stored on the key (04 §2.1.2 step 5).
pub fn effective_scopes(role: Role, key_scopes: &[String]) -> Vec<Scope> {
    key_scopes
        .iter()
        .filter_map(|s| Scope::parse(s))
        .filter(|scope| role.allows(*scope))
        .collect()
}

/// Apply stored per-role capability overrides (`app.role_permissions`) to a
/// scope set. Owners are uneditable and keep the full ceiling. The three
/// Admin-family capabilities (author / dlq_retry / admin) share the Admin
/// scope: it is removed only when all three are explicitly disabled, and
/// granted when any is explicitly enabled. Finer DLQ gating lives in the
/// DLQ handlers via `role_capability`.
pub fn apply_role_overrides(
    role: Role,
    scopes: Vec<Scope>,
    row: Option<&serde_json::Value>,
) -> Vec<Scope> {
    if role == Role::Owner {
        return scopes;
    }
    let Some(row) = row else {
        return scopes;
    };
    let cap = |key: &str| row.get(key).and_then(serde_json::Value::as_bool);
    let mut out = scopes;
    let apply = |out: &mut Vec<Scope>, scope: Scope, value: Option<bool>| match value {
        Some(true) => {
            if !out.contains(&scope) {
                out.push(scope);
            }
        }
        Some(false) => out.retain(|s| *s != scope),
        None => {}
    };
    apply(&mut out, Scope::Read, cap("can_read"));
    apply(&mut out, Scope::ImportManage, cap("can_import"));
    apply(&mut out, Scope::PrivacyErase, cap("can_privacy_erase"));
    let author = cap("can_author");
    let dlq = cap("can_dlq_retry");
    let admin = cap("can_admin");
    if author == Some(false) && dlq == Some(false) && admin == Some(false) {
        out.retain(|s| *s != Scope::Admin);
    } else if author == Some(true) || dlq == Some(true) || admin == Some(true) {
        if !out.contains(&Scope::Admin) {
            out.push(Scope::Admin);
        }
    }
    out
}

/// Effective scopes for a console session user (role ceiling + overrides).
pub async fn effective_role_scopes(pool: &sqlx::PgPool, role: Role) -> Vec<Scope> {
    if role == Role::Owner {
        return role.scopes();
    }
    let rows = open_engage_storage::workflows::list_role_permissions(pool)
        .await
        .unwrap_or_default();
    let row = rows
        .iter()
        .find(|r| r.get("role").and_then(serde_json::Value::as_str) == Some(role.as_str()));
    apply_role_overrides(role, role.scopes(), row)
}

/// Effective scopes for an API key (key scopes ∩ role ceiling + overrides
/// of the creator's current role).
pub async fn effective_key_scopes(
    pool: &sqlx::PgPool,
    role: Role,
    key_scopes: &[String],
) -> Vec<Scope> {
    if role == Role::Owner {
        return effective_scopes(role, key_scopes);
    }
    let rows = open_engage_storage::workflows::list_role_permissions(pool)
        .await
        .unwrap_or_default();
    let row = rows
        .iter()
        .find(|r| r.get("role").and_then(serde_json::Value::as_str) == Some(role.as_str()));
    apply_role_overrides(role, effective_scopes(role, key_scopes), row)
}

/// Whether a stored role capability is explicitly disabled by an override.
pub async fn role_capability_denied(pool: &sqlx::PgPool, role: Role, key: &str) -> bool {
    if role == Role::Owner {
        return false;
    }
    let rows = open_engage_storage::workflows::list_role_permissions(pool)
        .await
        .unwrap_or_default();
    rows.iter()
        .find(|r| r.get("role").and_then(serde_json::Value::as_str) == Some(role.as_str()))
        .and_then(|r| r.get(key))
        .and_then(serde_json::Value::as_bool)
        == Some(false)
}

pub async fn authenticate_raw(raw: &str) -> Result<Principal, AuthError> {
    if !valid_api_key_format(raw) {
        return Err(AuthError::invalid_api_key());
    }
    let svc = services().await.map_err(|_| AuthError::internal())?;
    let hash = hash_api_key(raw);
    type ApiKeyRow = (
        Uuid,
        String,
        Vec<String>,
        Option<Uuid>,
        String,
        Option<chrono::DateTime<chrono::Utc>>,
    );
    let row: Option<ApiKeyRow> = sqlx::query_as(
        "SELECT api_key_id, key_hash, scopes, created_by, status, expires_at \
         FROM app.api_keys WHERE key_hash = $1",
    )
    .bind(&hash)
    .fetch_optional(&svc.pool)
    .await
    .map_err(|_| AuthError::internal())?;
    let invalid = || AuthError::invalid_api_key();
    let (id, stored_hash, scopes, created_by, status, expires_at) = row.ok_or_else(invalid)?;
    // Constant-time digest check (defence in depth over the indexed lookup).
    let eq: bool = stored_hash.as_bytes().ct_eq(hash.as_bytes()).into();
    if !eq || status != "active" {
        return Err(invalid());
    }
    if let Some(exp) = expires_at
        && exp <= chrono::Utc::now()
    {
        return Err(invalid());
    }
    // Creator must still exist (active user with a single-org role).
    let creator = created_by.ok_or_else(invalid)?;
    let user = open_engage_storage::security::find_console_user(&svc.pool, creator)
        .await
        .map_err(|_| AuthError::internal())?;
    let Some(user) = user else {
        return Err(invalid());
    };
    if user.status != "active" {
        return Err(invalid());
    }
    let role = user
        .role
        .as_deref()
        .and_then(Role::parse)
        .ok_or_else(invalid)?;
    // Debounced last_used_at (at most one write per key per 60 s).
    let _ = sqlx::query(
        "UPDATE app.api_keys SET last_used_at = clock_timestamp() \
         WHERE api_key_id = $1 \
           AND (last_used_at IS NULL OR last_used_at < clock_timestamp() - interval '60 seconds')",
    )
    .bind(id)
    .execute(&svc.pool)
    .await;
    Ok(Principal {
        api_key_id: id,
        actor: format!("api_key:{id}"),
        scopes: effective_key_scopes(&svc.pool, role, &scopes).await,
    })
}

/// `oe_session` cookie value: the framework cookie jar first, then the raw
/// header (the cookie is self-signed, not encrypted).
pub fn session_cookie(request: &Request) -> Option<String> {
    if let Some(v) = request.cookie("oe_session") {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let raw = request.header("cookie")?;
    raw.split(';').find_map(|part| {
        part.trim()
            .strip_prefix("oe_session=")
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    })
}

/// Console-session authentication for browser (dashboard) calls to /v1:
/// the self-signed `oe_session` cookie maps the user's current role to its
/// scope ceiling; mutating methods must present the session CSRF token.
/// API keys remain the machine credential and are tried first.
async fn authenticate_session(request: &Request) -> Result<Option<Principal>, AuthError> {
    let Some(cookie) = session_cookie(request) else {
        return Ok(None);
    };
    let svc = services().await.map_err(|_| AuthError::internal())?;
    let Some(session) = open_engage_engine::security::verify_session(&svc.config, &cookie) else {
        return Err(AuthError::invalid_api_key());
    };
    let user = open_engage_storage::security::find_console_user(&svc.pool, session.user_id)
        .await
        .map_err(|_| AuthError::internal())?;
    let Some(user) = user else {
        return Err(AuthError::invalid_api_key());
    };
    if user.status != "active" {
        return Err(AuthError::invalid_api_key());
    }
    let method = request.method().as_str();
    if !matches!(method, "GET" | "HEAD" | "OPTIONS") {
        let header = request.header("x-csrf-token").unwrap_or_default();
        let eq: bool = header.as_bytes().ct_eq(session.csrf.as_bytes()).into();
        if !eq {
            return Err(AuthError::csrf());
        }
    }
    let role = user
        .role
        .as_deref()
        .and_then(Role::parse)
        .ok_or_else(AuthError::invalid_api_key)?;
    Ok(Some(Principal {
        api_key_id: Uuid::nil(),
        actor: format!("user:{}", session.user_id),
        scopes: effective_role_scopes(&svc.pool, role).await,
    }))
}

fn raw_header<'a>(headers: &'a laravel::http::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Authenticate a raw-header request (the multipart import-create path
/// consumes the body outside the framework `Request` extractor, so it
/// cannot use the normal middleware helpers). Accepts an API key (Bearer or
/// X-Write-Key) or a browser console session cookie plus CSRF header, then
/// enforces `scope` with the same role/scope rules as `/v1` requests.
pub async fn authorize_raw_headers(
    headers: &laravel::http::HeaderMap,
    scope: Scope,
) -> Result<Principal, AuthError> {
    if let Some(auth) = raw_header(headers, "authorization").map(str::trim) {
        if auth
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("bearer "))
        {
            let token = auth[7..].trim();
            if token.is_empty() {
                return Err(AuthError::invalid_api_key());
            }
            let principal = authenticate_raw(token).await?;
            require_scope(&principal, scope)?;
            return Ok(principal);
        }
        return Err(AuthError::invalid_api_key());
    }
    if let Some(raw) = raw_header(headers, "x-write-key")
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        let principal = authenticate_raw(raw).await?;
        require_scope(&principal, scope)?;
        return Ok(principal);
    }
    let cookie = raw_header(headers, "cookie").unwrap_or("");
    let cookie = cookie.split(';').find_map(|part| {
        part.trim()
            .strip_prefix("oe_session=")
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    });
    let Some(cookie) = cookie else {
        return Err(AuthError::missing_credentials());
    };
    let svc = services().await.map_err(|_| AuthError::internal())?;
    let Some(session) = open_engage_engine::security::verify_session(&svc.config, &cookie) else {
        return Err(AuthError::invalid_api_key());
    };
    let csrf = raw_header(headers, "x-csrf-token").unwrap_or("");
    let eq: bool = csrf.as_bytes().ct_eq(session.csrf.as_bytes()).into();
    if !eq {
        return Err(AuthError::csrf());
    }
    let user = open_engage_storage::security::find_console_user(&svc.pool, session.user_id)
        .await
        .map_err(|_| AuthError::internal())?;
    let Some(user) = user else {
        return Err(AuthError::invalid_api_key());
    };
    if user.status != "active" {
        return Err(AuthError::invalid_api_key());
    }
    let role = user
        .role
        .as_deref()
        .and_then(Role::parse)
        .ok_or_else(AuthError::invalid_api_key)?;
    let principal = Principal {
        api_key_id: Uuid::nil(),
        actor: format!("user:{}", session.user_id),
        scopes: effective_role_scopes(&svc.pool, role).await,
    };
    require_scope(&principal, scope)?;
    Ok(principal)
}

pub fn require_scope(p: &Principal, scope: Scope) -> Result<(), AuthError> {
    if p.scopes.contains(&scope) {
        Ok(())
    } else {
        Err(AuthError::insufficient_scope(scope))
    }
}

/// Authenticate + require one scope in a single call (handler helper).
pub async fn authorize(request: &Request, scope: Scope) -> Result<Principal, AuthError> {
    let principal = authenticate(request).await?;
    require_scope(&principal, scope)?;
    Ok(principal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_format_matches_spec_regex() {
        assert!(valid_api_key_format(
            "oe_live_7Qm2x8Vb1Nc4Rt6Yz9Ka3Ld5Pw8Ss0Uf2Hj"
        ));
        assert!(valid_api_key_format("oe_test_abcdefgh"));
        assert!(valid_api_key_format(&format!("oe_live_{}", "a".repeat(64))));
        assert!(!valid_api_key_format(&format!(
            "oe_live_{}",
            "a".repeat(65)
        )));
        assert!(!valid_api_key_format("oe_live_short"));
        assert!(!valid_api_key_format("oe_prod_abcdefgh"));
        assert!(!valid_api_key_format("oe_live_abcdefgh-"));
        assert!(!valid_api_key_format("oe_ingest_demo_key_0001"));
        assert!(!valid_api_key_format(""));
    }

    #[test]
    fn auth_extraction_precedence_and_scoping() {
        let hut = |r: KeyExtraction| match r {
            KeyExtraction::Key(k) => k,
            KeyExtraction::Missing => "<missing>".to_string(),
            KeyExtraction::Invalid => "<invalid>".to_string(),
        };
        // Bearer wins over X-Write-Key on any path.
        assert_eq!(
            hut(extract_from_parts(
                "/v1/track",
                Some("Bearer oe_live_aaaaaaaa"),
                Some("oe_live_bbbbbbbb")
            )),
            "oe_live_aaaaaaaa"
        );
        // X-Write-Key accepted on ingest, ignored elsewhere.
        assert_eq!(
            hut(extract_from_parts(
                "/v1/track",
                None,
                Some("oe_live_aaaaaaaa")
            )),
            "oe_live_aaaaaaaa"
        );
        assert_eq!(
            hut(extract_from_parts(
                "/v1/segments",
                None,
                Some("oe_live_aaaaaaaa")
            )),
            "<missing>"
        );
        // Basic: username before ':', ingest only.
        let basic = format!(
            "Basic {}",
            base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                b"oe_live_aaaaaaaa:"
            )
        );
        assert_eq!(
            hut(extract_from_parts("/v1/identify", Some(&basic), None)),
            "oe_live_aaaaaaaa"
        );
        assert_eq!(
            hut(extract_from_parts("/v1/segments", Some(&basic), None)),
            "<missing>"
        );
        let malformed = format!(
            "Basic {}",
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b":secret")
        );
        assert_eq!(
            hut(extract_from_parts("/v1/identify", Some(&malformed), None)),
            "<invalid>"
        );
        assert_eq!(
            hut(extract_from_parts("/v1/identify", Some("Bearer "), None)),
            "<invalid>"
        );
        assert_eq!(
            hut(extract_from_parts("/v1/identify", Some("Token abc"), None)),
            "<invalid>"
        );
    }

    #[test]
    fn effective_scopes_intersect_role_ceiling() {
        let owner_key = vec![
            "ingest:write".to_string(),
            "admin".to_string(),
            "import:manage".to_string(),
            "privacy:erase".to_string(),
            "read".to_string(),
        ];
        assert_eq!(effective_scopes(Role::Owner, &owner_key).len(), 5);
        // A former admin demoted to member: key keeps at most ingest + read.
        let member = effective_scopes(Role::Member, &owner_key);
        assert_eq!(member, vec![Scope::IngestWrite, Scope::Read]);
        // Unknown scope strings are dropped.
        let bogus = vec!["admin".to_string(), "superuser".to_string()];
        assert_eq!(effective_scopes(Role::Member, &bogus), Vec::new());
    }
}

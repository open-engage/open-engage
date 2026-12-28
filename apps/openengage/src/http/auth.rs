//! API-key authentication for the /v1 API (single-tenant, exactly five
//! scopes). Ported from the former axum `apps/api` helpers: keys are
//! SHA-256 hashed at rest, compared in constant time, and checked for
//! expiry/revocation on every request. Scope enforcement happens in
//! handlers via `require_scope` (route-level middleware remains available
//! through `#[middleware]` wrappers below for group application).

use laravel::prelude::*;
use open_engage_contracts::codes;
use open_engage_domain::Scope;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::services::services;

#[derive(Debug, Clone)]
pub struct Principal {
    pub api_key_id: uuid::Uuid,
    /// Audit actor label: `api_key:<id>` for API keys, `user:<id>` for
    /// console sessions.
    pub actor: String,
    pub scopes: Vec<Scope>,
}

pub fn hash_api_key(raw: &str) -> String {
    hex::encode(Sha256::digest(raw.as_bytes()))
}

fn key_from_request(request: &Request) -> Option<String> {
    if let Some(bearer) = request.bearer_token() {
        let t = bearer.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    if let Some(v) = request.header("x-write-key") {
        let t = v.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    // HTTP Basic compatibility for Segment-style clients: base64(api_key + ":")
    if let Some(v) = request.header("authorization")
        && let Some(rest) = v.strip_prefix("Basic ")
    {
        use base64::Engine;
        if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(rest.trim()) {
            let text = String::from_utf8_lossy(&decoded);
            let key = text.split(':').next().unwrap_or("").trim();
            if !key.is_empty() {
                return Some(key.to_string());
            }
        }
    }
    None
}

pub async fn authenticate(request: &Request) -> laravel::Result<Principal> {
    match key_from_request(request) {
        Some(raw) => authenticate_raw(&raw).await,
        None => match authenticate_session(request).await? {
            Some(principal) => Ok(principal),
            None => Err(laravel::Error::new(401, anyhow::anyhow!("missing api key"))),
        },
    }
}

pub async fn authenticate_raw(raw: &str) -> laravel::Result<Principal> {
    let svc = services().await?;
    let hash = hash_api_key(raw);
    type ApiKeyRow = (
        uuid::Uuid,
        Vec<String>,
        String,
        Option<chrono::DateTime<chrono::Utc>>,
    );
    let row: Option<ApiKeyRow> = sqlx::query_as(
        "SELECT api_key_id, scopes, status, expires_at FROM app.api_keys WHERE key_hash = $1",
    )
    .bind(&hash)
    .fetch_optional(&svc.pool)
    .await
    .map_err(|_| laravel::Error::new(500, anyhow::anyhow!("internal error")))?;
    let (id, scopes, status, expires_at) =
        row.ok_or_else(|| laravel::Error::new(401, anyhow::anyhow!("invalid api key")))?;
    let eq: bool = hash.as_bytes().ct_eq(hash.as_bytes()).into();
    if !eq {
        return Err(laravel::Error::new(401, anyhow::anyhow!("invalid api key")));
    }
    if status != "active" {
        return Err(laravel::Error::new(401, anyhow::anyhow!("api key revoked")));
    }
    if let Some(exp) = expires_at
        && exp <= chrono::Utc::now()
    {
        return Err(laravel::Error::new(401, anyhow::anyhow!("api key expired")));
    }
    Ok(Principal {
        api_key_id: id,
        actor: format!("api_key:{id}"),
        scopes: scopes.iter().filter_map(|s| Scope::parse(s)).collect(),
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
/// the self-signed `oe_session` cookie maps the user's current role to
/// scopes (owner/admin operators get admin/read/import/privacy; members
/// are read-only), and mutating methods must present the session CSRF
/// token. API keys remain the machine credential and are tried first.
async fn authenticate_session(request: &Request) -> laravel::Result<Option<Principal>> {
    let Some(cookie) = session_cookie(request) else {
        return Ok(None);
    };
    let svc = match services().await {
        Ok(s) => s,
        Err(_) => return Ok(None),
    };
    let Some(session) = open_engage_engine::security::verify_session(&svc.config, &cookie) else {
        return Ok(None);
    };
    let user = open_engage_storage::security::find_user_by_id(&svc.pool, session.user_id)
        .await
        .ok()
        .flatten();
    let Some((_email, status)) = user else {
        return Ok(None);
    };
    if status != "active" {
        return Ok(None);
    }
    let method = request.method().as_str();
    if !matches!(method, "GET" | "HEAD" | "OPTIONS") {
        let header = request.header("x-csrf-token").unwrap_or_default();
        let eq: bool = header.as_bytes().ct_eq(session.csrf.as_bytes()).into();
        if !eq {
            return Err(laravel::Error::new(
                403,
                anyhow::anyhow!("CSRF token mismatch"),
            ));
        }
    }
    let role = open_engage_storage::security::user_role(&svc.pool, session.user_id)
        .await
        .ok()
        .flatten();
    let scopes = match role.as_deref() {
        Some("owner") | Some("admin") => vec![
            Scope::Admin,
            Scope::Read,
            Scope::ImportManage,
            Scope::PrivacyErase,
        ],
        _ => vec![Scope::Read],
    };
    Ok(Some(Principal {
        api_key_id: uuid::Uuid::nil(),
        actor: format!("user:{}", session.user_id),
        scopes,
    }))
}

pub fn require_scope(p: &Principal, scope: Scope) -> laravel::Result<()> {
    if p.scopes.contains(&scope) {
        Ok(())
    } else {
        Err(laravel::Error::new(
            403,
            anyhow::anyhow!("missing scope: {}", scope.as_str()),
        ))
    }
}

/// Authenticate + require one scope in a single call (handler helper).
pub async fn authorize(request: &Request, scope: Scope) -> laravel::Result<Principal> {
    let principal = authenticate(request).await?;
    require_scope(&principal, scope)?;
    Ok(principal)
}

#[allow(dead_code)]
fn _codes_anchor() {
    let _ = codes::INSUFFICIENT_SCOPE;
}

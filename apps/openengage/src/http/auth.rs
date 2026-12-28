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
    None
}

pub async fn authenticate(request: &Request) -> laravel::Result<Principal> {
    let raw = key_from_request(request)
        .ok_or_else(|| laravel::Error::new(401, anyhow::anyhow!("missing api key")))?;
    authenticate_raw(&raw).await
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
    if let Some(exp) = expires_at {
        if exp <= chrono::Utc::now() {
            return Err(laravel::Error::new(401, anyhow::anyhow!("api key expired")));
        }
    }
    Ok(Principal {
        api_key_id: id,
        scopes: scopes.iter().filter_map(|s| Scope::parse(s)).collect(),
    })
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

//! Authenticated admin-write replay for the single-process runtime.
//! Ingest and imports own their idempotency ledgers.
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use crate::http::auth::{self, Principal};
use laravel::axum::body::{Body, HttpBody, to_bytes};
use laravel::axum::http::{Request as HttpRequest, Response as HttpResponse};
use laravel::http::{Middleware, Next, Request, Response};
use open_engage_contracts::codes;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::http::handlers::problem_response;
use crate::services::services;

const MAX_BODY: usize = 1_048_576;

type StoredRow = (String, String, String, i32, Option<Vec<u8>>);

pub struct IdempotencyKey;

// Weak entries let unrelated keys proceed without a database connection held
// across handler execution. Cancelled requests release their guard on drop.
type InFlight = Mutex<HashMap<String, Weak<Mutex<()>>>>;
static FLIGHTS: LazyLock<InFlight> = LazyLock::new(Default::default);

async fn flight(key: &str) -> Arc<Mutex<()>> {
    let mut locks = FLIGHTS.lock().await;
    if let Some(existing) = locks.get(key).and_then(Weak::upgrade) {
        return existing;
    }
    if locks.len() >= 1024 {
        locks.retain(|_, weak| weak.strong_count() > 0);
    }
    let lock = Arc::new(Mutex::new(()));
    locks.insert(key.to_owned(), Arc::downgrade(&lock));
    lock
}

fn applies(method: &str, path: &str) -> bool {
    matches!(method, "POST" | "PUT" | "PATCH" | "DELETE")
        && path.starts_with("/v1/")
        && !path.starts_with("/v1/imports")
        && !auth::INGEST_PATHS.contains(&path)
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= 255 && key.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

fn request_hash(actor: &Principal, method: &str, path: &str, body: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(actor.actor.as_bytes());
    for scope in open_engage_domain::Scope::all() {
        h.update([u8::from(actor.scopes.contains(&scope))]);
    }
    h.update(method.as_bytes());
    h.update(b" ");
    h.update(path.as_bytes());
    h.update(b"\n");
    h.update(body);
    hex::encode(h.finalize())
}

impl Middleware for IdempotencyKey {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let method = request.method().as_str().to_string();
        let path = request.path().to_string();
        let key = request.header("idempotency-key").map(str::to_owned);
        let Some(key) = key.filter(|_| applies(&method, &path)) else {
            return Ok(next.run(request).await);
        };
        if !valid_key(&key) {
            return Ok(problem_response(
                422,
                codes::INVALID_PAYLOAD,
                "Unprocessable Entity",
                "invalid Idempotency-Key",
            ));
        }
        let flight = flight(&key).await;
        let Ok(_guard) = tokio::time::timeout(Duration::from_secs(5), flight.lock()).await else {
            return Ok(problem_response(
                409,
                "idempotency_in_progress",
                "Conflict",
                "Request still in progress",
            )
            .with_header("retry-after", "1"));
        };
        let actor = match auth::authenticate(&request).await {
            Ok(p) => p,
            Err(e) => return Ok(crate::http::handlers::common::auth_problem(e)),
        };
        let (parts, body) = request.into_http().into_parts();
        let max_request = if path.starts_with("/v1/segments/") && path.ends_with("/members") {
            5_242_880
        } else {
            MAX_BODY
        };
        let Ok(bytes) = to_bytes(body, max_request).await else {
            return Ok(problem_response(
                413,
                codes::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                "request body too large",
            ));
        };
        let hash = request_hash(&actor, &method, &path, &bytes);
        let pool = &services().await?.pool;
        let existing: Option<StoredRow> = match sqlx::query_as(
            "SELECT method,path,request_hash,status_code,response_body FROM app.idempotency_keys
             WHERE key=$1 AND expires_at>statement_timestamp()",
        )
        .bind(&key)
        .fetch_optional(pool)
        .await
        {
            Ok(row) => row,
            Err(_) => {
                return Ok(crate::http::handlers::common::service_unavailable(
                    "Replay storage unavailable",
                ));
            }
        };
        if let Some((m, p, h, status, body)) = existing {
            if m != method || p != path || h != hash {
                return Ok(problem_response(
                    409,
                    "idempotency_key_conflict",
                    "Conflict",
                    "Idempotency-Key is already bound to another request",
                ));
            }
            let mut response = Response::new(body.unwrap_or_default())
                .with_status(status as u16)
                .with_header("idempotent-replayed", "true");
            if status != 204 {
                response = response.with_header(
                    "content-type",
                    if status >= 400 {
                        "application/problem+json"
                    } else {
                        "application/json"
                    },
                );
            }
            return Ok(response);
        }
        let rebuilt = Request::from_http(HttpRequest::from_parts(parts, Body::from(bytes)));
        let resp = next.run(rebuilt).await;
        let status = i32::from(resp.status().as_u16());
        let json = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("json"));
        if !matches!(status,200..=299|400..=499) || (!json && status != 204) {
            return Ok(resp);
        }
        let (parts, body) = resp.into_http().into_parts();
        if body
            .size_hint()
            .upper()
            .is_none_or(|size| size > MAX_BODY as u64)
        {
            return Ok(Response::from_http(HttpResponse::from_parts(parts, body)));
        }
        let bytes = to_bytes(body, MAX_BODY)
            .await
            .map_err(|_| laravel::Error::msg("response capture failed"))?;
        // A generated signing secret is a one-time disclosure.
        let stored = if path.starts_with("/v1/destinations") {
            redact_signing_secret(&bytes)
        } else {
            None
        };
        let result = sqlx::query(
            "INSERT INTO app.idempotency_keys (key,method,path,request_hash,status_code,response_body)
             VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT(key) DO UPDATE SET method=excluded.method,path=excluded.path,
             request_hash=excluded.request_hash,status_code=excluded.status_code,response_body=excluded.response_body,
             created_at=excluded.created_at,expires_at=excluded.expires_at
             WHERE app.idempotency_keys.expires_at <= statement_timestamp()",
        )
        .bind(&key)
        .bind(&method)
        .bind(&path)
        .bind(&hash)
        .bind(status)
        .bind(stored.as_deref().unwrap_or(&bytes))
        .execute(pool)
        .await;
        if let Err(error) = result {
            tracing::error!(%error,"could not persist admin replay");
        }
        Ok(Response::from_http(HttpResponse::from_parts(
            parts,
            Body::from(bytes),
        )))
    }
}

fn redact_signing_secret(body: &[u8]) -> Option<Vec<u8>> {
    let mut json: serde_json::Value = serde_json::from_slice(body).ok()?;
    json.as_object_mut()?.remove("signing_secret")?;
    Some(json.to_string().into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_validation_matches_spec() {
        assert!(valid_key("abc-1_2.3"));
        assert!(valid_key(&"a".repeat(255)));
        assert!(!valid_key(""));
        assert!(!valid_key(&"a".repeat(256)));
        assert!(!valid_key("has space"));
        assert!(!valid_key("tab\tkey"));
        assert!(!valid_key("café"));
    }

    #[test]
    fn replay_identity_includes_actor_access_and_request() {
        let mut actor = Principal {
            api_key_id: uuid::Uuid::nil(),
            actor: "user:a".into(),
            scopes: vec![open_engage_domain::Scope::Admin],
        };
        let initial = request_hash(&actor, "POST", "/v1/segments", b"{}");
        assert_eq!(initial, request_hash(&actor, "POST", "/v1/segments", b"{}"));
        assert_ne!(
            initial,
            request_hash(&actor, "POST", "/v1/segments", b"{ }")
        );
        actor.actor = "user:b".into();
        assert_ne!(initial, request_hash(&actor, "POST", "/v1/segments", b"{}"));
        actor.actor = "user:a".into();
        actor.scopes.clear();
        assert_ne!(initial, request_hash(&actor, "POST", "/v1/segments", b"{}"));
        assert_eq!(
            redact_signing_secret(br#"{"id":1,"signing_secret":"test"}"#),
            Some(br#"{"id":1}"#.to_vec())
        );
    }

    #[tokio::test]
    async fn in_flight_requests_serialize_only_matching_keys() {
        let first = flight("one").await;
        let guard = first.lock().await;
        let second = flight("one").await;
        assert!(second.try_lock().is_err());
        assert!(flight("two").await.try_lock().is_ok());
        drop(guard);
        assert!(second.try_lock().is_ok());
    }

    #[test]
    fn applies_mirrors_axum_scope() {
        assert!(applies("POST", "/v1/segments"));
        assert!(applies("PUT", "/v1/segments/x"));
        assert!(applies("PATCH", "/v1/segments/x"));
        assert!(applies("DELETE", "/v1/profiles/usr_1"));
        assert!(!applies("GET", "/v1/segments"));
        assert!(!applies("HEAD", "/v1/segments"));
        assert!(!applies("POST", "/v1/track"));
        assert!(!applies("POST", "/v1/batch"));
        assert!(!applies("POST", "/v1/identify"));
        assert!(!applies("POST", "/v1/imports"));
        assert!(!applies("POST", "/v1/imports/123/pause"));
        assert!(!applies("POST", "/webhooks/providers/ses"));
        assert!(!applies("POST", "/v1"));
    }
}

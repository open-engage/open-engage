//! Server-side `Idempotency-Key` replay for admin writes (01 §1.6), ported
//! from the axum `idempotency_middleware` in the former `apps/api`.
//! Ingest (body `messageId`) and imports (own `idempotency_key` column +
//! multipart bodies) are excluded. Concurrent same-key requests both
//! execute (handlers are individually idempotent); the loser of the
//! store insert still returns its own response — documented simplification
//! vs. the §1.6 wait-then-replay rule (sequential cases covered).
//!
//! Deliberate deltas vs. the axum version:
//! - The axum store inserted a row with a NULL body for non-JSON responses
//!   (its `contains("application/json")` check missed `application/problem+json`),
//!   so problem responses replayed as empty bodies. Here a row is stored
//!   only for JSON-ish content types (any `…json` media type, including
//!   problem+json) with status < 500, and the body is captured only when
//!   it fits the 1 MiB cap; larger responses are returned untouched when
//!   the declared length exceeds the cap instead of being truncated.

use laravel::axum::body::{Body, to_bytes};
use laravel::axum::http::{Request as HttpRequest, Response as HttpResponse};
use laravel::http::{HeaderValue, Middleware, Next, Request, Response, StatusCode};
use open_engage_contracts::codes;
use sha2::{Digest, Sha256};

use crate::http::handlers::problem_response;
use crate::services::services;

const MAX_BODY: usize = 1_048_576;

type StoredRow = (String, String, String, i32, Option<Vec<u8>>);

pub struct IdempotencyKey;

fn is_ingest_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/identify"
            | "/v1/track"
            | "/v1/page"
            | "/v1/screen"
            | "/v1/group"
            | "/v1/alias"
            | "/v1/batch"
    )
}

fn applies(method: &str, path: &str) -> bool {
    matches!(method, "POST" | "PUT" | "PATCH" | "DELETE")
        && path.starts_with("/v1/")
        && !path.starts_with("/v1/imports")
        && !is_ingest_path(path)
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= 255 && key.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

fn request_hash(method: &str, path: &str, body: &[u8]) -> String {
    let mut h = Sha256::new();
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
        let key = request
            .header("idempotency-key")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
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
        let (parts, body) = request.into_http().into_parts();
        let bytes = match to_bytes(body, MAX_BODY).await {
            Ok(b) => b.to_vec(),
            Err(_) => {
                return Ok(problem_response(
                    413,
                    codes::PAYLOAD_TOO_LARGE,
                    "Payload Too Large",
                    "request body too large",
                ));
            }
        };
        let hash = request_hash(&method, &path, &bytes);
        let pool = services().await.ok().map(|svc| svc.pool.clone());
        if let Some(pool) = &pool {
            let existing: Option<StoredRow> = sqlx::query_as(
                "SELECT method, path, request_hash, status_code, response_body \
                     FROM app.idempotency_keys WHERE key = $1",
            )
            .bind(&key)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
            if let Some((m, p, h, status, resp_body)) = existing {
                if m != method || p != path || h != hash {
                    return Ok(problem_response(
                        409,
                        "idempotency_key_conflict",
                        "Conflict",
                        "Idempotency-Key reused with a different request",
                    ));
                }
                let status_code = StatusCode::from_u16(status as u16).unwrap_or(StatusCode::OK);
                let built = HttpResponse::builder()
                    .status(status_code)
                    .header("idempotent-replayed", "true")
                    .header("content-type", "application/json")
                    .body(Body::from(resp_body.unwrap_or_default()));
                return Ok(match built {
                    Ok(r) => Response::from_http(r),
                    Err(_) => Response::new("internal error")
                        .with_status(StatusCode::INTERNAL_SERVER_ERROR),
                });
            }
        }
        let rebuilt = Request::from_http(HttpRequest::from_parts(parts, Body::from(bytes.clone())));
        let resp = next.run(rebuilt).await;
        let status = resp.status().as_u16() as i32;
        let is_json = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("json"));
        let oversized = resp
            .headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<usize>().ok())
            .is_some_and(|n| n > MAX_BODY);
        if oversized {
            return Ok(resp);
        }
        let (mut parts, body) = resp.into_http().into_parts();
        let (resp_bytes, captured) = match to_bytes(body, MAX_BODY).await {
            Ok(b) => (b.to_vec(), true),
            Err(_) => (Vec::new(), false),
        };
        if captured
            && status < 500
            && is_json
            && let Some(pool) = &pool
        {
            let _ = sqlx::query(
                "INSERT INTO app.idempotency_keys (key, method, path, request_hash, status_code, response_body) \
                 VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (key) DO NOTHING",
            )
            .bind(&key)
            .bind(&method)
            .bind(&path)
            .bind(&hash)
            .bind(status)
            .bind(Some(resp_bytes.clone()))
            .execute(pool)
            .await;
        }
        parts.headers.insert(
            "content-length",
            HeaderValue::from_str(&resp_bytes.len().to_string())
                .unwrap_or_else(|_| HeaderValue::from_static("0")),
        );
        Ok(Response::from_http(HttpResponse::from_parts(
            parts,
            Body::from(resp_bytes),
        )))
    }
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
    fn hash_is_stable_and_matches_axum_formula() {
        // sha256hex(method + " " + path + "\n" + body)
        assert_eq!(
            request_hash("POST", "/v1/segments", b"{}"),
            "b57b1c6628e163e13e9a25d8ab03541ae0325868d8496934801039c63a8a6b8b"
        );
        assert_eq!(
            request_hash("POST", "/v1/segments", b""),
            "fc93686fad3ef166a5c660cb57138146033fc2165c3eec72b9b5d9a2b4afe392"
        );
        assert_ne!(
            request_hash("POST", "/v1/segments", b"{}"),
            request_hash("POST", "/v1/segments", b"{ }")
        );
        assert_ne!(
            request_hash("POST", "/v1/segments", b"{}"),
            request_hash("PUT", "/v1/segments", b"{}")
        );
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

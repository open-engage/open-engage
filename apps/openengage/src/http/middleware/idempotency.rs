//! Authenticated admin-write replay with PostgreSQL-backed atomic claims.
//! Ingest and imports own their idempotency ledgers.
use std::time::Duration;

use crate::http::auth::{self, Principal};
use crate::http::handlers::problem_response;
use crate::services::ServiceState;
use laravel::axum::body::{Body, HttpBody, to_bytes};
use laravel::axum::http::{Request as HttpRequest, Response as HttpResponse};
use laravel::container::Inject;
use laravel::http::{Next, Request, Response, middleware};
use open_engage_contracts::codes;
use sha2::{Digest, Sha256};

const MAX_BODY: usize = 1_048_576;

fn applies(method: &str, path: &str) -> bool {
    matches!(method, "POST" | "PUT" | "PATCH" | "DELETE")
        && path.starts_with("/v1/")
        && !path.starts_with("/v1/imports")
        && !auth::INGEST_PATHS.contains(&path)
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= 255 && key.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

fn request_hash(actor: &Principal, method: &str, path: &str, query: &str, body: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(actor.actor.as_bytes());
    for scope in open_engage_domain::Scope::all() {
        h.update([u8::from(actor.scopes.contains(&scope))]);
    }
    h.update(method.as_bytes());
    h.update(b" ");
    h.update(path.as_bytes());
    if !query.is_empty() {
        h.update(b"?");
        h.update(query.as_bytes());
    }
    h.update(b"\n");
    h.update(body);
    hex::encode(h.finalize())
}

fn conflict_response() -> Response {
    problem_response(
        409,
        "idempotency_key_conflict",
        "Conflict",
        "Idempotency-Key is already bound to another request",
    )
}

fn in_progress_response() -> Response {
    problem_response(
        409,
        "idempotency_in_progress",
        "Conflict",
        "Request still in progress",
    )
    .with_header("retry-after", "1")
}

fn replay_response(status: i32, body: Vec<u8>) -> Response {
    let mut response = Response::new(body)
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
    response
}

#[derive(Debug, PartialEq, Eq)]
enum ReplayState {
    Conflict,
    InProgress,
    Complete { status: i32, body: Vec<u8> },
}

fn replay_state(
    stored: open_engage_storage::idempotency::StoredKey,
    method: &str,
    path: &str,
    request_hash: &str,
) -> ReplayState {
    let (stored_method, stored_path, stored_hash, status, body) = stored;
    if stored_method != method || stored_path != path || stored_hash != request_hash {
        ReplayState::Conflict
    } else if status == 100 || body.is_none() {
        ReplayState::InProgress
    } else {
        ReplayState::Complete {
            status,
            body: body.unwrap_or_default(),
        }
    }
}

#[middleware]
pub async fn idempotency_key(
    state: Inject<ServiceState>,
    request: Request,
    next: Next,
) -> laravel::Result<Response> {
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
    let actor = match auth::authenticate(&request, &state).await {
        Ok(p) => p,
        Err(e) => return Ok(crate::http::handlers::common::auth_problem(e)),
    };
    let query = request.uri().query().unwrap_or("").to_owned();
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
    let hash = request_hash(&actor, &method, &path, &query, &bytes);
    let svc = match state.get().await {
        Ok(svc) => svc,
        Err(_) => {
            return Ok(crate::http::handlers::common::service_unavailable(
                "Replay storage unavailable",
            ));
        }
    };
    let pool = &svc.pool;
    let claim = match open_engage_storage::idempotency::claim(pool, &key, &method, &path, &hash)
        .await
    {
        Ok(Some(claim)) => claim,
        Ok(None) => {
            let existing = match open_engage_storage::idempotency::get_live(pool, &key).await {
                Ok(row) => row,
                Err(_) => {
                    return Ok(crate::http::handlers::common::service_unavailable(
                        "Replay storage unavailable",
                    ));
                }
            };
            if let Some(existing) = existing {
                match replay_state(existing, &method, &path, &hash) {
                    ReplayState::Conflict => return Ok(conflict_response()),
                    ReplayState::Complete { status, body } => {
                        return Ok(replay_response(status, body));
                    }
                    ReplayState::InProgress => {
                        let wait = tokio::time::timeout(Duration::from_secs(5), async {
                            loop {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                match open_engage_storage::idempotency::get_live(pool, &key).await {
                                    Ok(Some(stored)) => {
                                        match replay_state(stored, &method, &path, &hash) {
                                            ReplayState::Conflict => {
                                                return Some(conflict_response());
                                            }
                                            ReplayState::Complete { status, body } => {
                                                return Some(replay_response(status, body));
                                            }
                                            ReplayState::InProgress => {}
                                        }
                                    }
                                    Ok(None) => return None,
                                    Err(_) => {
                                        return Some(
                                            crate::http::handlers::common::service_unavailable(
                                                "Replay storage unavailable",
                                            ),
                                        );
                                    }
                                }
                            }
                        })
                        .await;
                        match wait {
                            Ok(Some(response)) => return Ok(response),
                            Ok(None) => {}
                            Err(_) => return Ok(in_progress_response()),
                        }
                    }
                }
            }
            // An expiry cleanup may have deleted the conflicting row between the
            // failed claim and read. One retry closes that race without running a
            // handler until PostgreSQL has granted a reservation.
            match open_engage_storage::idempotency::claim(pool, &key, &method, &path, &hash).await {
                Ok(Some(claim)) => claim,
                Ok(None) => match open_engage_storage::idempotency::get_live(pool, &key).await {
                    Ok(Some(stored)) => match replay_state(stored, &method, &path, &hash) {
                        ReplayState::Conflict => return Ok(conflict_response()),
                        ReplayState::InProgress => return Ok(in_progress_response()),
                        ReplayState::Complete { status, body } => {
                            return Ok(replay_response(status, body));
                        }
                    },
                    Ok(None) => return Ok(in_progress_response()),
                    Err(_) => {
                        return Ok(crate::http::handlers::common::service_unavailable(
                            "Replay storage unavailable",
                        ));
                    }
                },
                Err(_) => {
                    return Ok(crate::http::handlers::common::service_unavailable(
                        "Replay storage unavailable",
                    ));
                }
            }
        }
        Err(_) => {
            return Ok(crate::http::handlers::common::service_unavailable(
                "Replay storage unavailable",
            ));
        }
    };
    let rebuilt = Request::from_http(HttpRequest::from_parts(parts, Body::from(bytes)));
    let resp = next.run(rebuilt).await;
    let status = i32::from(resp.status().as_u16());
    let json = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.contains("json"));
    if !matches!(status,200..=299|400..=499) || (!json && status != 204) {
        if let Err(error) = open_engage_storage::idempotency::release(pool, &claim).await {
            tracing::error!(%error, method = %method, path = %path, "could not release non-replayable request claim");
        }
        return Ok(resp);
    }
    let (parts, body) = resp.into_http().into_parts();
    if body
        .size_hint()
        .upper()
        .is_none_or(|size| size > MAX_BODY as u64)
    {
        if let Err(error) = open_engage_storage::idempotency::release(pool, &claim).await {
            tracing::error!(%error, method = %method, path = %path, "could not release oversized replay claim");
        }
        return Ok(Response::from_http(HttpResponse::from_parts(parts, body)));
    }
    let bytes = match to_bytes(body, MAX_BODY).await {
        Ok(bytes) => bytes,
        Err(error) => {
            if let Err(release_error) =
                open_engage_storage::idempotency::release(pool, &claim).await
            {
                tracing::error!(%release_error, method = %method, path = %path, "could not release failed response claim");
            }
            return Err(error.into());
        }
    };
    // A generated signing secret is a one-time disclosure.
    let stored = if path.starts_with("/v1/destinations") {
        redact_signing_secret(&bytes)
    } else {
        None
    };
    let result = open_engage_storage::idempotency::complete(
        pool,
        &claim,
        status,
        stored.as_deref().unwrap_or(&bytes),
    )
    .await;
    match result {
        Ok(true) => {}
        Ok(false) => {
            tracing::error!(method = %method, path = %path, "idempotency claim was lost before replay completion")
        }
        Err(error) => {
            tracing::error!(%error, method = %method, path = %path, "could not persist admin replay")
        }
    }
    Ok(Response::from_http(HttpResponse::from_parts(
        parts,
        Body::from(bytes),
    )))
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
        let initial = request_hash(&actor, "POST", "/v1/segments", "", b"{}");
        assert_eq!(
            initial,
            request_hash(&actor, "POST", "/v1/segments", "", b"{}")
        );
        assert_ne!(
            initial,
            request_hash(&actor, "POST", "/v1/segments", "", b"{ }")
        );
        assert_ne!(
            request_hash(
                &actor,
                "DELETE",
                "/v1/connectors/connections/1",
                "force=false",
                b""
            ),
            request_hash(
                &actor,
                "DELETE",
                "/v1/connectors/connections/1",
                "force=true",
                b""
            )
        );
        actor.actor = "user:b".into();
        assert_ne!(
            initial,
            request_hash(&actor, "POST", "/v1/segments", "", b"{}")
        );
        actor.actor = "user:a".into();
        actor.scopes.clear();
        assert_ne!(
            initial,
            request_hash(&actor, "POST", "/v1/segments", "", b"{}")
        );
        assert_eq!(
            redact_signing_secret(br#"{"id":1,"signing_secret":"test"}"#),
            Some(br#"{"id":1}"#.to_vec())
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

    #[test]
    fn stored_replay_state_distinguishes_conflict_pending_and_completed_claims() {
        let pending = (
            "POST".to_owned(),
            "/v1/segments".to_owned(),
            "request-hash".to_owned(),
            100,
            None,
        );
        assert_eq!(
            replay_state(pending, "POST", "/v1/segments", "request-hash"),
            ReplayState::InProgress
        );

        let completed = (
            "POST".to_owned(),
            "/v1/segments".to_owned(),
            "request-hash".to_owned(),
            201,
            Some(b"created".to_vec()),
        );
        assert_eq!(
            replay_state(completed.clone(), "POST", "/v1/segments", "request-hash"),
            ReplayState::Complete {
                status: 201,
                body: b"created".to_vec(),
            }
        );
        assert_eq!(
            replay_state(completed, "POST", "/v1/segments", "different-hash"),
            ReplayState::Conflict
        );
    }
}

//! Trusted-backend consent bridge (A03 first server slice):
//! `POST /v1/profiles/by-external-id/{external_user_id}/consents`.
//!
//! The caller's own backend derives the external user ID from its session
//! server-side and calls this route with a server-side API key carrying the
//! `admin` scope (the same auth as `POST /v1/profiles/{user_id}/consents`).
//! Client-held write keys are rejected: `X-Write-Key` is ingest-only and a
//! Bearer write key lacks the `admin` scope.
//!
//! Resolution and recording happen atomically in one transaction inside
//! `identity::record_consent_by_external_id`: the external ID is resolved
//! through the existing identity keys to the canonical active profile under
//! deterministic locks with post-lock revalidation, and the consent is
//! recorded through the same service, audit entry, and segment-dirty marking
//! as the existing endpoint. Resolution fails closed: missing, erased, or
//! ambiguous (cyclic/broken merge chain) identity never creates a profile,
//! never falls back to interpreting the value as an internal `usr_` ID, and
//! never writes a consent or audit row.

use laravel::container::Inject;
use laravel::prelude::*;
use open_engage_contracts::FieldError;
use open_engage_domain::Scope;
use open_engage_engine::identity::{self, ExternalConsentError};
use serde::Deserialize;

use super::{
    actor_label, auth_scope, invalid_payload, parse_consent_body, parse_json_body, read_body,
    svc_or_internal,
};
use crate::http::handlers::common::{fmt_ts, identity_keys, req_internal, req_problem, request_id};
use crate::services::ServiceState;

#[derive(Debug, Deserialize)]
struct ExternalUserIdParam {
    external_user_id: String,
}

fn resolve_problem(e: &ExternalConsentError, req: &str) -> Response {
    match e {
        ExternalConsentError::Blocked => req_problem(
            422,
            "identifier_blocked",
            "Unprocessable Entity",
            "identifier value is blocked",
            req,
            vec![FieldError {
                field: "external_user_id".to_string(),
                code: "identifier_blocked".to_string(),
                message: "identifier value is blocked".to_string(),
            }],
        ),
        ExternalConsentError::Invalid(m) => invalid_payload("external_user_id", m, req),
        ExternalConsentError::ProfileNotFound => req_problem(
            404,
            "profile_not_found",
            "Not Found",
            "profile not found",
            req,
            Vec::new(),
        ),
        ExternalConsentError::UserErased => req_problem(
            410,
            "user_erased",
            "Gone",
            "profile has been erased",
            req,
            Vec::new(),
        ),
        ExternalConsentError::Ambiguous => req_problem(
            409,
            "identity_ambiguous",
            "Conflict",
            "external user ID does not resolve to a single active profile",
            req,
            Vec::new(),
        ),
        ExternalConsentError::Storage(_) => req_internal(req),
    }
}

async fn post_consent_by_external_id(
    Params(params): Params<ExternalUserIdParam>,
    state: Inject<ServiceState>,
    request: Request,
) -> Response {
    let req = request_id(&request);
    let principal = match auth_scope(&request, Scope::Admin, &req, &state).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let svc = match svc_or_internal(&state, &req).await {
        Ok(svc) => svc,
        Err(resp) => return resp,
    };
    let body = match read_body(request, &req).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let value = match parse_json_body(&body, &req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let obj = match value.as_object() {
        Some(o) => o.clone(),
        None => return invalid_payload("", "body must be an object", &req),
    };
    let consent = match parse_consent_body(&obj, &req) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let actor = actor_label(&principal);
    match identity::record_consent_by_external_id(
        &svc.pool,
        &identity_keys(&svc).await,
        &params.external_user_id,
        &consent.channel,
        &consent.purpose,
        &consent.status,
        &consent.source,
        consent.occurred_at,
        Some(&actor),
        &consent.evidence,
    )
    .await
    {
        Ok((row, stored_external_id)) => Response::new(Json(serde_json::json!({
            "consent_id": row.consent_id.to_string(),
            "user_id": row.user_id,
            "external_user_id": stored_external_id,
            "channel": row.channel,
            "purpose": row.purpose,
            "status": row.status,
            "source": row.source,
            "occurred_at": fmt_ts(row.occurred_at),
            "recorded_at": fmt_ts(row.recorded_at),
        })))
        .with_status(201),
        Err(e) => resolve_problem(&e, &req),
    }
}

pub fn register(route: &mut Router) {
    route.post(
        "/profiles/by-external-id/{external_user_id}/consents",
        post_consent_by_external_id,
    );
}

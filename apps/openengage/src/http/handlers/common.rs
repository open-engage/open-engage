//! Shared HTTP handler helpers. Every handler module used to carry its own
//! copy of Problem Details builders, query-string parsing, limit parsing,
//! timestamp formatting, cursor codecs and auth/service error mapping; the
//! canonical versions live here.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::future::Future;

use chrono::{DateTime, Utc};
use laravel::prelude::*;
use open_engage_contracts::{FieldError, ProblemDetails, codes};
use open_engage_domain::Scope;

use super::problem_response;
use super::problem_response_with_errors;
use crate::http::auth::{AuthError, Principal, authorize};
use crate::observability::{RequestContext, request_id_or_mint};
use crate::services::{ServiceState, Services};

// ---------------------------------------------------------------------------
// Problem Details — `Response`-oriented handlers
// ---------------------------------------------------------------------------

pub fn prob(status: u16, code: &str, title: &str, detail: &str) -> Response {
    problem_response(status, code, title, detail)
}

pub fn internal() -> Response {
    prob(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

pub fn service_unavailable(detail: &str) -> Response {
    prob(503, "service_unavailable", "Service Unavailable", detail)
}

pub fn invalid_payload() -> Response {
    prob(
        422,
        codes::INVALID_PAYLOAD,
        "Invalid payload",
        "Request body failed validation.",
    )
}

pub fn json_resp(value: serde_json::Value, status: u16) -> Response {
    Response::new(Json(value)).with_status(status)
}

pub fn json_resp_location(
    status: u16,
    value: serde_json::Value,
    location: Option<String>,
) -> Response {
    let response = json_resp(value, status);
    match location {
        Some(location) => response.with_header("location", location),
        None => response,
    }
}

pub fn problem_field(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
    field: &str,
    field_code: &str,
    message: &str,
) -> Response {
    problem_response_with_errors(
        status,
        code,
        title,
        detail,
        vec![FieldError {
            field: field.to_string(),
            code: field_code.to_string(),
            message: message.to_string(),
        }],
    )
}

pub fn field_err(field: &str, code: &str, message: &str) -> Response {
    problem_field(
        422,
        codes::INVALID_PAYLOAD,
        "Invalid payload",
        message,
        field,
        code,
        message,
    )
}

/// Map an `auth::authorize` failure (401/403) to a Problem Details response.
fn auth_title(status: u16) -> &'static str {
    match status {
        401 => "Unauthorized",
        403 => "Forbidden",
        429 => "Too Many Requests",
        _ => "Internal Server Error",
    }
}

/// Convert a typed authentication failure into a Problem Details response
/// carrying the spec error code (`missing_credentials`, `invalid_api_key`,
/// `insufficient_scope`, `forbidden`).
pub fn auth_problem(err: AuthError) -> Response {
    let retry_after = err.retry_after;
    let response = prob(err.status, err.code, auth_title(err.status), &err.detail);
    match retry_after {
        Some(secs) => response.with_header("retry-after", secs.to_string()),
        None => response,
    }
}

pub async fn authorize_scope(
    request: &Request,
    scope: Scope,
    state: &ServiceState,
) -> Result<Principal, Response> {
    authorize(request, scope, state).await.map_err(auth_problem)
}

pub async fn svc_or_internal(state: &ServiceState) -> Result<std::sync::Arc<Services>, Response> {
    state.get().await.map_err(|_| internal())
}

pub async fn svc_or_unavailable(
    state: &ServiceState,
    detail: &str,
) -> Result<std::sync::Arc<Services>, Response> {
    state.get().await.map_err(|_| service_unavailable(detail))
}

pub fn route_param<'a>(request: &'a Request, name: &str) -> &'a str {
    request.route(name).unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Problem Details carrying request correlation (`request_id` + `instance`)
// — the /v1 ingest/identity wire format.
// ---------------------------------------------------------------------------

pub fn req_problem(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
    req: &str,
    errors: Vec<FieldError>,
) -> Response {
    crate::metrics::record_problem_response(code);
    let mut p = ProblemDetails::new(status, code, title, detail);
    p.instance = Some(format!("urn:openengage:request:{req}"));
    p.request_id = Some(req.to_string());
    p.errors = errors;
    Response::new(Json(p))
        .with_status(status)
        .with_header("content-type", "application/problem+json")
}

pub fn req_internal(req: &str) -> Response {
    req_problem(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
        req,
        Vec::new(),
    )
}

/// Map a `laravel::Error` from `authorize` onto the request-correlated
/// Problem Details bodies.
pub fn req_auth_problem(error: &AuthError, req: &str) -> Response {
    let response = req_problem(
        error.status,
        error.code,
        auth_title(error.status),
        &error.detail,
        req,
        Vec::new(),
    );
    match error.retry_after {
        Some(secs) => response.with_header("retry-after", secs.to_string()),
        None => response,
    }
}

/// Identity keys for one request: the PII hash key, the master key, and
/// the KDL pool (falling back to the main pool when no separate KDL DSN).
pub async fn identity_keys(svc: &Services) -> open_engage_engine::identity::IdentityKeys {
    open_engage_engine::identity::IdentityKeys {
        pii_hash_key: svc.config.pii_hash_key.clone(),
        master_key: svc.config.master_key.clone(),
        kdl: open_engage_engine::security::kdl_pool(&svc.pool, &svc.config)
            .await
            .unwrap_or_else(|_| svc.pool.clone()),
    }
}

// ---------------------------------------------------------------------------
// Problem Details — `ProblemDetails`-returning handlers (segments, journeys)
// ---------------------------------------------------------------------------

pub type ApiResult<T> = std::result::Result<T, ProblemDetails>;

pub fn pd_problem(status: u16, code: &str, title: &str, detail: &str) -> ProblemDetails {
    ProblemDetails::new(status, code, title, detail)
}

pub fn pd_internal() -> ProblemDetails {
    pd_problem(
        500,
        "internal_error",
        "Internal Server Error",
        "internal error",
    )
}

pub fn pd_auth_problem(error: AuthError) -> ProblemDetails {
    pd_problem(
        error.status,
        error.code,
        auth_title(error.status),
        &error.detail,
    )
}

pub fn pd_invalid_payload(errors: Vec<FieldError>) -> ProblemDetails {
    pd_problem(
        422,
        codes::INVALID_PAYLOAD,
        "Invalid Payload",
        "request payload is invalid",
    )
    .with_errors(errors)
}

pub fn field_error(field: &str, code: &str, message: &str) -> FieldError {
    FieldError {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}

pub fn problem_to_response(problem: ProblemDetails) -> Response {
    let status = problem.status;
    let rate_limited = status == 429 && problem.code == codes::RATE_LIMITED;
    let response = problem_response_with_errors(
        status,
        &problem.code,
        &problem.title,
        &problem.detail,
        problem.errors,
    );
    if rate_limited {
        // The throttled window is 5 minutes (01 §14.3); pd-path responses
        // carry no retry_after field, so send the full window.
        response.with_header("retry-after", "300")
    } else {
        response
    }
}

pub async fn respond<F>(inner: F) -> Response
where
    F: Future<Output = ApiResult<Response>>,
{
    match inner.await {
        Ok(response) => response,
        Err(problem) => problem_to_response(problem),
    }
}

pub fn body_bytes(request: &Request) -> &[u8] {
    request.content().map_or(&[], |b| b.as_ref())
}

pub fn parse_json_body(bytes: &[u8]) -> ApiResult<serde_json::Value> {
    if bytes.is_empty() {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_slice(bytes)
        .map_err(|_| pd_problem(400, "invalid_json", "Bad Request", "body is not valid JSON"))
}

pub fn reject_unknown(body: &serde_json::Value, allowed: &[&str]) -> ApiResult<()> {
    let obj = body.as_object().ok_or_else(|| {
        pd_invalid_payload(vec![field_error(
            "",
            codes::INVALID_PAYLOAD,
            "body must be an object",
        )])
    })?;
    let mut errors = Vec::new();
    for k in obj.keys() {
        if !allowed.contains(&k.as_str()) {
            errors.push(field_error(k, codes::INVALID_PAYLOAD, "unknown field"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(pd_invalid_payload(errors))
    }
}

pub fn parse_limit(query: &HashMap<String, String>) -> ApiResult<i64> {
    let Some(raw) = query.get("limit") else {
        return Ok(50);
    };
    match raw.parse::<i64>() {
        Ok(n) if (1..=200).contains(&n) => Ok(n),
        _ => Err(pd_invalid_payload(vec![field_error(
            "limit",
            codes::INVALID_PAYLOAD,
            "limit must be between 1 and 200",
        )])),
    }
}

/// JSON content-type check for requests that carry a body.
pub fn check_content_type(request: &Request, bytes: &[u8]) -> ApiResult<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    require_content_type(request, "application/json")
}

/// Require a specific media type (parameters ignored).
pub fn require_content_type(request: &Request, want: &str) -> ApiResult<()> {
    let ct = request.header("content-type").unwrap_or("");
    let matches = ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case(want);
    if matches {
        Ok(())
    } else {
        Err(pd_problem(
            415,
            "unsupported_media_type",
            "Unsupported Media Type",
            &format!("expected {want}"),
        ))
    }
}

/// `limit` query param bounded to `1..=max` (absent = `default`).
pub fn parse_limit_range(
    query: &HashMap<String, String>,
    default: i64,
    max: i64,
) -> ApiResult<i64> {
    let Some(raw) = query.get("limit") else {
        return Ok(default);
    };
    match raw.parse::<i64>() {
        Ok(n) if (1..=max).contains(&n) => Ok(n),
        _ => Err(pd_invalid_payload(vec![field_error(
            "limit",
            codes::INVALID_PAYLOAD,
            &format!("limit must be between 1 and {max}"),
        )])),
    }
}

// ---------------------------------------------------------------------------
// Request parsing + formatting
// ---------------------------------------------------------------------------

pub fn percent_decode(input: &str) -> String {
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
                        out.push((hi << 4) | lo);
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

pub fn query_map(request: &Request) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in request.uri().query().unwrap_or("").split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(key), percent_decode(value));
    }
    map
}

pub fn query_param(request: &Request, name: &str) -> Option<String> {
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

/// `limit` query param: default 50, clamped 1..=200. A non-numeric value
/// is 422 invalid_payload.
pub fn query_limit(request: &Request) -> Result<i64, Response> {
    match query_param(request, "limit") {
        None => Ok(50),
        Some(raw) => match raw.parse::<i64>() {
            Ok(n) => Ok(n.clamp(1, 200)),
            Err(_) => Err(invalid_payload()),
        },
    }
}

pub fn fmt_ts(d: DateTime<Utc>) -> String {
    d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// The normalized request context installed by `TraceMiddleware`, if this
/// request passed through the application router.
pub(crate) fn request_context(request: &Request) -> Option<&RequestContext> {
    request.extension::<RequestContext>()
}

/// Reuse the middleware's validated request ID. The fallback keeps this helper
/// usable for isolated handler tests and non-router call sites.
pub fn request_id(request: &Request) -> String {
    request_context(request)
        .map(|context| context.request_id().to_owned())
        .unwrap_or_else(|| request_id_or_mint(request.header("x-request-id")))
}

pub use crate::http::auth::session_cookie;

// ---------------------------------------------------------------------------
// Cursors (base64) — standard alphabet for offset cursors, URL-safe for the
// signed audit cursor.
// ---------------------------------------------------------------------------

pub fn b64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// Accepts both the standard and URL-safe alphabets with optional
/// padding, mirroring the hand-rolled codec it replaces.
pub fn b64_decode(text: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    let unpadded = text.trim_end_matches('=');
    base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(unpadded)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(unpadded))
        .ok()
}

pub fn b64url_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

pub fn b64url_decode(text: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()
}

pub fn encode_offset_cursor(offset: i64) -> String {
    b64_encode(offset.to_string().as_bytes())
}

/// Offset-list cursor: the `cursor` query param decoded as a padded
/// base64 decimal offset (absent = 0); malformed values are a 422
/// `invalid_cursor` problem.
pub fn offset_cursor(query: &HashMap<String, String>) -> ApiResult<i64> {
    match query.get("cursor") {
        None => Ok(0),
        Some(raw) => decode_offset_cursor(raw).ok_or_else(|| {
            pd_problem(
                422,
                codes::INVALID_CURSOR,
                "Invalid Cursor",
                "cursor is malformed",
            )
        }),
    }
}

/// Decode a padded standard-base64 decimal offset cursor (the wire format
/// the offset-list endpoints have always used: any other shape is malformed).
pub fn decode_offset_cursor(cursor: &str) -> Option<i64> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(cursor)
        .ok()?;
    String::from_utf8(bytes)
        .ok()?
        .parse::<i64>()
        .ok()
        .filter(|value| *value >= 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_decode_handles_plus_and_escapes() {
        assert_eq!(percent_decode("a+b%20c"), "a b c");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("%zz"), "%zz");
    }

    #[test]
    fn offset_cursor_roundtrips() {
        for n in [0_i64, 1, 50, 9_999_999] {
            assert_eq!(decode_offset_cursor(&encode_offset_cursor(n)), Some(n));
        }
        assert_eq!(decode_offset_cursor("not-a-cursor"), None);
    }

    #[test]
    fn b64_accepts_standard_and_url_safe() {
        let raw = b"\xfb\xff\xfe";
        let std = b64_encode(raw);
        let url = b64url_encode(raw);
        assert_eq!(b64_decode(&std).as_deref(), Some(raw.as_slice()));
        assert_eq!(b64_decode(&url).as_deref(), Some(raw.as_slice()));
        assert_eq!(b64url_decode(&url).as_deref(), Some(raw.as_slice()));
        assert!(b64_decode("!!!").is_none());
        assert!(b64url_decode("!!!").is_none());
    }
}

pub mod admin;
#[cfg(feature = "analytics")]
pub mod analytics;
pub mod channels;
pub mod common;
pub mod connectors;
pub mod console_accounts;
pub mod dashboard;
pub mod delivery;
pub mod imports;
pub mod ingest;
pub mod journeys;
pub mod ops;
pub mod privacy;
pub mod profiles;
#[cfg(feature = "search")]
pub mod search;
pub mod segments;
pub mod workflows;

/// Build an RFC 9457 Problem Details response (shared by all handlers).
pub fn problem_response(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
) -> laravel::http::Response {
    problem_response_with_errors(status, code, title, detail, Vec::new())
}

/// Problem Details response carrying per-field `errors[]` entries.
pub fn problem_response_with_errors(
    status: u16,
    code: &str,
    title: &str,
    detail: &str,
    errors: Vec<open_engage_contracts::FieldError>,
) -> laravel::http::Response {
    crate::metrics::record_problem_response(code);
    let problem =
        open_engage_contracts::ProblemDetails::new(status, code, title, detail).with_errors(errors);
    laravel::http::Response::new(laravel::http::Json(problem))
        .with_status(status)
        .with_header("content-type", "application/problem+json")
}

//! Wire contracts: the single source of truth shared by the Rust binary,
//! the dashboard, and every SDK. Pure types only — no I/O.

pub use open_engage_domain::{Role, Scope};

use serde::{Deserialize, Serialize};

/// RFC 9457 Problem Details body (`application/problem+json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProblemDetails {
    #[serde(rename = "type")]
    pub type_: String,
    pub title: String,
    pub status: u16,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<FieldError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldError {
    pub field: String,
    pub code: String,
    pub message: String,
}

impl axum::response::IntoResponse for ProblemDetails {
    fn into_response(self) -> axum::response::Response {
        use axum::response::IntoResponse;
        let status = axum::http::StatusCode::from_u16(self.status)
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
        (status, axum::Json(serde_json::to_value(&self).unwrap_or(serde_json::json!({})))).into_response()
    }
}

impl ProblemDetails {
    pub fn new(status: u16, code: &str, title: &str, detail: &str) -> Self {
        ProblemDetails {
            type_: format!("https://docs.openengage.dev/problems/{code}"),
            title: title.to_string(),
            status,
            detail: detail.to_string(),
            instance: None,
            code: code.to_string(),
            request_id: None,
            errors: Vec::new(),
        }
    }

    pub fn with_errors(mut self, errors: Vec<FieldError>) -> Self {
        self.errors = errors;
        self
    }
}

/// Canonical error codes (see 01-api-contracts.md §2).
pub mod codes {
    pub const INVALID_PAYLOAD: &str = "invalid_payload";
    pub const MISSING_IDENTITY: &str = "missing_identity";
    pub const DUPLICATE_EVENT: &str = "duplicate_event";
    pub const PROFILE_NOT_FOUND: &str = "profile_not_found";
    pub const USER_ERASED: &str = "user_erased";
    pub const EXPORT_NOT_FOUND: &str = "export_not_found";
    pub const EXPORT_NOT_READY: &str = "export_not_ready";
    pub const EXPORT_FAILED: &str = "export_failed";
    pub const EXPORT_EXPIRED: &str = "export_expired";
    pub const SEGMENT_NOT_FOUND: &str = "segment_not_found";
    pub const JOURNEY_NOT_FOUND: &str = "journey_not_found";
    pub const JOURNEY_NOT_ACTIVE: &str = "journey_not_active";
    pub const INVALID_RULE: &str = "invalid_rule";
    pub const CONSENT_REQUIRED: &str = "consent_required";
    pub const PAYLOAD_TOO_LARGE: &str = "payload_too_large";
    pub const RATE_LIMITED: &str = "rate_limited";
    pub const SCHEMA_VIOLATION: &str = "schema_violation";
    pub const DUPLICATE_FILE: &str = "import_duplicate_file";
    pub const SERVICE_UNAVAILABLE: &str = "service_unavailable";
    pub const NOT_FOUND: &str = "not_found";
    pub const METHOD_NOT_ALLOWED: &str = "method_not_allowed";
    pub const INVALID_CURSOR: &str = "invalid_cursor";
    pub const INSUFFICIENT_SCOPE: &str = "insufficient_scope";
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const FORBIDDEN: &str = "forbidden";
    pub const CONFLICT: &str = "conflict";
}

/// Runtime configuration from environment. Secrets are never logged;
/// validation errors name the variable, never echo its value.
#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub master_key: Vec<u8>,
    pub pii_hash_key: Vec<u8>,
    pub kdl_dsn: Option<String>,
    pub export_dir: String,
    pub http_addr: String,
    pub metrics_public: bool,
    pub allow_insecure_webhooks: bool,
}

fn decode_key(var: &str, value: &str) -> Result<Vec<u8>, String> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value.trim())
        .map_err(|_| format!("{var} is not valid unpadded base64url"))?;
    if bytes.len() != 32 {
        return Err(format!("{var} must decode to exactly 32 bytes"));
    }
    Ok(bytes)
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        let database_url = std::env::var("OPENENGAGE_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .map_err(|_| "OPENENGAGE_DATABASE_URL is required".to_string())?;
        let master_raw = std::env::var("OPENENGAGE_MASTER_KEY")
            .map_err(|_| "OPENENGAGE_MASTER_KEY is required".to_string())?;
        let hash_raw =
            std::env::var("PII_HASH_KEY").map_err(|_| "PII_HASH_KEY is required".to_string())?;
        let master_key = decode_key("OPENENGAGE_MASTER_KEY", &master_raw)?;
        let pii_hash_key = decode_key("PII_HASH_KEY", &hash_raw)?;
        Ok(Config {
            database_url,
            master_key,
            pii_hash_key,
            kdl_dsn: std::env::var("OPENENGAGE_KDL_DSN").ok(),
            export_dir: std::env::var("OPENENGAGE_EXPORT_DIR")
                .unwrap_or_else(|_| "./data/exports".to_string()),
            http_addr: std::env::var("OPENENGAGE_HTTP_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:8080".to_string()),
            metrics_public: std::env::var("OPENENGAGE_METRICS_PUBLIC")
                .map(|v| v == "true")
                .unwrap_or(false),
            allow_insecure_webhooks: std::env::var("OPENENGAGE_ALLOW_INSECURE_WEBHOOKS")
                .map(|v| v == "true")
                .unwrap_or(false),
        })
    }
}

/// Checked-in limits registry bytes (served at `GET /v1/limits`).
pub const LIMITS_JSON: &str = include_str!("../limits.json");

/// Checked-in OpenAPI 3.1 document bytes (served at `GET /openapi.json`).
pub const OPENAPI_JSON: &str = include_str!("../openapi.json");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn problem_details_serializes_rfc9457_shape() {
        let p = ProblemDetails::new(404, codes::NOT_FOUND, "Not Found", "missing");
        let v: serde_json::Value = serde_json::from_str(&serde_json::to_string(&p).unwrap_or_default())
            .unwrap_or(serde_json::Value::Null);
        assert_eq!(v["code"], "not_found");
        assert_eq!(v["status"], 404);
        assert!(v["type"].as_str().unwrap_or("").contains("not_found"));
    }

    #[test]
    fn limits_json_parses() {
        let v: serde_json::Value =
            serde_json::from_str(LIMITS_JSON).expect("limits.json must be valid JSON");
        assert_eq!(v["ingest"]["single_request_bytes"], 32768);
        assert_eq!(v["retention"]["raw_events_days"], 30);
    }

    #[test]
    fn openapi_has_expected_info() {
        let v: serde_json::Value =
            serde_json::from_str(OPENAPI_JSON).expect("openapi.json must be valid JSON");
        assert_eq!(v["openapi"], "3.1.0");
        assert_eq!(v["info"]["title"], "Open-Engage API");
        assert!(v["paths"].as_object().is_some_and(|p| p.len() >= 60));
    }
}

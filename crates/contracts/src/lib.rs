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
    pub const MISSING_CREDENTIALS: &str = "missing_credentials";
    pub const INVALID_API_KEY: &str = "invalid_api_key";
    pub const FORBIDDEN: &str = "forbidden";
    pub const CONFLICT: &str = "conflict";
    /// Batch-only informational code: the record was accepted under its own
    /// profile despite a shared-identifier conflict (see 01 §4.8).
    pub const IDENTITY_QUARANTINED: &str = "identity_quarantined";
    /// Negotiated-v2 batch-only rejection: the same `messageId` was replayed
    /// within the dedupe window with different canonical content (01 §4.8).
    pub const ID_CONFLICT: &str = "id_conflict";
}

/// Batch receipt negotiation header (A01): a queued SDK sends
/// `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch` to opt in to the
/// per-item `results[]` receipt. Without it the v1 receipt is unchanged.
pub const RECEIPT_VERSION_HEADER: &str = "X-OpenEngage-Receipt-Version";
/// Negotiated batch receipt version value (numeric `2` in the JSON body).
pub const RECEIPT_VERSION: &str = "2";

/// Checked-in SDK event catalog bytes (`fixtures/event-catalog.json`): the
/// machine-readable A02 catalog. Informational for now — the server does not
/// yet enforce it (see the catalog's own `enforcement` block).
pub const EVENT_CATALOG_JSON: &str = include_str!("../fixtures/event-catalog.json");

/// Runtime configuration populated by the application composition boundary.
/// Secrets are never logged.
#[derive(Clone)]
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

/// Checked-in limits registry bytes (served at `GET /v1/limits`).
pub const LIMITS_JSON: &str = include_str!("../limits.json");

/// Checked-in OpenAPI 3.1 document bytes (served at `GET /openapi.json`).
pub const OPENAPI_JSON: &str = include_str!("../openapi.json");

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn problem_details_serializes_rfc9457_shape() {
        let p = ProblemDetails::new(404, codes::NOT_FOUND, "Not Found", "missing");
        let v: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&p).unwrap_or_default())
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
        for (path, method, status, reference) in [
            ("/v1/batch", "post", "202", "BatchReceipt"),
            ("/v1/segments", "post", "201", "Segment"),
            ("/v1/segments/preview", "post", "200", "SegmentPreview"),
            (
                "/v1/segments/{segment_id}/preview",
                "post",
                "200",
                "SegmentPreview",
            ),
        ] {
            let schema = &v["paths"][path][method]["responses"][status]["content"]
                ["application/json"]["schema"];
            assert_eq!(schema["$ref"], format!("#/components/schemas/{reference}"));
            assert!(v["components"]["schemas"][reference]["properties"].is_object());
        }
        assert!(v["paths"]["/readyz"]["get"]["responses"]["503"].is_object());
        assert!(v["paths"].as_object().is_some_and(|p| p.len() >= 60));
    }
}

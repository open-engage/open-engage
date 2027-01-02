//! Import/migration engine (CARD-009, spec `03-migration-and-import.md`).
//!
//! Streaming CSV/NDJSON importer behind `POST /v1/imports` + the
//! `import.batch` worker job. Highlights / seams for the orchestrator:
//!
//! - Identity writes go through W2-A's `crate::identity::resolve` (landed
//!   concurrently) with `IdentityKeys` built from `Config`. Event writes use
//!   `open_engage_storage::imports::insert_import_event` because
//!   `ingestion::ingest_batch` owns its own pool transaction + rate limiting
//!   and cannot join the import batch transaction (checkpoint atomicity);
//!   switch to a shared tx-scoped event store when one is exposed.
//! - With `suppress_triggers=false` events still only get dirty-user marks
//!   here; journey signalling stays with the journey runtime (implemented
//!   in `crate::journeys`).
//! - CSV record boundaries are found by a bounded byte scanner (exact byte
//!   offsets for checkpoints/resume, oversize rows discarded in place);
//!   each bounded record is then parsed with the `csv` crate.
//! - Value paths implement `$`, dot children, `$[n]`, `$['key']`/`$["key"]`,
//!   and `$__row_variables` (03 §5.2). No wildcards/filters/slices.
//! - `regex_replace` has no regex crate available (Cargo lock has none and
//!   manifests are frozen): literal patterns only, metachar patterns fail
//!   per-row with `import_map_transform_failed`. Upgrade when `regex` lands.
//! - Audit rows are written via `storage::imports::insert_audit` (hash chain
//!   computed in SQL); coordinate with the security worker (W5) if it lands
//!   a shared helper — the chain formula follows `crates/migrators/migrations/0001_initial_schema.sql`.

#[path = "import_presets.rs"]
pub mod presets;

pub const MAX_FILE_BYTES: i64 = 2 * 1024 * 1024 * 1024;
pub const MAX_TOTAL_BYTES_PER_JOB: i64 = 10 * 1024 * 1024 * 1024;
pub const MAX_FILES_PER_JOB: usize = 20;
pub const MAX_ROWS_PER_JOB: i64 = 50_000_000;
pub const MAX_MAPPING_BYTES: usize = 1_048_576;
pub const MAX_CONCURRENT_IMPORTS: i64 = 2;
pub const DEFAULT_SAMPLE_ROWS: i64 = 1_000;
pub const MAX_SAMPLE_ROWS: i64 = 10_000;
pub const DEFAULT_MAX_ROW_BYTES: u64 = 262_144;
pub const MAX_ROW_BYTES_CAP: u64 = 1_048_576;
pub const DEFAULT_MAX_LINE_BYTES: u64 = 1_048_576;
pub const MAX_LINE_BYTES_CAP: u64 = 5_242_880;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize)]
pub struct FieldProblem {
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug)]
pub struct ImportError {
    pub status: u16,
    pub code: String,
    pub detail: String,
    pub errors: Vec<FieldProblem>,
}

impl ImportError {
    pub fn new(status: u16, code: &str, detail: &str) -> Self {
        ImportError {
            status,
            code: code.to_string(),
            detail: detail.to_string(),
            errors: Vec::new(),
        }
    }
    pub fn with_errors(mut self, errors: Vec<FieldProblem>) -> Self {
        self.errors = errors;
        self
    }
    fn problem(status: u16, code: &str, field: &str, message: &str) -> Self {
        ImportError {
            status,
            code: code.to_string(),
            detail: message.to_string(),
            errors: vec![FieldProblem {
                field: field.to_string(),
                code: code.to_string(),
                message: message.to_string(),
            }],
        }
    }
}

impl std::fmt::Display for ImportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({}): {}", self.code, self.status, self.detail)
    }
}
impl std::error::Error for ImportError {}

pub type IResult<T> = Result<T, ImportError>;

impl From<crate::EngineError> for ImportError {
    fn from(_: crate::EngineError) -> Self {
        ImportError::new(
            503,
            "import_runtime_unavailable",
            "import runtime unavailable",
        )
    }
}

impl From<open_engage_storage::retention::RetentionError> for ImportError {
    fn from(error: open_engage_storage::retention::RetentionError) -> Self {
        ImportError::new(
            if error.is_retryable() { 503 } else { 500 },
            error.code(),
            "raw event retention policy unavailable",
        )
    }
}

impl From<open_engage_storage::StorageError> for ImportError {
    fn from(e: open_engage_storage::StorageError) -> Self {
        ImportError::new(500, "internal_error", &e.to_string())
    }
}
impl From<sqlx::Error> for ImportError {
    fn from(e: sqlx::Error) -> Self {
        ImportError::new(500, "internal_error", &e.to_string())
    }
}
impl From<open_engage_storage::durable::RuntimeError> for ImportError {
    fn from(e: open_engage_storage::durable::RuntimeError) -> Self {
        ImportError::new(500, "internal_error", &e.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct RowErr {
    pub code: String,
    pub field: String,
    pub message: String,
    /// Section-level `on_error` override active when the error arose.
    pub on_error: Option<String>,
}

impl RowErr {
    fn new(code: &str, field: &str, message: &str) -> Self {
        RowErr {
            code: code.to_string(),
            field: field.to_string(),
            message: message.to_string(),
            on_error: None,
        }
    }
    fn with_on_error(mut self, on_error: Option<String>) -> Self {
        self.on_error = on_error;
        self
    }
}

mod batch;
mod checkpoint;
mod mapping;
mod parity;
mod prepare;
mod preview;
mod redaction;
mod reports;
mod rows;
mod scanner;
mod transform;
mod worker;

pub use mapping::*;
pub use parity::*;
pub use prepare::*;
pub use preview::*;
pub use redaction::*;
pub use reports::*;
pub use rows::*;
pub use scanner::*;
pub use transform::*;
pub use worker::*;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;

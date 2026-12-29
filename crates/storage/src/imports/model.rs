use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Row types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ImportJob {
    pub import_id: Uuid,
    pub idempotency_key: Option<String>,
    pub state: String,
    pub dry_run: bool,
    pub dry_run_id: Option<Uuid>,
    pub dry_run_passed: Option<bool>,
    pub source_type: String,
    pub provider: String,
    pub dsl_version: i32,
    pub mapping: Value,
    pub mapping_sha256: String,
    pub input_fingerprint: String,
    pub options: Value,
    pub backfill: bool,
    pub suppress_triggers: bool,
    pub file_count: i32,
    pub total_bytes: i64,
    pub rows_read: i64,
    pub rows_ok: i64,
    pub rows_skipped: i64,
    pub rows_errored: i64,
    pub events_filtered: i64,
    pub profiles_created: i64,
    pub profiles_matched: i64,
    pub profiles_merged: i64,
    pub profiles_quarantined: i64,
    pub events_ingested: i64,
    pub events_duplicate: i64,
    pub bytes_processed: i64,
    pub errors_by_code: Value,
    pub parity_status: Option<String>,
    pub sample_rows: Value,
    pub report: Option<Value>,
    pub warnings: Value,
    pub last_error: Option<Value>,
    pub queue_job_id: Option<Uuid>,
    pub attempt: i32,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct ImportFile {
    pub import_id: Uuid,
    pub file_index: i32,
    pub file_name: String,
    pub storage_path: String,
    pub size_bytes: i64,
    pub sha256: String,
    pub byte_offset: i64,
    pub row_number: i64,
    pub rows_read: i64,
    pub state: String,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ImportErrorRow {
    pub error_id: Uuid,
    pub import_id: Uuid,
    pub file_index: i32,
    pub file_name: String,
    pub row_number: i64,
    pub byte_offset: i64,
    pub error_code: String,
    pub message: String,
    pub field: Option<String>,
    pub raw_row: Option<String>,
    pub raw_row_truncated: bool,
    pub dry_run: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct NewImportError {
    pub import_id: Uuid,
    pub file_index: i32,
    pub file_name: String,
    pub row_number: i64,
    pub byte_offset: i64,
    pub error_code: String,
    pub message: String,
    pub field: Option<String>,
    pub raw_row: Option<String>,
    pub raw_row_truncated: bool,
    pub dry_run: bool,
}

/// Per-batch counter deltas applied to `app.import_jobs` (+ per-file subset).
#[derive(Debug, Clone, Copy, Default)]
pub struct CounterDelta {
    pub rows_read: i64,
    pub rows_ok: i64,
    pub rows_skipped: i64,
    pub rows_errored: i64,
    pub events_filtered: i64,
    pub profiles_created: i64,
    pub profiles_matched: i64,
    pub profiles_merged: i64,
    pub profiles_quarantined: i64,
    pub events_ingested: i64,
    pub events_duplicate: i64,
    pub bytes_processed: i64,
}

impl CounterDelta {
    pub fn add(&mut self, other: &CounterDelta) {
        self.rows_read += other.rows_read;
        self.rows_ok += other.rows_ok;
        self.rows_skipped += other.rows_skipped;
        self.rows_errored += other.rows_errored;
        self.events_filtered += other.events_filtered;
        self.profiles_created += other.profiles_created;
        self.profiles_matched += other.profiles_matched;
        self.profiles_merged += other.profiles_merged;
        self.profiles_quarantined += other.profiles_quarantined;
        self.events_ingested += other.events_ingested;
        self.events_duplicate += other.events_duplicate;
        self.bytes_processed += other.bytes_processed;
    }
}

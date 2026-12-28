//! Import job storage (CARD-009): `app.import_jobs` / `app.import_files` /
//! `app.import_errors` plus the import-side identity/event writes.
//!
//! Seam note (orchestrator): W2-A's `crates/engine/src/ingestion.rs` +
//! `identity.rs` are still stubs, so the import path writes profiles,
//! identifiers, events and dirty-user marks through the functions here.
//! When W2-A lands, these should become thin adapters over the shared
//! `IdentityService`/`EventStore` use cases (same normalization/hashing
//! formulas — see `normalize_identifier` — must be kept byte-identical).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Acquire, PgConnection, PgPool};
use uuid::Uuid;

use crate::{Result, StorageError};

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

// ---------------------------------------------------------------------------
// Identifier normalization / hashing (shared with identity rules 02 §5)
// ---------------------------------------------------------------------------

/// Default blocked placeholder values (`identity.blocked_values` setting,
/// 02-schema-notes §5.3). Checked after normalization, case-insensitive.
pub const DEFAULT_BLOCKED_VALUES: &[&str] = &[
    "",
    "unknown",
    "null",
    "n/a",
    "anonymous",
    "test@test.com",
    "test@example.com",
    "example@example.com",
];

#[derive(Debug, Clone, PartialEq)]
pub enum NormalizeError {
    Blocked,
    Invalid(String),
}

impl std::fmt::Display for NormalizeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NormalizeError::Blocked => write!(f, "identifier value is blocked"),
            NormalizeError::Invalid(m) => write!(f, "invalid identifier: {m}"),
        }
    }
}

/// Normalized identifier: `logical` is the in-memory canonical form used for
/// parity hashing (never persisted raw for email/phone); `stored` is what
/// lands in `identity.identifiers.value` (hex HMAC for email/phone).
#[derive(Debug, Clone, PartialEq)]
pub struct NormalizedIdentifier {
    pub identifier_type: String,
    pub logical: String,
    pub stored: String,
}

pub fn is_blocked(logical: &str, blocked: &[String]) -> bool {
    let lower = logical.to_lowercase();
    blocked.iter().any(|b| b.to_lowercase() == lower)
}

pub fn normalize_identifier(
    ty: &str,
    raw: &str,
    pii_hash_key: &[u8],
    blocked: &[String],
) -> std::result::Result<NormalizedIdentifier, NormalizeError> {
    let logical = match ty {
        "email" => {
            let v = raw.trim().to_lowercase();
            let v = v.split_whitespace().collect::<Vec<_>>().join(" ");
            if v.len() > 320 || !v.contains('@') {
                return Err(NormalizeError::Invalid("email".into()));
            }
            v
        }
        "phone" => {
            let v: String = raw
                .chars()
                .filter(|c| !matches!(c, ' ' | '-' | '(' | ')' | '.'))
                .collect::<String>()
                .trim()
                .to_string();
            if !valid_e164(&v) {
                return Err(NormalizeError::Invalid("phone".into()));
            }
            v
        }
        "external_id" | "anonymous_id" => {
            let v = raw.trim().to_string();
            if v.is_empty() || v.len() > 255 {
                return Err(NormalizeError::Invalid(ty.into()));
            }
            v
        }
        _ => return Err(NormalizeError::Invalid(ty.into())),
    };
    if is_blocked(&logical, blocked) {
        return Err(NormalizeError::Blocked);
    }
    let stored = if ty == "email" || ty == "phone" {
        hash_identifier(pii_hash_key, ty, &logical)
    } else {
        logical.clone()
    };
    Ok(NormalizedIdentifier {
        identifier_type: ty.to_string(),
        logical,
        stored,
    })
}

fn valid_e164(v: &str) -> bool {
    let bytes = v.as_bytes();
    if bytes.len() < 8 || bytes.len() > 16 || bytes[0] != b'+' {
        return false;
    }
    if !(b'1'..=b'9').contains(&bytes[1]) {
        return false;
    }
    bytes[1..].iter().all(|b| b.is_ascii_digit())
}

/// `HMAC-SHA-256(PII_HASH_KEY, "<type>|<logical>")` as lowercase hex
/// (03 §4.4; 02-schema-notes §5.1 wording differs — see seam note above).
pub fn hash_identifier(pii_hash_key: &[u8], ty: &str, logical: &str) -> String {
    use sha2::{Digest, Sha256};
    // Manual HMAC-SHA-256 (RFC 2104) to avoid fallible key constructors.
    let mut key_block = [0u8; 64];
    if pii_hash_key.len() > 64 {
        let hashed = Sha256::digest(pii_hash_key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..pii_hash_key.len()].copy_from_slice(pii_hash_key);
    }
    let msg = format!("{ty}|{logical}");
    let mut inner = Sha256::new();
    for b in &key_block {
        inner.update([b ^ 0x36]);
    }
    inner.update(msg.as_bytes());
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    for b in &key_block {
        outer.update([b ^ 0x5c]);
    }
    outer.update(inner_hash);
    hex::encode(outer.finalize())
}

pub fn default_blocked_values() -> Vec<String> {
    DEFAULT_BLOCKED_VALUES
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// Blocked values from `app.settings` (`identity.blocked_values`), falling
/// back to defaults when unset/unreadable.
pub async fn blocked_values(conn: &mut PgConnection) -> Vec<String> {
    let row: Option<(Value,)> =
        sqlx::query_as("SELECT value FROM app.settings WHERE key = 'identity.blocked_values'")
            .fetch_optional(&mut *conn)
            .await
            .ok()
            .flatten();
    match row {
        Some((Value::Array(items),)) => {
            let vals: Vec<String> = items
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
            if vals.is_empty() {
                default_blocked_values()
            } else {
                vals
            }
        }
        _ => default_blocked_values(),
    }
}

// ---------------------------------------------------------------------------
// Job creation / reads
// ---------------------------------------------------------------------------

pub struct NewImportJob {
    pub import_id: Uuid,
    pub idempotency_key: Option<String>,
    pub dry_run: bool,
    pub dry_run_id: Option<Uuid>,
    pub dry_run_passed: Option<bool>,
    pub source_type: String,
    pub provider: String,
    pub mapping: Value,
    pub mapping_sha256: String,
    pub input_fingerprint: String,
    pub options: Value,
    pub backfill: bool,
    pub suppress_triggers: bool,
    pub total_bytes: i64,
    pub created_by: Option<String>,
}

pub struct NewImportFile {
    pub file_index: i32,
    pub file_name: String,
    pub storage_path: String,
    pub size_bytes: i64,
    pub sha256: String,
}

/// Insert job + files + `delivery.jobs` queue row in the caller's transaction.
/// Returns the queue job id.
pub async fn insert_job_and_queue(
    conn: &mut PgConnection,
    job: &NewImportJob,
    files: &[NewImportFile],
) -> Result<Uuid> {
    let queue_job_id = Uuid::now_v7();
    let payload = serde_json::json!({"import_id": job.import_id.to_string()});
    sqlx::query(
        "INSERT INTO delivery.jobs (job_id, kind, payload, max_attempts, due_at, status) \
         VALUES ($1, 'import.batch', $2, 5, clock_timestamp(), 'pending')",
    )
    .bind(queue_job_id)
    .bind(&payload)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO app.import_jobs \
         (import_id, idempotency_key, state, dry_run, dry_run_id, dry_run_passed, \
          source_type, provider, dsl_version, mapping, mapping_sha256, input_fingerprint, \
          options, backfill, suppress_triggers, file_count, total_bytes, queue_job_id, created_by) \
         VALUES ($1,$2,'pending',$3,$4,$5,$6,$7,1,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
    )
    .bind(job.import_id)
    .bind(&job.idempotency_key)
    .bind(job.dry_run)
    .bind(job.dry_run_id)
    .bind(job.dry_run_passed)
    .bind(&job.source_type)
    .bind(&job.provider)
    .bind(&job.mapping)
    .bind(&job.mapping_sha256)
    .bind(&job.input_fingerprint)
    .bind(&job.options)
    .bind(job.backfill)
    .bind(job.suppress_triggers)
    .bind(files.len() as i32)
    .bind(job.total_bytes)
    .bind(queue_job_id)
    .bind(&job.created_by)
    .execute(&mut *conn)
    .await?;
    for f in files {
        sqlx::query(
            "INSERT INTO app.import_files \
             (import_id, file_index, file_name, storage_path, size_bytes, sha256, state) \
             VALUES ($1,$2,$3,$4,$5,$6,'pending')",
        )
        .bind(job.import_id)
        .bind(f.file_index)
        .bind(&f.file_name)
        .bind(&f.storage_path)
        .bind(f.size_bytes)
        .bind(&f.sha256)
        .execute(&mut *conn)
        .await?;
    }
    Ok(queue_job_id)
}

/// Take the `'imports:single'` advisory lock and count active imports.
/// Caller must hold a transaction. Returns count of pending/running jobs.
pub async fn lock_and_count_active(conn: &mut PgConnection) -> Result<i64> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('imports:single', 0))")
        .execute(&mut *conn)
        .await?;
    let row: (i64,) =
        sqlx::query_as("SELECT count(*) FROM app.import_jobs WHERE state IN ('pending','running')")
            .fetch_one(&mut *conn)
            .await?;
    Ok(row.0)
}

const JOB_COLS: &str = "import_id, idempotency_key, state, dry_run, dry_run_id, dry_run_passed, \
    source_type, provider, dsl_version, mapping, mapping_sha256, input_fingerprint, options, \
    backfill, suppress_triggers, file_count, total_bytes, rows_read, rows_ok, rows_skipped, \
    rows_errored, events_filtered, profiles_created, profiles_matched, profiles_merged, \
    profiles_quarantined, events_ingested, events_duplicate, bytes_processed, errors_by_code, \
    parity_status, sample_rows, report, warnings, last_error, queue_job_id, attempt, created_by, \
    created_at, started_at, updated_at, completed_at";

fn row_to_job(r: sqlx::postgres::PgRow) -> std::result::Result<ImportJob, StorageError> {
    use sqlx::Row;
    Ok(ImportJob {
        import_id: r.try_get("import_id")?,
        idempotency_key: r.try_get("idempotency_key")?,
        state: r.try_get("state")?,
        dry_run: r.try_get("dry_run")?,
        dry_run_id: r.try_get("dry_run_id")?,
        dry_run_passed: r.try_get("dry_run_passed")?,
        source_type: r.try_get("source_type")?,
        provider: r.try_get("provider")?,
        dsl_version: r.try_get("dsl_version")?,
        mapping: r.try_get("mapping")?,
        mapping_sha256: r.try_get("mapping_sha256")?,
        input_fingerprint: r.try_get("input_fingerprint")?,
        options: r.try_get("options")?,
        backfill: r.try_get("backfill")?,
        suppress_triggers: r.try_get("suppress_triggers")?,
        file_count: r.try_get("file_count")?,
        total_bytes: r.try_get("total_bytes")?,
        rows_read: r.try_get("rows_read")?,
        rows_ok: r.try_get("rows_ok")?,
        rows_skipped: r.try_get("rows_skipped")?,
        rows_errored: r.try_get("rows_errored")?,
        events_filtered: r.try_get("events_filtered")?,
        profiles_created: r.try_get("profiles_created")?,
        profiles_matched: r.try_get("profiles_matched")?,
        profiles_merged: r.try_get("profiles_merged")?,
        profiles_quarantined: r.try_get("profiles_quarantined")?,
        events_ingested: r.try_get("events_ingested")?,
        events_duplicate: r.try_get("events_duplicate")?,
        bytes_processed: r.try_get("bytes_processed")?,
        errors_by_code: r.try_get("errors_by_code")?,
        parity_status: r.try_get("parity_status")?,
        sample_rows: r.try_get("sample_rows")?,
        report: r.try_get("report")?,
        warnings: r.try_get("warnings")?,
        last_error: r.try_get("last_error")?,
        queue_job_id: r.try_get("queue_job_id")?,
        attempt: r.try_get("attempt")?,
        created_by: r.try_get("created_by")?,
        created_at: r.try_get("created_at")?,
        started_at: r.try_get("started_at")?,
        updated_at: r.try_get("updated_at")?,
        completed_at: r.try_get("completed_at")?,
    })
}

pub async fn get_job(pool: &PgPool, import_id: Uuid) -> Result<Option<ImportJob>> {
    let sql = format!("SELECT {JOB_COLS} FROM app.import_jobs WHERE import_id = $1");
    let row = sqlx::query(&sql)
        .bind(import_id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(r) => Ok(Some(row_to_job(r)?)),
        None => Ok(None),
    }
}

pub async fn get_job_conn(conn: &mut PgConnection, import_id: Uuid) -> Result<Option<ImportJob>> {
    let sql = format!("SELECT {JOB_COLS} FROM app.import_jobs WHERE import_id = $1");
    let row = sqlx::query(&sql)
        .bind(import_id)
        .fetch_optional(&mut *conn)
        .await?;
    match row {
        Some(r) => Ok(Some(row_to_job(r)?)),
        None => Ok(None),
    }
}

pub struct JobFilter {
    pub state: Option<String>,
    pub dry_run: Option<bool>,
    pub source_type: Option<String>,
    pub provider: Option<String>,
    /// Exclusive cursor on (created_at, import_id), oldest-key first page uses DESC.
    pub cursor: Option<(DateTime<Utc>, Uuid)>,
    pub limit: i64,
}

pub async fn list_jobs(pool: &PgPool, f: &JobFilter) -> Result<Vec<ImportJob>> {
    let sql = format!(
        "SELECT {JOB_COLS} FROM app.import_jobs \
         WHERE ($1::text IS NULL OR state = $1) \
           AND ($2::boolean IS NULL OR dry_run = $2) \
           AND ($3::text IS NULL OR source_type = $3) \
           AND ($4::text IS NULL OR provider = $4) \
           AND ($5::timestamptz IS NULL OR (created_at, import_id) < ($5, $6)) \
         ORDER BY created_at DESC, import_id DESC LIMIT $7"
    );
    let rows = sqlx::query(&sql)
        .bind(&f.state)
        .bind(f.dry_run)
        .bind(&f.source_type)
        .bind(&f.provider)
        .bind(f.cursor.as_ref().map(|c| c.0))
        .bind(f.cursor.as_ref().map(|c| c.1))
        .bind(f.limit)
        .fetch_all(pool)
        .await?;
    rows.into_iter().map(row_to_job).collect()
}

pub async fn get_files(pool: &PgPool, import_id: Uuid) -> Result<Vec<ImportFile>> {
    let rows = sqlx::query(
        "SELECT import_id, file_index, file_name, storage_path, size_bytes, sha256, \
         byte_offset, row_number, rows_read, state, updated_at \
         FROM app.import_files WHERE import_id = $1 ORDER BY file_index",
    )
    .bind(import_id)
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|r| {
            use sqlx::Row;
            Ok(ImportFile {
                import_id: r.try_get("import_id")?,
                file_index: r.try_get("file_index")?,
                file_name: r.try_get("file_name")?,
                storage_path: r.try_get("storage_path")?,
                size_bytes: r.try_get("size_bytes")?,
                sha256: r.try_get("sha256")?,
                byte_offset: r.try_get("byte_offset")?,
                row_number: r.try_get("row_number")?,
                rows_read: r.try_get("rows_read")?,
                state: r.try_get("state")?,
                updated_at: r.try_get("updated_at")?,
            })
        })
        .collect()
}

pub async fn get_files_conn(conn: &mut PgConnection, import_id: Uuid) -> Result<Vec<ImportFile>> {
    let rows = sqlx::query(
        "SELECT import_id, file_index, file_name, storage_path, size_bytes, sha256, \
         byte_offset, row_number, rows_read, state, updated_at \
         FROM app.import_files WHERE import_id = $1 ORDER BY file_index",
    )
    .bind(import_id)
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            use sqlx::Row;
            Ok(ImportFile {
                import_id: r.try_get("import_id")?,
                file_index: r.try_get("file_index")?,
                file_name: r.try_get("file_name")?,
                storage_path: r.try_get("storage_path")?,
                size_bytes: r.try_get("size_bytes")?,
                sha256: r.try_get("sha256")?,
                byte_offset: r.try_get("byte_offset")?,
                row_number: r.try_get("row_number")?,
                rows_read: r.try_get("rows_read")?,
                state: r.try_get("state")?,
                updated_at: r.try_get("updated_at")?,
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// State transitions
// ---------------------------------------------------------------------------

/// pending -> running (worker claim). Returns true if transitioned or already running.
pub async fn mark_running(conn: &mut PgConnection, import_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET state='running', \
         started_at = COALESCE(started_at, clock_timestamp()), \
         attempt = attempt + 1, updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state = 'pending'",
    )
    .bind(import_id)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() > 0 {
        return Ok(true);
    }
    let row: (String,) = sqlx::query_as("SELECT state FROM app.import_jobs WHERE import_id = $1")
        .bind(import_id)
        .fetch_one(&mut *conn)
        .await?;
    Ok(row.0 == "running")
}

pub async fn set_state(
    conn: &mut PgConnection,
    import_id: Uuid,
    from_states: &[&str],
    to: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET state = $1, updated_at = clock_timestamp(), \
         completed_at = CASE WHEN $1 IN ('completed','failed','cancelled') \
           THEN COALESCE(completed_at, clock_timestamp()) ELSE completed_at END \
         WHERE import_id = $2 AND state = ANY($3)",
    )
    .bind(to)
    .bind(import_id)
    .bind(from_states)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn fail_job(conn: &mut PgConnection, import_id: Uuid, last_error: &Value) -> Result<()> {
    sqlx::query(
        "UPDATE app.import_jobs SET state='failed', last_error = $2, \
         completed_at = COALESCE(completed_at, clock_timestamp()), updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state IN ('pending','running','paused')",
    )
    .bind(import_id)
    .bind(last_error)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn finish_job(
    conn: &mut PgConnection,
    import_id: Uuid,
    dry_run_passed: Option<bool>,
    parity_status: Option<&str>,
    report: Option<&Value>,
    warnings: &Value,
    last_error: Option<&Value>,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET state='completed', \
         dry_run_passed = COALESCE($2, dry_run_passed), \
         parity_status = COALESCE($3, parity_status), \
         report = COALESCE($4, report), warnings = $5, \
         last_error = COALESCE($6, last_error), \
         completed_at = COALESCE(completed_at, clock_timestamp()), updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state = 'running'",
    )
    .bind(import_id)
    .bind(dry_run_passed)
    .bind(parity_status)
    .bind(report)
    .bind(warnings)
    .bind(last_error)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn touch_attempt(conn: &mut PgConnection, import_id: Uuid) -> Result<()> {
    sqlx::query(
        "UPDATE app.import_jobs SET attempt = attempt + 1, updated_at = clock_timestamp() \
         WHERE import_id = $1",
    )
    .bind(import_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Batch commit: counters + checkpoint (guarded by state='running')
// ---------------------------------------------------------------------------

/// Apply one batch in the caller's transaction: profile/event writes are done
/// by the caller before this; this updates file checkpoint + job counters and
/// appends sample rows. Returns false when the guarded update hit 0 rows
/// (job paused/cancelled) — caller must rollback.
#[allow(clippy::too_many_arguments)]
pub async fn apply_batch_counters(
    conn: &mut PgConnection,
    import_id: Uuid,
    file_index: i32,
    file_byte_offset: i64,
    file_row_number: i64,
    file_state: &str,
    delta: &CounterDelta,
    errors_by_code_delta: &Value,
    new_sample_rows: &Value,
) -> Result<bool> {
    // Merge errors_by_code delta + per-file accounting in Rust (jsonb text
    // arithmetic in SQL is brittle). `app.import_files` has no ok/skipped/
    // errored columns in the DDL; per-file breakdown lives in
    // `report._per_file` until the final parity report replaces `report`.
    let current: (Value, Option<Value>) =
        sqlx::query_as("SELECT errors_by_code, report FROM app.import_jobs WHERE import_id = $1")
            .bind(import_id)
            .fetch_one(&mut *conn)
            .await?;
    let mut merged_errors = current.0.clone();
    if let (Value::Object(base), Value::Object(delta_map)) =
        (&mut merged_errors, errors_by_code_delta)
    {
        for (k, v) in delta_map {
            let cur = base.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
            let add = v.as_i64().unwrap_or(0);
            base.insert(k.clone(), Value::Number((cur + add).into()));
        }
    }
    let mut merged_report = current.1.clone().unwrap_or_else(|| serde_json::json!({}));
    if !merged_report.is_object() {
        merged_report = serde_json::json!({});
    }
    {
        let per_file = merged_report.as_object_mut().map(|o| {
            o.entry("_per_file".to_string())
                .or_insert_with(|| Value::Array(vec![]))
        });
        if let Some(Value::Array(arr)) = per_file {
            if !arr.iter().any(|e| {
                e.get("file_index").and_then(|v| v.as_i64()) == Some(i64::from(file_index))
            }) {
                arr.push(serde_json::json!({
                    "file_index": file_index, "rows_read": 0, "rows_ok": 0,
                    "rows_skipped": 0, "rows_errored": 0
                }));
            }
            let entry = arr.iter_mut().find(|e| {
                e.get("file_index").and_then(|v| v.as_i64()) == Some(i64::from(file_index))
            });
            if let Some(Value::Object(m)) = entry {
                for (k, add) in [
                    ("rows_read", delta.rows_read),
                    ("rows_ok", delta.rows_ok),
                    ("rows_skipped", delta.rows_skipped),
                    ("rows_errored", delta.rows_errored),
                ] {
                    let cur = m.get(k).and_then(|v| v.as_i64()).unwrap_or(0);
                    m.insert(k.to_string(), Value::Number((cur + add).into()));
                }
            }
        }
    }
    let fres = sqlx::query(
        "UPDATE app.import_files SET byte_offset = $1, row_number = $2, \
         rows_read = rows_read + $3, state = $4, updated_at = clock_timestamp() \
         WHERE import_id = $5 AND file_index = $6",
    )
    .bind(file_byte_offset)
    .bind(file_row_number)
    .bind(delta.rows_read)
    .bind(file_state)
    .bind(import_id)
    .bind(file_index)
    .execute(&mut *conn)
    .await?;
    if fres.rows_affected() == 0 {
        return Err(StorageError::InvalidUrl(
            "import file row missing".to_string(),
        ));
    }
    let jres = sqlx::query(
        "UPDATE app.import_jobs SET \
         rows_read = rows_read + $1, rows_ok = rows_ok + $2, rows_skipped = rows_skipped + $3, \
         rows_errored = rows_errored + $4, events_filtered = events_filtered + $5, \
         profiles_created = profiles_created + $6, profiles_matched = profiles_matched + $7, \
         profiles_merged = profiles_merged + $8, profiles_quarantined = profiles_quarantined + $9, \
         events_ingested = events_ingested + $10, events_duplicate = events_duplicate + $11, \
         bytes_processed = bytes_processed + $12, \
         errors_by_code = $13, \
         sample_rows = CASE WHEN jsonb_array_length($15) > 0 \
                              THEN sample_rows || $15 ELSE sample_rows END, \
         report = $16, \
         updated_at = clock_timestamp() \
         WHERE import_id = $14 AND state = 'running'",
    )
    .bind(delta.rows_read)
    .bind(delta.rows_ok)
    .bind(delta.rows_skipped)
    .bind(delta.rows_errored)
    .bind(delta.events_filtered)
    .bind(delta.profiles_created)
    .bind(delta.profiles_matched)
    .bind(delta.profiles_merged)
    .bind(delta.profiles_quarantined)
    .bind(delta.events_ingested)
    .bind(delta.events_duplicate)
    .bind(delta.bytes_processed)
    .bind(&merged_errors)
    .bind(import_id)
    .bind(new_sample_rows)
    .bind(&merged_report)
    .execute(&mut *conn)
    .await?;
    Ok(jres.rows_affected() > 0)
}

pub async fn insert_error(conn: &mut PgConnection, e: &NewImportError) -> Result<()> {
    sqlx::query(
        "INSERT INTO app.import_errors \
         (import_id, file_index, file_name, row_number, byte_offset, error_code, message, \
          field, raw_row, raw_row_truncated, dry_run) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
         ON CONFLICT (import_id, file_index, row_number, error_code) DO NOTHING",
    )
    .bind(e.import_id)
    .bind(e.file_index)
    .bind(&e.file_name)
    .bind(e.row_number)
    .bind(e.byte_offset)
    .bind(&e.error_code)
    .bind(&e.message)
    .bind(&e.field)
    .bind(&e.raw_row)
    .bind(e.raw_row_truncated)
    .bind(e.dry_run)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn list_errors(
    pool: &PgPool,
    import_id: Uuid,
    error_code: Option<&str>,
    file_index: Option<i32>,
    row_min: Option<i64>,
    row_max: Option<i64>,
    cursor: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<ImportErrorRow>> {
    let rows = sqlx::query(
        "SELECT error_id, import_id, file_index, file_name, row_number, byte_offset, \
         error_code, message, field, raw_row, raw_row_truncated, dry_run, created_at \
         FROM app.import_errors \
         WHERE import_id = $1 \
           AND ($2::text IS NULL OR error_code = $2) \
           AND ($3::int IS NULL OR file_index = $3) \
           AND ($4::bigint IS NULL OR row_number >= $4) \
           AND ($5::bigint IS NULL OR row_number <= $5) \
           AND ($6::timestamptz IS NULL OR (created_at, error_id) > ($6, $7)) \
         ORDER BY created_at ASC, error_id ASC LIMIT $8",
    )
    .bind(import_id)
    .bind(error_code)
    .bind(file_index)
    .bind(row_min)
    .bind(row_max)
    .bind(cursor.as_ref().map(|c| c.0))
    .bind(cursor.as_ref().map(|c| c.1))
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|r| {
            use sqlx::Row;
            Ok(ImportErrorRow {
                error_id: r.try_get("error_id")?,
                import_id: r.try_get("import_id")?,
                file_index: r.try_get("file_index")?,
                file_name: r.try_get("file_name")?,
                row_number: r.try_get("row_number")?,
                byte_offset: r.try_get("byte_offset")?,
                error_code: r.try_get("error_code")?,
                message: r.try_get("message")?,
                field: r.try_get("field")?,
                raw_row: r.try_get("raw_row")?,
                raw_row_truncated: r.try_get("raw_row_truncated")?,
                dry_run: r.try_get("dry_run")?,
                created_at: r.try_get("created_at")?,
            })
        })
        .collect()
}

pub async fn list_all_errors(
    pool: &PgPool,
    import_id: Uuid,
    error_code: Option<&str>,
    limit: i64,
) -> Result<Vec<ImportErrorRow>> {
    list_errors(pool, import_id, error_code, None, None, None, None, limit).await
}

// ---------------------------------------------------------------------------
// Identity writes (import-side; see seam note at top)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ProfileOutcome {
    Created(String),
    Matched(String),
    Merged {
        survivor: String,
        merged_away: String,
    },
    Conflict,
    Erased,
}

/// Read-only resolution used by dry-run: returns (outcome-kind, user_id).
pub async fn resolve_readonly(
    conn: &mut PgConnection,
    identifiers: &[(String, String)],
) -> Result<(String, Option<String>)> {
    let mut owners: Vec<String> = Vec::new();
    for (ty, stored) in identifiers {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT i.user_id, p.status FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = $1 AND i.value = $2",
        )
        .bind(ty)
        .bind(stored)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((uid, status)) = row {
            if status == "erased" {
                return Ok(("erased".into(), Some(uid)));
            }
            let effective = follow_merged(conn, &uid).await?;
            if !owners.contains(&effective) {
                owners.push(effective);
            }
        }
    }
    Ok(match owners.len() {
        0 => ("created".into(), None),
        1 => ("matched".into(), owners.into_iter().next()),
        _ => ("conflict".into(), None),
    })
}

async fn follow_merged(conn: &mut PgConnection, user_id: &str) -> Result<String> {
    let mut cur = user_id.to_string();
    for _ in 0..16 {
        let row: Option<(Option<String>, String)> =
            sqlx::query_as("SELECT merged_into, status FROM identity.profiles WHERE user_id = $1")
                .bind(&cur)
                .fetch_optional(&mut *conn)
                .await?;
        match row {
            Some((Some(into), _)) if into != cur => cur = into,
            _ => break,
        }
    }
    Ok(cur)
}

/// Create-or-update the canonical profile for a row's identifiers.
/// `identifiers` are (type, stored_value, expires_at_opt_hours_days) with
/// `anonymous_days` applied for anonymous_id by the caller via expires param.
/// Attributes are merge-style UNLESS `write_null_keys` contains the key (then
/// explicit JSON null is written). Email/phone hashes update the profile row.
pub async fn upsert_profile(
    conn: &mut PgConnection,
    identifiers: &[(String, String)],
    anonymous_expires_at: Option<DateTime<Utc>>,
    attributes: &Value,
    write_null_keys: &[String],
    email_hash_hex: Option<&str>,
    phone_hash_hex: Option<&str>,
) -> Result<ProfileOutcome> {
    // Resolve owners.
    let mut owners: Vec<String> = Vec::new();
    let mut erased = false;
    for (ty, stored) in identifiers {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT i.user_id, p.status FROM identity.identifiers i \
             JOIN identity.profiles p ON p.user_id = i.user_id \
             WHERE i.identifier_type = $1 AND i.value = $2",
        )
        .bind(ty)
        .bind(stored)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((uid, status)) = row {
            if status == "erased" {
                erased = true;
            }
            let effective = follow_merged(conn, &uid).await?;
            if !owners.contains(&effective) {
                owners.push(effective);
            }
        }
    }
    if erased {
        return Ok(ProfileOutcome::Erased);
    }
    if owners.len() > 1 {
        // Deterministic anonymous->known association is the only auto-merge:
        // detect an anonymous owner distinct from a known-identifier owner.
        let anon_owner: Option<String> = {
            let mut found = None;
            for (ty, stored) in identifiers {
                if ty == "anonymous_id" {
                    if let Some(uid) = lookup_owner(conn, ty, stored).await? {
                        found = Some(follow_merged(conn, &uid).await?);
                    }
                }
            }
            found
        };
        let known_owners: Vec<String> = owners
            .iter()
            .filter(|o| Some(*o) != anon_owner.as_ref())
            .cloned()
            .collect();
        if let (Some(anon), 1) = (anon_owner, known_owners.len()) {
            let survivor = known_owners[0].clone();
            if anon != survivor {
                merge_anonymous_into(conn, &anon, &survivor, identifiers).await?;
                let uid = survivor.clone();
                attach_identifiers(conn, &uid, identifiers, anonymous_expires_at).await?;
                merge_attributes(
                    conn,
                    &uid,
                    attributes,
                    write_null_keys,
                    email_hash_hex,
                    phone_hash_hex,
                )
                .await?;
                return Ok(ProfileOutcome::Merged {
                    survivor: uid,
                    merged_away: anon,
                });
            }
        }
        return Ok(ProfileOutcome::Conflict);
    }

    let user_id = if let Some(uid) = owners.into_iter().next() {
        uid
    } else {
        let uid = format!("usr_{}", Uuid::now_v7());
        sqlx::query(
            "INSERT INTO identity.profiles (user_id, attributes, email_hash, phone_hash) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(&uid)
        .bind(attributes)
        .bind(email_hash_hex.and_then(|h| hex::decode(h).ok()))
        .bind(phone_hash_hex.and_then(|h| hex::decode(h).ok()))
        .execute(&mut *conn)
        .await?;
        attach_identifiers(conn, &uid, identifiers, anonymous_expires_at).await?;
        return Ok(ProfileOutcome::Created(uid));
    };

    attach_identifiers(conn, &user_id, identifiers, anonymous_expires_at).await?;
    merge_attributes(
        conn,
        &user_id,
        attributes,
        write_null_keys,
        email_hash_hex,
        phone_hash_hex,
    )
    .await?;
    Ok(ProfileOutcome::Matched(user_id))
}

async fn lookup_owner(conn: &mut PgConnection, ty: &str, stored: &str) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT user_id FROM identity.identifiers WHERE identifier_type = $1 AND value = $2",
    )
    .bind(ty)
    .bind(stored)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| r.0))
}

async fn attach_identifiers(
    conn: &mut PgConnection,
    user_id: &str,
    identifiers: &[(String, String)],
    anonymous_expires_at: Option<DateTime<Utc>>,
) -> Result<()> {
    for (ty, stored) in identifiers {
        let expires = if ty == "anonymous_id" {
            anonymous_expires_at
        } else {
            None
        };
        sqlx::query(
            "INSERT INTO identity.identifiers (identifier_type, value, user_id, expires_at) \
             VALUES ($1,$2,$3,$4) \
             ON CONFLICT (identifier_type, value) DO UPDATE \
               SET last_seen_at = clock_timestamp(), \
                   expires_at = EXCLUDED.expires_at, updated_at = clock_timestamp() \
             WHERE identity.identifiers.user_id = $3",
        )
        .bind(ty)
        .bind(stored)
        .bind(user_id)
        .bind(expires)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

async fn merge_anonymous_into(
    conn: &mut PgConnection,
    anon: &str,
    survivor: &str,
    identifiers: &[(String, String)],
) -> Result<()> {
    // Move identifiers still owned by the anonymous profile to the survivor.
    sqlx::query(
        "UPDATE identity.identifiers SET user_id = $1, updated_at = clock_timestamp() \
         WHERE user_id = $2",
    )
    .bind(survivor)
    .bind(anon)
    .execute(&mut *conn)
    .await?;
    // Merge non-conflicting attributes from the anonymous profile.
    sqlx::query(
        "UPDATE identity.profiles t SET attributes = t.attributes || \
           (SELECT attributes FROM identity.profiles s WHERE s.user_id = $2), \
           updated_at = clock_timestamp() \
         WHERE t.user_id = $1",
    )
    .bind(survivor)
    .bind(anon)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE identity.profiles SET status='merged', merged_into = $1, updated_at = clock_timestamp() \
         WHERE user_id = $2",
    )
    .bind(survivor)
    .bind(anon)
    .execute(&mut *conn)
    .await?;
    let (ity, ival) = identifiers
        .iter()
        .find(|(t, _)| t == "anonymous_id")
        .map(|(t, v)| (t.clone(), v.clone()))
        .unwrap_or_default();
    sqlx::query(
        "INSERT INTO identity.merge_log \
         (action, status, source_user_id, target_user_id, trigger_type, identifier_type, identifier_value, provenance) \
         VALUES ('merge','applied',$1,$2,'identify',$3,$4, \
                 jsonb_build_object('reason','deterministic_anonymous_association','via','import'))",
    )
    .bind(anon)
    .bind(survivor)
    .bind(if ity.is_empty() { None } else { Some(ity) })
    .bind(if ival.is_empty() { None } else { Some(ival) })
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn merge_attributes(
    conn: &mut PgConnection,
    user_id: &str,
    attributes: &Value,
    write_null_keys: &[String],
    email_hash_hex: Option<&str>,
    phone_hash_hex: Option<&str>,
) -> Result<()> {
    // Nulls are dropped by the engine unless write_null; keep them here too.
    let mut filtered = serde_json::Map::new();
    if let Value::Object(map) = attributes {
        for (k, v) in map {
            if v.is_null() && !write_null_keys.iter().any(|w| w == k) {
                continue;
            }
            filtered.insert(k.clone(), v.clone());
        }
    }
    let attrs = Value::Object(filtered);
    sqlx::query(
        "UPDATE identity.profiles SET attributes = attributes || $2, \
         email_hash = COALESCE($3, email_hash), phone_hash = COALESCE($4, phone_hash), \
         last_seen_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE user_id = $1",
    )
    .bind(user_id)
    .bind(&attrs)
    .bind(email_hash_hex.and_then(|h| hex::decode(h).ok()))
    .bind(phone_hash_hex.and_then(|h| hex::decode(h).ok()))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// PII vault (engine encrypts; storage persists)
// ---------------------------------------------------------------------------

pub struct VaultRow {
    pub key_id: Uuid,
    pub wrapped_dek: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub auth_tag: Vec<u8>,
    pub destroyed_at: Option<DateTime<Utc>>,
}

pub async fn get_vault(conn: &mut PgConnection, user_id: &str) -> Result<Option<VaultRow>> {
    let row = sqlx::query(
        "SELECT key_id, wrapped_dek, ciphertext, nonce, auth_tag, destroyed_at \
         FROM identity.pii_vault WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(&mut *conn)
    .await?;
    match row {
        Some(r) => {
            use sqlx::Row;
            Ok(Some(VaultRow {
                key_id: r.try_get("key_id")?,
                wrapped_dek: r
                    .try_get::<Option<Vec<u8>>, _>("wrapped_dek")?
                    .unwrap_or_default(),
                ciphertext: r
                    .try_get::<Option<Vec<u8>>, _>("ciphertext")?
                    .unwrap_or_default(),
                nonce: r
                    .try_get::<Option<Vec<u8>>, _>("nonce")?
                    .unwrap_or_default(),
                auth_tag: r
                    .try_get::<Option<Vec<u8>>, _>("auth_tag")?
                    .unwrap_or_default(),
                destroyed_at: r.try_get("destroyed_at")?,
            }))
        }
        None => Ok(None),
    }
}

pub async fn insert_vault(
    conn: &mut PgConnection,
    user_id: &str,
    key_id: Uuid,
    wrapped_dek: &[u8],
    ciphertext: &[u8],
    nonce: &[u8],
    auth_tag: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.pii_vault (user_id, key_id, wrapped_dek, ciphertext, nonce, auth_tag) \
         VALUES ($1,$2,$3,$4,$5,$6) \
         ON CONFLICT (user_id) DO UPDATE SET wrapped_dek = EXCLUDED.wrapped_dek, \
           ciphertext = EXCLUDED.ciphertext, nonce = EXCLUDED.nonce, auth_tag = EXCLUDED.auth_tag \
           WHERE identity.pii_vault.destroyed_at IS NULL",
    )
    .bind(user_id)
    .bind(key_id)
    .bind(wrapped_dek)
    .bind(ciphertext)
    .bind(nonce)
    .bind(auth_tag)
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE identity.profiles SET pii_ref = $2 WHERE user_id = $1 AND pii_ref IS NULL")
        .bind(user_id)
        .bind(key_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Events (import source, dedupe-first per 03 §6.2)
// ---------------------------------------------------------------------------

/// Ensure the daily partition for `day` (YYYYMMDD validated by caller format).
pub async fn ensure_event_partition(conn: &mut PgConnection, day: &str) -> Result<()> {
    if day.len() != 8 || !day.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StorageError::InvalidUrl("bad partition day".into()));
    }
    let part = format!("events_p{day}");
    let (y, m, d) = (&day[0..4], &day[4..6], &day[6..8]);
    let from = format!("{y}-{m}-{d} 00:00:00+00");
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS events.{part} PARTITION OF events.events \
         FOR VALUES FROM ('{from}') TO ('{from}'::timestamptz + interval '1 day')"
    ))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Insert dedupe + event. Returns true when a new event row was inserted.
#[allow(clippy::too_many_arguments)]
pub async fn insert_import_event(
    conn: &mut PgConnection,
    event_id: Uuid,
    occurred_at: DateTime<Utc>,
    user_id: &str,
    event_type: &str,
    properties: &Value,
    message_id: Option<&str>,
    anonymous_id: Option<&str>,
    import_id: Uuid,
) -> Result<bool> {
    let dedupe: Option<(Uuid,)> = sqlx::query_as(
        "INSERT INTO events.ingest_dedupe (event_id, message_id, received_at) \
         VALUES ($1, $2, clock_timestamp()) ON CONFLICT DO NOTHING RETURNING event_id",
    )
    .bind(event_id)
    .bind(message_id)
    .fetch_optional(&mut *conn)
    .await?;
    if dedupe.is_none() {
        return Ok(false);
    }
    let mut props = properties.clone();
    if let Value::Object(map) = &mut props {
        map.insert(
            "__import_id".to_string(),
            Value::String(import_id.to_string()),
        );
    }
    let inserted = sqlx::query(
        "INSERT INTO events.events \
         (occurred_at, event_id, user_id, type, received_at, properties, message_id, anonymous_id, source) \
         VALUES ($1,$2,$3,$4,clock_timestamp(),$5,$6,$7,'import') \
         ON CONFLICT (occurred_at, event_id) DO NOTHING",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user_id)
    .bind(event_type)
    .bind(&props)
    .bind(message_id)
    .bind(anonymous_id)
    .execute(&mut *conn)
    .await?;
    Ok(inserted.rows_affected() > 0)
}

pub async fn event_exists(
    conn: &mut PgConnection,
    occurred_at: DateTime<Utc>,
    event_id: Uuid,
) -> Result<bool> {
    let row: Option<(i32,)> = sqlx::query_as(
        "SELECT 1 FROM events.events WHERE occurred_at = $1 AND event_id = $2 AND source = 'import' LIMIT 1",
    )
    .bind(occurred_at)
    .bind(event_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.is_some())
}

pub async fn dedupe_or_event_exists(
    conn: &mut PgConnection,
    event_id: Uuid,
    occurred_at: DateTime<Utc>,
) -> Result<bool> {
    let d: Option<(i32,)> =
        sqlx::query_as("SELECT 1 FROM events.ingest_dedupe WHERE event_id = $1 LIMIT 1")
            .bind(event_id)
            .fetch_optional(&mut *conn)
            .await?;
    if d.is_some() {
        return Ok(true);
    }
    event_exists(conn, occurred_at, event_id).await
}

pub async fn upsert_dirty_user(conn: &mut PgConnection, user_id: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO segments.segment_dirty_users (user_id, reason) VALUES ($1, 'event') \
         ON CONFLICT (user_id) DO UPDATE SET \
           reason = 'event', due_at = LEAST(segments.segment_dirty_users.due_at, clock_timestamp())",
    )
    .bind(user_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// delivery.jobs claim / lease
// ---------------------------------------------------------------------------

pub struct ClaimedJob {
    pub job_id: Uuid,
    pub lease_id: Uuid,
    pub payload: Value,
    pub attempt: i32,
    pub max_attempts: i32,
}

/// Claim one pending/failed `import.batch` job (SKIP LOCKED), lease 120 s.
pub async fn claim_import_job(pool: &PgPool) -> Result<Option<ClaimedJob>> {
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    let row = sqlx::query(
        "SELECT job_id, payload, attempt, max_attempts FROM delivery.jobs \
         WHERE kind = 'import.batch' AND status IN ('pending','failed') \
           AND due_at <= clock_timestamp() \
         ORDER BY due_at, job_id FOR UPDATE SKIP LOCKED LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(r) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    use sqlx::Row;
    let job_id: Uuid = r.try_get("job_id")?;
    let payload: Value = r.try_get("payload")?;
    let attempt: i32 = r.try_get("attempt")?;
    let max_attempts: i32 = r.try_get("max_attempts")?;
    if attempt >= max_attempts {
        sqlx::query(
            "UPDATE delivery.jobs SET status='dead', lease_id=NULL, lease_until=NULL, \
             dead_lettered_at = clock_timestamp(), updated_at = clock_timestamp() WHERE job_id = $1",
        )
        .bind(job_id)
        .execute(&mut *tx)
        .await?;
        let import_id = payload
            .get("import_id")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<Uuid>().ok());
        tx.commit().await?;
        if let Some(iid) = import_id {
            let mut c2 = pool.acquire().await?;
            fail_job(
                &mut c2,
                iid,
                &serde_json::json!({"code":"import_worker_attempts_exhausted","message":"max attempts exhausted"}),
            )
            .await?;
        }
        return Ok(None);
    }
    let lease_id = Uuid::now_v7();
    sqlx::query(
        "UPDATE delivery.jobs SET status='processing', lease_id = $2, \
         lease_until = clock_timestamp() + interval '120 seconds', \
         attempt = attempt + 1, locked_by = 'import-worker', updated_at = clock_timestamp() \
         WHERE job_id = $1",
    )
    .bind(job_id)
    .bind(lease_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(ClaimedJob {
        job_id,
        lease_id,
        payload,
        attempt: attempt + 1,
        max_attempts,
    }))
}

pub async fn renew_lease(conn: &mut PgConnection, job_id: Uuid, lease_id: Uuid) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET lease_until = clock_timestamp() + interval '120 seconds', \
         updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn complete_queue_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    result: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET status='completed', lease_id=NULL, lease_until=NULL, \
         locked_by=NULL, result = $3, completed_at = clock_timestamp(), updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fail_queue_job(
    pool: &PgPool,
    job_id: Uuid,
    lease_id: Uuid,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE delivery.jobs SET status='failed', lease_id=NULL, lease_until=NULL, \
         locked_by=NULL, last_error = $3, \
         due_at = clock_timestamp() + make_interval(secs => LEAST(3600, 4) * attempt), \
         updated_at = clock_timestamp() \
         WHERE job_id = $1 AND lease_id = $2 AND status = 'processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert a fresh queue row for resume (same tx as caller).
pub async fn enqueue_import_job(conn: &mut PgConnection, import_id: Uuid) -> Result<Uuid> {
    let job_id = Uuid::now_v7();
    let payload = serde_json::json!({"import_id": import_id.to_string()});
    sqlx::query(
        "INSERT INTO delivery.jobs (job_id, kind, payload, max_attempts, due_at, status) \
         VALUES ($1, 'import.batch', $2, 5, clock_timestamp(), 'pending')",
    )
    .bind(job_id)
    .bind(&payload)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE app.import_jobs SET queue_job_id = $2, state='pending', \
         completed_at = NULL, updated_at = clock_timestamp() WHERE import_id = $1",
    )
    .bind(import_id)
    .bind(job_id)
    .execute(&mut *conn)
    .await?;
    Ok(job_id)
}

// ---------------------------------------------------------------------------
// Audit (hash chain computed in SQL so payload::text matches PG rendering)
// ---------------------------------------------------------------------------

pub async fn insert_audit(
    conn: &mut PgConnection,
    event_type: &str,
    actor_type: &str,
    actor_id: Option<&str>,
    subject_type: Option<&str>,
    subject_id: Option<&str>,
    payload: &Value,
) -> Result<()> {
    sqlx::query(
        "WITH locked AS ( \
           SELECT pg_advisory_xact_lock(hashtextextended('app.audit_log', 0)) AS lock \
         ), nxt AS ( \
           SELECT (SELECT COALESCE(max(seq),0) + 1 FROM app.audit_log) AS seq, \
                  (SELECT entry_hash FROM app.audit_log ORDER BY seq DESC LIMIT 1) AS prev_hash \
         ) \
         INSERT INTO app.audit_log \
           (seq, event_type, actor_type, actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at) \
         SELECT seq, $1, $2, $3, $4, $5, $6::jsonb, \
           COALESCE(prev_hash, repeat('0',64)), \
           encode(sha256(convert_to( \
             COALESCE(prev_hash, repeat('0',64)) || '|' || seq::text || '|' || $1 || '|' || \
             COALESCE($4,'') || '|' || COALESCE($5,'') || '|' || \
             ($6::jsonb)::text || '|' || \
             to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), 'UTF8')), 'hex'), \
           clock_timestamp() FROM nxt, locked",
    )
    .bind(event_type)
    .bind(actor_type)
    .bind(actor_id)
    .bind(subject_type)
    .bind(subject_id)
    .bind(payload)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Rollback purge (03 §12.3): delete events tagged source='import' +
// properties.__import_id, batched; profiles/identifiers retained.
// ---------------------------------------------------------------------------

pub async fn purge_import(pool: &PgPool, import_id: Uuid) -> Result<u64> {
    let mut total: u64 = 0;
    loop {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        let ids: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT event_id FROM events.events \
             WHERE source = 'import' AND properties ->> '__import_id' = $1 LIMIT 500",
        )
        .bind(import_id.to_string())
        .fetch_all(&mut *tx)
        .await?;
        if ids.is_empty() {
            tx.commit().await?;
            break;
        }
        let id_list: Vec<Uuid> = ids.into_iter().map(|r| r.0).collect();
        // Re-evaluate segments for affected users before delete.
        sqlx::query(
            "INSERT INTO segments.segment_dirty_users (user_id, reason) \
             SELECT DISTINCT user_id, 'event' FROM events.events \
             WHERE source='import' AND properties ->> '__import_id' = $1 \
             ON CONFLICT (user_id) DO UPDATE SET due_at = LEAST(segments.segment_dirty_users.due_at, clock_timestamp())",
        )
        .bind(import_id.to_string())
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM events.ingest_dedupe WHERE event_id = ANY($1)")
            .bind(&id_list)
            .execute(&mut *tx)
            .await?;
        let res = sqlx::query(
            "DELETE FROM events.events WHERE source='import' \
             AND properties ->> '__import_id' = $1 AND event_id = ANY($2)",
        )
        .bind(import_id.to_string())
        .bind(&id_list)
        .execute(&mut *tx)
        .await?;
        total += res.rows_affected();
        tx.commit().await?;
        if res.rows_affected() == 0 {
            break;
        }
    }
    Ok(total)
}

pub async fn event_exists_by_id(conn: &mut PgConnection, event_id: Uuid) -> Result<bool> {
    let row: Option<(i32,)> = sqlx::query_as(
        "SELECT 1 FROM events.events WHERE event_id = $1 AND source = 'import' LIMIT 1",
    )
    .bind(event_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.is_some())
}

pub async fn update_parity_report(
    conn: &mut PgConnection,
    import_id: Uuid,
    parity_status: &str,
    report: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE app.import_jobs SET parity_status = $2, report = $3, updated_at = clock_timestamp() \
         WHERE import_id = $1 AND state = 'completed'",
    )
    .bind(import_id)
    .bind(parity_status)
    .bind(report)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() > 0)
}

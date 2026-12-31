use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{Result, StorageError};

use super::*;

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

pub async fn find_job_by_idempotency_key(
    pool: &PgPool,
    key: &str,
) -> Result<Option<(Uuid, String)>> {
    let row: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT import_id, input_fingerprint FROM app.import_jobs WHERE idempotency_key = $1",
    )
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row)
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

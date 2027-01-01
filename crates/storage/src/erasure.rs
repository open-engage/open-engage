//! STO-008 block-aware customer erasure: tombstones, erasure targets with
//! leases/fencing, copy-on-write block rewrites, derived projection/search
//! purge, export file removal and verification scans.
//!
//! All SQL is parameterized and bounded. Errors carry stable codes and
//! explicit retryability and never include raw payloads or file paths.

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

use chrono::{DateTime, Utc};
use open_engage_domain::EventEnvelope;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool};
use uuid::Uuid;

use crate::blocks::{
    BlockError, BlockRepo, BlockState, ManifestTransition, PgBlockRepo, ReadSnapshot,
    SupersedeBlock, MAX_VISIBLE_BLOCKS,
};
use crate::compaction::{
    decode_block_events, CompactionConfig, CompactionError, Merger, MergeOptions, MANIFEST_SCOPE,
};

pub const SUBJECT_LOCK_PREFIX: &str = "identity.subject:";
pub const DEFAULT_TARGET_BATCH_SIZE: i64 = 100;
pub const DEFAULT_LEASE_TTL_SECONDS: i64 = 60;
pub const DEFAULT_MAX_TARGET_ATTEMPTS: i32 = 10;
pub const DEFAULT_MAX_TARGETS_PER_STEP: i64 = 10_000;
pub const MAX_TARGET_BATCH_SIZE: i64 = 1_000;
pub const MAX_LEASE_TTL_SECONDS: i64 = 3_600;
pub const MAX_TARGET_ATTEMPTS: i32 = 100;
pub const MAX_TARGETS_PER_STEP: i64 = 100_000;
pub const EMPTY_MERGE_GROUP_UUID_LITERAL: &str = "'00000000-0000-0000-0000-000000000000'";
pub const PROJECTION_EPOCH_NAME: &str = "search_projections";

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ErasureError {
    #[error("erasure validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("erasure conflict ({code}): {detail}")]
    Conflict { code: &'static str, detail: String },
    #[error("erasure stale lease ({code})")]
    StaleLease { code: &'static str },
    #[error("erasure not found ({code}): {detail}")]
    NotFound { code: &'static str, detail: String },
    #[error("erasure integrity failure ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("erasure database failure ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        retryable: bool,
    },
    #[error("erasure filesystem failure ({code})")]
    Filesystem { code: &'static str, retryable: bool },
}

impl ErasureError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::Conflict { code, .. }
            | Self::StaleLease { code }
            | Self::NotFound { code, .. }
            | Self::Corrupt { code, .. }
            | Self::Database { code, .. }
            | Self::Filesystem { code, .. } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::StaleLease { .. } | Self::Conflict { .. } => true,
            Self::Database { retryable, .. } | Self::Filesystem { retryable, .. } => *retryable,
            Self::Validation { .. } | Self::NotFound { .. } | Self::Corrupt { .. } => false,
        }
    }

    fn validation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Validation {
            code,
            detail: detail.into(),
        }
    }

    fn conflict(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Conflict {
            code,
            detail: detail.into(),
        }
    }

    fn corrupt(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Corrupt {
            code,
            detail: detail.into(),
        }
    }

    fn stale() -> Self {
        Self::StaleLease {
            code: "erasure.stale_lease",
        }
    }

    fn from_sqlx(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(db_error) => {
                let sqlstate = db_error.code().map(|c| c.into_owned());
                if sqlstate.as_deref() == Some("40001") || sqlstate.as_deref() == Some("40P01") {
                    return Self::Database {
                        code: "erasure.retryable",
                        sqlstate,
                        retryable: true,
                    };
                }
                if crate::event_log::is_retryable_sqlstate(sqlstate.as_deref().unwrap_or("")) {
                    return Self::Database {
                        code: "erasure.retryable",
                        sqlstate,
                        retryable: true,
                    };
                }
                Self::Database {
                    code: "erasure.database_error",
                    sqlstate,
                    retryable: false,
                }
            }
            sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::WorkerCrashed => Self::Database {
                code: "erasure.database_unavailable",
                sqlstate: None,
                retryable: true,
            },
            _ => Self::Database {
                code: "erasure.database_error",
                sqlstate: None,
                retryable: false,
            },
        }
    }
}

impl From<sqlx::Error> for ErasureError {
    fn from(error: sqlx::Error) -> Self {
        Self::from_sqlx(error)
    }
}

impl From<crate::StorageError> for ErasureError {
    fn from(error: crate::StorageError) -> Self {
        match error {
            crate::StorageError::Db(error) => Self::from_sqlx(error),
            crate::StorageError::Conflict(detail) => Self::conflict("erasure.conflict", detail),
            crate::StorageError::Invalid(detail) => {
                Self::validation("erasure.invalid_input", detail)
            }
            crate::StorageError::NotFound(detail) => {
                Self::NotFound { code: "erasure.not_found", detail }
            }
            crate::StorageError::Runtime(_) => Self::Database {
                code: "erasure.database_error",
                sqlstate: None,
                retryable: false,
            },
        }
    }
}

impl From<BlockError> for ErasureError {
    fn from(error: BlockError) -> Self {
        match error {
            BlockError::Validation { code, detail } => Self::Validation { code, detail },
            BlockError::Conflict { code, detail } => Self::Conflict { code, detail },
            BlockError::NotFound { code, detail } => Self::NotFound { code, detail },
            BlockError::Corrupt { code, detail } => Self::Corrupt { code, detail },
            BlockError::Database {
                code,
                sqlstate,
                retryable,
                ..
            } => {
                if code == "manifest.epoch_conflict" {
                    return Self::conflict("erasure.manifest_conflict", "manifest epoch conflict");
                }
                Self::Database {
                    code,
                    sqlstate,
                    retryable,
                }
            }
        }
    }
}

impl From<CompactionError> for ErasureError {
    fn from(error: CompactionError) -> Self {
        match error {
            CompactionError::Validation { code, detail } => Self::Validation { code, detail },
            CompactionError::StaleLease { code } => Self::StaleLease { code },
            CompactionError::Reconciliation { code, detail } => Self::Corrupt { code, detail },
            CompactionError::Corrupt { code, detail } => Self::Corrupt { code, detail },
            CompactionError::Database {
                code,
                sqlstate,
                retryable,
                ..
            } => Self::Database {
                code,
                sqlstate,
                retryable,
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErasureConfig {
    pub target_batch_size: i64,
    pub lease_ttl_seconds: i64,
    pub max_target_attempts: i32,
    pub max_targets_per_step: i64,
}

impl Default for ErasureConfig {
    fn default() -> Self {
        Self {
            target_batch_size: DEFAULT_TARGET_BATCH_SIZE,
            lease_ttl_seconds: DEFAULT_LEASE_TTL_SECONDS,
            max_target_attempts: DEFAULT_MAX_TARGET_ATTEMPTS,
            max_targets_per_step: DEFAULT_MAX_TARGETS_PER_STEP,
        }
    }
}

impl ErasureConfig {
    pub fn from_env() -> Self {
        fn parse_i64(name: &str, default: i64, min: i64, max: i64) -> i64 {
            std::env::var(name)
                .ok()
                .and_then(|raw| raw.trim().parse::<i64>().ok())
                .unwrap_or(default)
                .clamp(min, max)
        }
        Self {
            target_batch_size: parse_i64(
                "OPENENGAGE_ERASURE_BATCH_SIZE",
                DEFAULT_TARGET_BATCH_SIZE,
                1,
                MAX_TARGET_BATCH_SIZE,
            ),
            lease_ttl_seconds: parse_i64(
                "OPENENGAGE_ERASURE_LEASE_SECS",
                DEFAULT_LEASE_TTL_SECONDS,
                1,
                MAX_LEASE_TTL_SECONDS,
            ),
            max_target_attempts: parse_i64(
                "OPENENGAGE_ERASURE_MAX_ATTEMPTS",
                i64::from(DEFAULT_MAX_TARGET_ATTEMPTS),
                1,
                i64::from(MAX_TARGET_ATTEMPTS),
            ) as i32,
            max_targets_per_step: parse_i64(
                "OPENENGAGE_ERASURE_MAX_TARGETS",
                DEFAULT_MAX_TARGETS_PER_STEP,
                1,
                MAX_TARGETS_PER_STEP,
            ),
        }
    }

    fn backoff_seconds(&self, attempts: i32) -> f64 {
        let exp = attempts.clamp(0, 10) as u32;
        let secs = 1_i64 << exp.min(8);
        (secs.min(300) as f64).max(0.1)
    }
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

pub fn subject_lock_key(subject_id: &str) -> String {
    format!("{SUBJECT_LOCK_PREFIX}{subject_id}")
}

pub fn merge_group_hash(related: &[String]) -> [u8; 32] {
    let mut sorted: Vec<&str> = related.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    sorted.dedup();
    let mut hasher = Sha256::new();
    hasher.update(b"openengage.erasure.merge_group.v1\0");
    for id in sorted {
        hasher.update(id.as_bytes());
        hasher.update([0u8]);
    }
    hasher.finalize().into()
}

pub fn canonical_json_sha256(value: &Value) -> [u8; 32] {
    // Canonical JSON ordering is supplied by the domain canonicalizer so the
    // digest is independent of serde_json map-order feature unification.
    let bytes = open_engage_domain::canonicalize(value)
        .map(|canonical| canonical.as_bytes().to_vec())
        .unwrap_or_default();
    Sha256::digest(&bytes).into()
}

pub fn event_matches_subjects(event: &EventEnvelope, related: &HashSet<&str>) -> bool {
    event
        .subject
        .customer_id
        .as_ref()
        .is_some_and(|id| related.contains(id.as_str()))
        || event
            .subject
            .external_id
            .as_deref()
            .is_some_and(|id| related.contains(id))
        || event
            .subject
            .anonymous_id
            .as_deref()
            .is_some_and(|id| related.contains(id))
}

/// Validate an export path relative to `export_dir` (no traversal/absolute).
pub fn validate_export_path(export_dir: &str, raw: &str) -> Result<PathBuf, ErasureError> {
    if export_dir.is_empty() || export_dir.contains('\0') {
        return Err(ErasureError::validation(
            "erasure.invalid_export_dir",
            "configured export directory is invalid",
        ));
    }
    if raw.is_empty() || raw.contains('\0') {
        return Err(ErasureError::validation(
            "erasure.invalid_export_path",
            "export path is invalid",
        ));
    }
    let relative = Path::new(raw);
    if relative.is_absolute() {
        return Err(ErasureError::validation(
            "erasure.invalid_export_path",
            "export path escapes the configured export directory",
        ));
    }
    if raw
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(ErasureError::validation(
            "erasure.invalid_export_path",
            "export path escapes the configured export directory",
        ));
    }
    if !relative
        .components()
        .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(ErasureError::validation(
            "erasure.invalid_export_path",
            "export path escapes the configured export directory",
        ));
    }
    Ok(Path::new(export_dir).join(relative))
}

// ---------------------------------------------------------------------------
// Tombstones and subject advisory locks
// ---------------------------------------------------------------------------

pub async fn lock_subjects_exclusive(
    conn: &mut PgConnection,
    subjects: &[String],
) -> Result<(), ErasureError> {
    let mut sorted: Vec<&String> = subjects.iter().collect();
    sorted.sort();
    sorted.dedup();
    for id in sorted {
        crate::advisory::xact_lock(&mut *conn, &subject_lock_key(id))
            .await
            .map_err(ErasureError::from)?;
    }
    Ok(())
}

pub async fn lock_subjects_shared(
    conn: &mut PgConnection,
    subjects: &[String],
) -> Result<(), ErasureError> {
    let mut sorted: Vec<&String> = subjects.iter().collect();
    sorted.sort();
    sorted.dedup();
    for id in sorted {
        crate::advisory::xact_lock_shared(&mut *conn, &subject_lock_key(id))
            .await
            .map_err(ErasureError::from)?;
    }
    Ok(())
}

pub async fn subject_is_erased(
    conn: &mut PgConnection,
    subject_id: &str,
) -> Result<bool, crate::StorageError> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.erased_subjects WHERE subject_id = $1)",
    )
    .bind(subject_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(row.0)
}

pub async fn any_subject_erased(
    conn: &mut PgConnection,
    subjects: &[String],
) -> Result<bool, crate::StorageError> {
    if subjects.is_empty() {
        return Ok(false);
    }
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM identity.erased_subjects \
         WHERE subject_id = ANY($1::text[]))",
    )
    .bind(subjects)
    .fetch_one(&mut *conn)
    .await?;
    Ok(row.0)
}

/// Insert tombstones for every related id in the request merge group.
/// Caller must hold exclusive subject advisory locks in the same transaction.
pub async fn insert_tombstones(
    conn: &mut PgConnection,
    request_id: Uuid,
    related: &[String],
    masked_email_hash: Option<&[u8]>,
) -> Result<i64, ErasureError> {
    let mut inserted: i64 = 0;
    for subject in related {
        let n = sqlx::query(
            "INSERT INTO identity.erased_subjects \
             (subject_id, request_id, merge_group, masked_email_hash) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (subject_id) DO NOTHING",
        )
        .bind(subject)
        .bind(request_id)
        .bind(related)
        .bind(masked_email_hash)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        inserted += n as i64;
    }
    Ok(inserted)
}

pub async fn complete_tombstones(
    conn: &mut PgConnection,
    related: &[String],
) -> Result<u64, ErasureError> {
    let n = sqlx::query(
        "UPDATE identity.erased_subjects \
            SET completed_at = COALESCE(completed_at, clock_timestamp()) \
          WHERE subject_id = ANY($1::text[])",
    )
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(n)
}

/// Resolve tombstone merge group and/or latest deletion request for a subject.
pub async fn subject_context(
    pool: &PgPool,
    subject_id: &str,
) -> Result<(Option<Uuid>, Vec<String>), ErasureError> {
    let tomb: Option<(Uuid, Vec<String>)> = sqlx::query_as(
        "SELECT request_id, merge_group FROM identity.erased_subjects WHERE subject_id = $1",
    )
    .bind(subject_id)
    .fetch_optional(pool)
    .await?;
    if let Some((request_id, group)) = tomb {
        return Ok((Some(request_id), group));
    }
    let req: Option<(Uuid, Vec<String>)> = sqlx::query_as(
        "SELECT request_id, related_user_ids FROM identity.deletion_requests \
         WHERE user_id = $1 ORDER BY requested_at DESC LIMIT 1",
    )
    .bind(subject_id)
    .fetch_optional(pool)
    .await?;
    match req {
        Some((request_id, group)) => Ok((Some(request_id), group)),
        None => Ok((None, vec![subject_id.to_string()])),
    }
}

// ---------------------------------------------------------------------------
// Targets
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct MaterializeCounts {
    pub blocks_scanned: i64,
    pub event_block_targets: i64,
    pub search_targets: i64,
    pub projection_targets: i64,
    pub export_targets: i64,
}

pub async fn materialize_block_targets_conn(
    conn: &mut PgConnection,
    request_id: Uuid,
    related: &[String],
) -> Result<MaterializeCounts, ErasureError> {
    let related_set: HashSet<&str> = related.iter().map(String::as_str).collect();
    let snapshot = ReadSnapshot::latest(MANIFEST_SCOPE).with_max_blocks(MAX_VISIBLE_BLOCKS);
    let visible = crate::blocks::query_visible_blocks(&mut *conn, &snapshot)
        .await
        .map_err(ErasureError::from)?;
    let mut counts = MaterializeCounts::default();
    for meta in visible {
        counts.blocks_scanned += 1;
        let block = crate::blocks::query_load_block(&mut *conn, meta.block_id)
            .await
            .map_err(ErasureError::from)?;
        let events = decode_block_events(&block.data)?;
        if !events
            .iter()
            .any(|event| event_matches_subjects(event, &related_set))
        {
            continue;
        }
        sqlx::query(
            "INSERT INTO ops.erasure_targets \
             (request_id, kind, object_id, window_start, window_end) \
             VALUES ($1, 'event_block', $2, $3, $4) \
             ON CONFLICT (request_id, kind, object_id) DO UPDATE \
             SET window_start = EXCLUDED.window_start, \
                 window_end = EXCLUDED.window_end, \
                 state = CASE WHEN ops.erasure_targets.state IN ('done', 'skipped') \
                              THEN 'pending' ELSE ops.erasure_targets.state END, \
                 updated_at = clock_timestamp()",
        )
        .bind(request_id)
        .bind(block.meta.block_id.to_string())
        .bind(block.meta.window_start)
        .bind(block.meta.window_end)
        .execute(&mut *conn)
        .await?;
        counts.event_block_targets += 1;
    }
    Ok(counts)
}

pub async fn materialize_block_targets(
    pool: &PgPool,
    request_id: Uuid,
    related: &[String],
) -> Result<MaterializeCounts, ErasureError> {
    let mut tx = pool.begin().await?;
    let counts = materialize_block_targets_conn(&mut tx, request_id, related).await?;
    tx.commit().await?;
    Ok(counts)
}

pub async fn materialize_derived_targets(
    conn: &mut PgConnection,
    request_id: Uuid,
    related: &[String],
) -> Result<MaterializeCounts, ErasureError> {
    let mut counts = MaterializeCounts::default();
    let search = sqlx::query(
        "INSERT INTO ops.erasure_targets (request_id, kind, object_id) \
         SELECT $1, 'search_segment', u.subject FROM ( \
           SELECT user_id AS subject FROM identity.profile_attributes \
            WHERE user_id = ANY($2::text[]) \
           UNION \
           SELECT user_id FROM identity.profile_tags WHERE user_id = ANY($2::text[]) \
         ) u \
         ON CONFLICT (request_id, kind, object_id) DO NOTHING",
    )
    .bind(request_id)
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    counts.search_targets = search as i64;

    let projection = sqlx::query(
        "INSERT INTO ops.erasure_targets (request_id, kind, object_id) \
         SELECT $1, 'projection_bucket', u.subject FROM ( \
           SELECT customer_id AS subject FROM identity.customer_features \
            WHERE customer_id = ANY($2::text[]) \
           UNION \
           SELECT user_id FROM analytics.user_daily_features WHERE user_id = ANY($2::text[]) \
           UNION \
           SELECT user_id FROM app.usage_counters \
            WHERE user_id IS NOT NULL AND user_id = ANY($2::text[]) \
         ) u \
         ON CONFLICT (request_id, kind, object_id) DO NOTHING",
    )
    .bind(request_id)
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    counts.projection_targets = projection as i64;

    counts.export_targets = materialize_export_targets_conn(&mut *conn, request_id, related).await?;
    Ok(counts)
}

async fn materialize_export_targets_conn(
    conn: &mut PgConnection,
    request_id: Uuid,
    related: &[String],
) -> Result<i64, ErasureError> {
    let inserted = sqlx::query(
        "INSERT INTO ops.erasure_targets (request_id, kind, object_id, result) \
         SELECT $1, 'export_file', e.export_id::text, \
                jsonb_build_object('file_path', e.file_path) \
           FROM analytics.export_jobs e \
          WHERE e.params->>'user_id' = ANY($2::text[]) \
             OR e.params->>'subject_id' = ANY($2::text[]) \
             OR EXISTS ( \
                  SELECT 1 FROM jsonb_array_elements_text( \
                    CASE WHEN jsonb_typeof(e.params->'user_ids') = 'array' \
                         THEN e.params->'user_ids' ELSE '[]'::jsonb END) AS uid(value) \
                   WHERE uid.value = ANY($2::text[]) \
                ) \
         ON CONFLICT (request_id, kind, object_id) DO UPDATE \
         SET result = CASE WHEN ops.erasure_targets.result ? 'file_path' \
                           THEN ops.erasure_targets.result ELSE EXCLUDED.result END, \
             state = CASE WHEN ops.erasure_targets.state = 'done' \
                          THEN 'pending' ELSE ops.erasure_targets.state END, \
             updated_at = clock_timestamp()",
    )
    .bind(request_id)
    .bind(related)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    Ok(inserted as i64)
}

pub async fn materialize_export_targets(
    pool: &PgPool,
    request_id: Uuid,
    related: &[String],
) -> Result<i64, ErasureError> {
    let mut tx = pool.begin().await?;
    let n = materialize_export_targets_conn(&mut tx, request_id, related).await?;
    tx.commit().await?;
    Ok(n)
}

pub async fn reset_claimed_targets(
    pool: &PgPool,
    request_id: Uuid,
    kind: &str,
) -> Result<u64, ErasureError> {
    let n = sqlx::query(
        "UPDATE ops.erasure_targets \
            SET state = 'pending', lease_id = NULL, lease_until = NULL, \
                updated_at = clock_timestamp() \
          WHERE request_id = $1 AND kind = $2 AND state IN ('claimed', 'rewriting')",
    )
    .bind(request_id)
    .bind(kind)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(n)
}

#[derive(Debug, Clone)]
pub struct ClaimedTarget {
    pub target_id: Uuid,
    pub request_id: Uuid,
    pub kind: String,
    pub object_id: String,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub result: Value,
    pub lease_id: Uuid,
    pub fencing_token: i64,
    pub attempts: i32,
}

pub async fn claim_next_target(
    pool: &PgPool,
    request_id: Uuid,
    kind: &str,
    config: &ErasureConfig,
) -> Result<Option<ClaimedTarget>, ErasureError> {
    let mut tx = pool.begin().await?;
    let row: Option<(Uuid, String, Option<DateTime<Utc>>, Option<DateTime<Utc>>, Value)> =
        sqlx::query_as(
            "SELECT target_id, object_id, window_start, window_end, result \
               FROM ops.erasure_targets \
              WHERE request_id = $1 AND kind = $2 AND attempts < $3 \
                AND (state = 'pending' \
                     OR (state IN ('failed', 'claimed', 'rewriting') \
                         AND (lease_until IS NULL OR lease_until < clock_timestamp()))) \
              ORDER BY updated_at ASC, target_id ASC LIMIT 1 \
              FOR UPDATE SKIP LOCKED",
        )
        .bind(request_id)
        .bind(kind)
        .bind(config.max_target_attempts)
        .fetch_optional(&mut *tx)
        .await?;
    let Some((target_id, object_id, window_start, window_end, result)) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let lease_id = Uuid::now_v7();
    let (fencing_token, attempts): (i64, i32) = sqlx::query_as(
        "UPDATE ops.erasure_targets \
            SET state = 'claimed', lease_id = $2, \
                lease_until = clock_timestamp() + make_interval(secs => $3), \
                fencing_token = fencing_token + 1, attempts = attempts + 1, \
                updated_at = clock_timestamp() \
          WHERE target_id = $1 \
          RETURNING fencing_token, attempts",
    )
    .bind(target_id)
    .bind(lease_id)
    .bind(config.lease_ttl_seconds as f64)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(ClaimedTarget {
        target_id,
        request_id,
        kind: kind.to_string(),
        object_id,
        window_start,
        window_end,
        result,
        lease_id,
        fencing_token,
        attempts,
    }))
}

async fn fail_target(
    pool: &PgPool,
    claim: &ClaimedTarget,
    config: &ErasureConfig,
    code: &str,
) -> Result<(), ErasureError> {
    let backoff = config.backoff_seconds(claim.attempts);
    sqlx::query(
        "UPDATE ops.erasure_targets \
            SET state = 'failed', lease_id = NULL, \
                lease_until = CASE WHEN attempts >= $4 THEN NULL \
                                   ELSE clock_timestamp() + make_interval(secs => $5) END, \
                last_error = $6, updated_at = clock_timestamp() \
          WHERE target_id = $1 AND lease_id = $2 AND fencing_token = $3 \
            AND state IN ('claimed', 'rewriting')",
    )
    .bind(claim.target_id)
    .bind(claim.lease_id)
    .bind(claim.fencing_token)
    .bind(config.max_target_attempts)
    .bind(backoff)
    .bind(code)
    .execute(pool)
    .await?;
    Ok(())
}

async fn complete_target_claimed(
    conn: &mut PgConnection,
    claim: &ClaimedTarget,
    new_state: &str,
    output_object_id: Option<&str>,
    rows_removed: i64,
    result_merge: &Value,
) -> Result<(), ErasureError> {
    let updated = sqlx::query(
        "UPDATE ops.erasure_targets \
            SET state = $4, \
                output_object_id = COALESCE($5, output_object_id), \
                rows_removed = $6, \
                result = result || $7::jsonb, \
                lease_id = NULL, lease_until = NULL, last_error = NULL, \
                updated_at = clock_timestamp() \
          WHERE target_id = $1 AND lease_id = $2 AND fencing_token = $3 \
            AND state IN ('claimed', 'rewriting')",
    )
    .bind(claim.target_id)
    .bind(claim.lease_id)
    .bind(claim.fencing_token)
    .bind(new_state)
    .bind(output_object_id)
    .bind(rows_removed)
    .bind(result_merge)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if updated != 1 {
        return Err(ErasureError::stale());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Window locking
// ---------------------------------------------------------------------------

async fn lock_window_advisory(
    conn: &mut PgConnection,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
) -> Result<(), ErasureError> {
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('events.window:' || \
         (extract(epoch from $1) * 1000000)::bigint::text || ':' || \
         (extract(epoch from $2) * 1000000)::bigint::text, 0))",
    )
    .bind(window_start)
    .bind(window_end)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn lock_window_for_erasure(
    pool: &PgPool,
    request_id: Uuid,
    claim: &ClaimedTarget,
) -> Result<(), ErasureError> {
    let (Some(ws), Some(we)) = (claim.window_start, claim.window_end) else {
        return Err(ErasureError::validation(
            "erasure.target_window_missing",
            "event_block target has no window bounds",
        ));
    };
    let mut tx = pool.begin().await?;
    lock_window_advisory(&mut tx, ws, we).await?;
    let inserted: Option<(String,)> = sqlx::query_as(
        "INSERT INTO events.compaction_windows \
         (window_start, window_end, tenant_id, state, updated_at) \
         VALUES ($1, $2, NULL, 'blocked_erasure', clock_timestamp()) \
         ON CONFLICT ON CONSTRAINT compaction_windows_window_tenant_key DO NOTHING \
         RETURNING state",
    )
    .bind(ws)
    .bind(we)
    .fetch_optional(&mut *tx)
    .await?;
    let previous_state = if inserted.is_some() {
        "none".to_string()
    } else {
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT state FROM events.compaction_windows \
              WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                FOR UPDATE",
        )
        .bind(ws)
        .bind(we)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((state,)) = row else {
            return Err(ErasureError::corrupt(
                "erasure.window_missing",
                "compaction window vanished while locking",
            ));
        };
        if matches!(state.as_str(), "sealing" | "resealing") {
            return Err(ErasureError::conflict(
                "erasure.window_busy",
                "compaction is sealing the target window",
            ));
        }
        if !matches!(
            state.as_str(),
            "open" | "sealable" | "sealed" | "blocked_erasure"
        ) {
            return Err(ErasureError::corrupt(
                "erasure.window_state_invalid",
                "unknown compaction window state",
            ));
        }
        if state != "blocked_erasure" {
            sqlx::query(
                "UPDATE events.compaction_windows \
                    SET state = 'blocked_erasure', updated_at = clock_timestamp() \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL",
            )
            .bind(ws)
            .bind(we)
            .execute(&mut *tx)
            .await?;
        }
        state
    };
    let acquired = sqlx::query(
        "INSERT INTO events.erasure_window_locks (window_start, window_end, request_id) \
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    )
    .bind(ws)
    .bind(we)
    .bind(request_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if acquired == 1 {
        sqlx::query(
            "UPDATE ops.erasure_targets \
                SET result = result || jsonb_build_object('window_previous_state', $2::text) \
              WHERE target_id = $1 AND NOT (result ? 'window_previous_state')",
        )
        .bind(claim.target_id)
        .bind(&previous_state)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn release_window_lock(
    conn: &mut PgConnection,
    request_id: Uuid,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    previous_state: Option<&str>,
) -> Result<(), ErasureError> {
    sqlx::query(
        "DELETE FROM events.erasure_window_locks \
          WHERE window_start = $1 AND window_end = $2 AND request_id = $3",
    )
    .bind(window_start)
    .bind(window_end)
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events.erasure_window_locks \
          WHERE window_start = $1 AND window_end = $2",
    )
    .bind(window_start)
    .bind(window_end)
    .fetch_one(&mut *conn)
    .await?;
    if remaining > 0 {
        return Ok(());
    }
    let prior: Option<String> = match previous_state {
        Some(state) if state != "blocked_erasure" => Some(state.to_string()),
        _ => {
            sqlx::query_scalar(
                "SELECT result->>'window_previous_state' FROM ops.erasure_targets \
                  WHERE window_start = $1 AND window_end = $2 \
                    AND result ? 'window_previous_state' \
                    AND result->>'window_previous_state' IN ('open', 'sealable', 'sealed', 'none') \
                  ORDER BY updated_at DESC LIMIT 1",
            )
            .bind(window_start)
            .bind(window_end)
            .fetch_optional(&mut *conn)
            .await?
        }
    };
    match prior.as_deref() {
        Some("none") => {
            sqlx::query(
                "DELETE FROM events.compaction_windows \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                    AND state = 'blocked_erasure'",
            )
            .bind(window_start)
            .bind(window_end)
            .execute(&mut *conn)
            .await?;
        }
        Some(state) if matches!(state, "open" | "sealable" | "sealed") => {
            sqlx::query(
                "UPDATE events.compaction_windows \
                    SET state = $3, updated_at = clock_timestamp() \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                    AND state = 'blocked_erasure'",
            )
            .bind(window_start)
            .bind(window_end)
            .bind(state)
            .execute(&mut *conn)
            .await?;
        }
        Some("blocked_erasure") => {}
        _ => {
            sqlx::query(
                "UPDATE events.compaction_windows \
                    SET state = 'sealed', updated_at = clock_timestamp() \
                  WHERE window_start = $1 AND window_end = $2 AND tenant_id IS NULL \
                    AND state = 'blocked_erasure'",
            )
            .bind(window_start)
            .bind(window_end)
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Block rewrite
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RewriteSummary {
    pub request_id: Option<Uuid>,
    pub blocks_scanned: i64,
    pub targets_processed: i64,
    pub blocks_rewritten: i64,
    pub blocks_retired: i64,
    pub rows_removed: i64,
    pub rows_remaining: i64,
    pub outputs: Vec<Uuid>,
}

#[derive(Debug, Clone)]
pub struct BlockRewriter {
    pool: PgPool,
    config: ErasureConfig,
}

impl BlockRewriter {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            config: ErasureConfig::from_env(),
        }
    }

    pub fn with_config(pool: PgPool, config: ErasureConfig) -> Self {
        Self { pool, config }
    }

    pub fn config(&self) -> ErasureConfig {
        self.config
    }

    /// Rewrite every visible block containing rows for `customer_id` (and its
    /// merge group / tombstone group) into new generations excluding them.
    pub async fn rewrite_excluding(
        &self,
        customer_id: &str,
    ) -> Result<RewriteSummary, ErasureError> {
        if customer_id.trim().is_empty() || customer_id.len() > 128 || customer_id.contains('\0') {
            return Err(ErasureError::validation(
                "erasure.invalid_subject",
                "customer id is invalid",
            ));
        }
        let (request_id, related) = subject_context(&self.pool, customer_id).await?;
        match request_id {
            Some(request_id) => {
                self.rewrite_request(&request_id, &related).await
            }
            None => self.rewrite_standalone(&related).await,
        }
    }

    async fn rewrite_request(
        &self,
        request_id: &Uuid,
        related: &[String],
    ) -> Result<RewriteSummary, ErasureError> {
        let mut summary = RewriteSummary {
            request_id: Some(*request_id),
            ..Default::default()
        };
        reset_claimed_targets(&self.pool, *request_id, "event_block").await?;
        let counts = materialize_block_targets(&self.pool, *request_id, related).await?;
        summary.blocks_scanned = counts.blocks_scanned;
        cleanup_verified_block_targets(&self.pool, *request_id).await?;
        let mut processed: i64 = 0;
        loop {
            if processed >= self.config.max_targets_per_step {
                break;
            }
            let Some(claim) =
                claim_next_target(&self.pool, *request_id, "event_block", &self.config).await?
            else {
                break;
            };
            processed += 1;
            summary.targets_processed += 1;
            match self
                .rewrite_claimed_block(request_id, &claim, related)
                .await
            {
                Ok(outcome) => {
                    summary.blocks_rewritten += outcome.rewritten;
                    summary.blocks_retired += outcome.retired;
                    summary.rows_removed += outcome.rows_removed;
                    summary.rows_remaining += outcome.rows_remaining;
                    summary.outputs.extend(outcome.outputs);
                }
                Err(error) => {
                    let _ = fail_target(&self.pool, &claim, &self.config, error.code()).await;
                    return Err(error);
                }
            }
        }
        cleanup_verified_block_targets(&self.pool, *request_id).await?;
        let remaining: Vec<(String,)> = sqlx::query_as(
            "SELECT state FROM ops.erasure_targets \
              WHERE request_id = $1 AND kind = 'event_block' \
                AND state IN ('pending', 'claimed', 'rewriting', 'failed', 'verified')",
        )
        .bind(request_id)
        .fetch_all(&self.pool)
        .await?;
        if !remaining.is_empty() {
            return Err(ErasureError::conflict(
                "erasure.targets_pending",
                "block rewrite targets remain after bounded processing",
            ));
        }
        Ok(summary)
    }

    async fn rewrite_claimed_block(
        &self,
        request_id: &Uuid,
        claim: &ClaimedTarget,
        related: &[String],
    ) -> Result<BlockClaimOutcome, ErasureError> {
        lock_window_for_erasure(&self.pool, *request_id, claim).await?;
        let block_id = Uuid::parse_str(&claim.object_id).map_err(|_| {
            ErasureError::validation("erasure.invalid_target", "event_block target id is invalid")
        })?;
        let repo = PgBlockRepo::new(self.pool.clone());
        let source = match repo.load_block(block_id).await {
            Ok(record) => record,
            Err(BlockError::NotFound { .. }) => {
                return self
                    .settle_skipped(claim, related, "source_missing", Value::Null)
                    .await;
            }
            Err(error) => return Err(error.into()),
        };
        if source.state != BlockState::Ready || source.superseded_by.is_some() {
            return self
                .settle_skipped(claim, related, "source_superseded", Value::Null)
                .await;
        }
        let related_set: HashSet<&str> = related.iter().map(String::as_str).collect();
        let events = decode_block_events(&source.data)?;
        if events.len() as i64 != source.meta.row_count {
            return Err(ErasureError::corrupt(
                "erasure.row_count_mismatch",
                "decoded block row count differs from metadata",
            ));
        }
        let input_rows = events.len() as i64;
        let kept: Vec<EventEnvelope> = events
            .into_iter()
            .filter(|event| !event_matches_subjects(event, &related_set))
            .collect();
        let removed_rows = input_rows - kept.len() as i64;
        if removed_rows == 0 {
            return self
                .settle_skipped(
                    claim,
                    related,
                    "no_matching_rows",
                    json!({"input_rows": input_rows}),
                )
                .await;
        }
        let outputs = if kept.is_empty() {
            Vec::new()
        } else {
            let merger = Merger::new(self.pool.clone(), CompactionConfig::default())?;
            let options = MergeOptions {
                level: source.meta.level,
                window_start: source.meta.window_start,
                window_end: source.meta.window_end,
                generation: source.meta.generation.saturating_add(1),
            };
            let outputs = merger.merge_events(kept, &options).await?;
            let total: i64 = outputs.iter().map(|o| o.meta.row_count).sum();
            if total != input_rows - removed_rows {
                return Err(ErasureError::corrupt(
                    "erasure.output_row_mismatch",
                    "rewritten block row count does not reconcile",
                ));
            }
            for output in &outputs {
                let decoded = decode_block_events(&output.bytes)?;
                if decoded.len() as i64 != output.meta.row_count {
                    return Err(ErasureError::corrupt(
                        "erasure.output_row_mismatch",
                        "rewritten block decoded row count differs from metadata",
                    ));
                }
                if decoded
                    .iter()
                    .any(|event| event_matches_subjects(event, &related_set))
                {
                    return Err(ErasureError::corrupt(
                        "erasure.output_contains_subject",
                        "rewritten block still contains subject rows",
                    ));
                }
            }
            outputs
        };
        let output_block_ids: Vec<Uuid> = outputs.iter().map(|o| o.meta.block_id).collect();
        let output_rows: i64 = outputs.iter().map(|o| o.meta.row_count).sum();
        let (ws, we) = (source.meta.window_start, source.meta.window_end);
        let mut tx = self.pool.begin().await?;
        lock_window_advisory(&mut tx, ws, we).await?;
        crate::blocks::lock_manifest(&mut tx, MANIFEST_SCOPE).await?;
        let target_state: Option<(String, Option<Uuid>, i64)> = sqlx::query_as(
            "SELECT state, lease_id, fencing_token FROM ops.erasure_targets \
              WHERE target_id = $1 FOR UPDATE",
        )
        .bind(claim.target_id)
        .fetch_optional(&mut *tx)
        .await?;
        match target_state {
            Some((state, Some(lease_id), token))
                if matches!(state.as_str(), "claimed" | "rewriting")
                    && lease_id == claim.lease_id
                    && token == claim.fencing_token => {}
            _ => return Err(ErasureError::stale()),
        }
        let latest: Option<Vec<Uuid>> = sqlx::query_scalar(
            "SELECT visible_blocks FROM events.block_manifest \
              WHERE scope = $1 ORDER BY epoch DESC LIMIT 1",
        )
        .bind(MANIFEST_SCOPE)
        .fetch_optional(&mut *tx)
        .await?;
        let latest = latest.unwrap_or_default();
        if !latest.contains(&block_id) {
            tx.rollback().await?;
            return self
                .settle_skipped(claim, related, "source_superseded", Value::Null)
                .await;
        }
        let earliest_unsealed: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT MIN(occurred_at) FROM events.events \
              WHERE occurred_at < $1 AND compacted_seq IS NULL",
        )
        .bind(we)
        .fetch_one(&mut *tx)
        .await?;
        let cutoff = earliest_unsealed.unwrap_or(we);
        if cutoff > we {
            return Err(ErasureError::corrupt(
                "erasure.invalid_cutoff",
                "computed manifest cutoff exceeds window end",
            ));
        }
        let mut visible: Vec<Uuid> = latest.into_iter().filter(|id| *id != block_id).collect();
        visible.extend_from_slice(&output_block_ids);
        if visible.len() > MAX_VISIBLE_BLOCKS {
            return Err(ErasureError::conflict(
                "manifest.visible_blocks_limit_exceeded",
                "visible manifest would exceed the block bound",
            ));
        }
        for output in &outputs {
            repo.stage_block(&mut tx, &output.meta, &output.bytes)
                .await?;
        }
        let output_first = output_block_ids.first().copied();
        let mut transition =
            ManifestTransition::new(MANIFEST_SCOPE, ws, we, visible, cutoff);
        transition.supersede = vec![SupersedeBlock {
            block_id,
            superseded_by: output_first,
        }];
        transition.notes = json!({
            "kind": "erasure_rewrite",
            "request_id": request_id.to_string(),
            "target_id": claim.target_id.to_string(),
            "source_block_id": block_id.to_string(),
            "output_block_ids": output_block_ids,
            "rows_removed": removed_rows,
            "rows_remaining": output_rows,
            "generation": source.meta.generation.saturating_add(1),
        });
        let epoch = repo.commit_generation(&mut tx, transition).await?;
        let output_checksum = outputs.first().map(|o| o.meta.checksum_sha256.to_vec());
        let output_generation = outputs.first().map(|o| o.meta.generation);
        sqlx::query(
            "INSERT INTO ops.erasure_rewrites \
             (request_id, target_id, source_block_id, output_block_id, source_generation, \
              output_generation, source_checksum_sha256, output_checksum_sha256, \
              input_rows, removed_rows, output_rows, manifest_epoch) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
             ON CONFLICT DO NOTHING",
        )
        .bind(request_id)
        .bind(claim.target_id)
        .bind(block_id)
        .bind(output_first)
        .bind(source.meta.generation)
        .bind(output_generation)
        .bind(source.meta.checksum_sha256.as_slice())
        .bind(output_checksum.as_deref())
        .bind(input_rows)
        .bind(removed_rows)
        .bind(output_rows)
        .bind(epoch.epoch)
        .execute(&mut *tx)
        .await?;
        let result_merge = json!({
            "manifest_epoch": epoch.epoch,
            "source_generation": source.meta.generation,
            "output_generation": output_generation,
            "output_block_ids": output_block_ids,
            "input_rows": input_rows,
            "removed_rows": removed_rows,
            "output_rows": output_rows,
            "window_start": ws,
            "window_end": we,
        });
        let updated = sqlx::query(
            "UPDATE ops.erasure_targets \
                SET state = 'verified', \
                    output_object_id = $4, \
                    rows_removed = $5, \
                    result = result || $6::jsonb, \
                    lease_id = NULL, lease_until = NULL, last_error = NULL, \
                    updated_at = clock_timestamp() \
              WHERE target_id = $1 AND lease_id = $2 AND fencing_token = $3 \
                AND state IN ('claimed', 'rewriting')",
        )
        .bind(claim.target_id)
        .bind(claim.lease_id)
        .bind(claim.fencing_token)
        .bind(output_first.map(|id| id.to_string()))
        .bind(removed_rows)
        .bind(&result_merge)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if updated != 1 {
            return Err(ErasureError::stale());
        }
        tx.commit().await?;

        // Post-commit cleanup: retire the superseded block and finish target.
        let mut cleanup = self.pool.begin().await?;
        let block_state: Option<(String,)> = sqlx::query_as(
            "SELECT state FROM events.event_blocks WHERE block_id = $1 FOR UPDATE",
        )
        .bind(block_id)
        .fetch_optional(&mut *cleanup)
        .await?;
        match block_state.as_ref().map(|(state,)| state.as_str()) {
            Some("retiring") => {
                let repo = PgBlockRepo::new(self.pool.clone());
                repo.mark_deleted(&mut cleanup, &[block_id]).await?;
            }
            Some("deleted") => {}
            _ => {
                return Err(ErasureError::conflict(
                    "erasure.source_not_retiring",
                    "rewritten source block is not retiring after commit",
                ));
            }
        }
        let result_patch = json!({"cleanup": "done"});
        sqlx::query(
            "UPDATE ops.erasure_targets \
                SET state = 'done', result = result || $3::jsonb, \
                    updated_at = clock_timestamp() \
              WHERE target_id = $1 AND state = 'verified' AND fencing_token = $2",
        )
        .bind(claim.target_id)
        .bind(claim.fencing_token)
        .bind(&result_patch)
        .execute(&mut *cleanup)
        .await?;
        let previous_state: Option<String> = sqlx::query_scalar(
            "SELECT result->>'window_previous_state' FROM ops.erasure_targets \
              WHERE target_id = $1",
        )
        .bind(claim.target_id)
        .fetch_optional(&mut *cleanup)
        .await?
        .flatten();
        release_window_lock(
            &mut cleanup,
            *request_id,
            ws,
            we,
            previous_state.as_deref(),
        )
        .await?;
        cleanup.commit().await?;
        Ok(BlockClaimOutcome {
            rewritten: if output_block_ids.is_empty() { 0 } else { 1 },
            retired: if output_block_ids.is_empty() { 1 } else { 1 },
            rows_removed: removed_rows,
            rows_remaining: output_rows,
            outputs: output_block_ids,
        })
    }

    async fn settle_skipped(
        &self,
        claim: &ClaimedTarget,
        _related: &[String],
        reason: &str,
        result_patch: Value,
    ) -> Result<BlockClaimOutcome, ErasureError> {
        let mut tx = self.pool.begin().await?;
        complete_target_claimed(
            &mut tx,
            claim,
            "skipped",
            None,
            0,
            &json!({"reason": reason, "detail": result_patch}),
        )
        .await?;
        if let (Some(ws), Some(we)) = (claim.window_start, claim.window_end) {
            let previous_state: Option<String> = sqlx::query_scalar(
                "SELECT result->>'window_previous_state' FROM ops.erasure_targets \
                  WHERE target_id = $1",
            )
            .bind(claim.target_id)
            .fetch_optional(&mut *tx)
            .await?
            .flatten();
            release_window_lock(
                &mut tx,
                claim.request_id,
                ws,
                we,
                previous_state.as_deref(),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(BlockClaimOutcome::default())
    }

    async fn rewrite_standalone(
        &self,
        related: &[String],
    ) -> Result<RewriteSummary, ErasureError> {
        let related_set: HashSet<&str> = related.iter().map(String::as_str).collect();
        let mut summary = RewriteSummary::default();
        let mut tx = self.pool.begin().await?;
        let snapshot = ReadSnapshot::latest(MANIFEST_SCOPE).with_max_blocks(MAX_VISIBLE_BLOCKS);
        let visible = crate::blocks::query_visible_blocks(&mut tx, &snapshot)
            .await
            .map_err(ErasureError::from)?;
        summary.blocks_scanned = visible.len() as i64;
        let mut matched = Vec::new();
        for meta in visible {
            let block = crate::blocks::query_load_block(&mut tx, meta.block_id)
                .await
                .map_err(ErasureError::from)?;
            let events = decode_block_events(&block.data)?;
            if events
                .iter()
                .any(|event| event_matches_subjects(event, &related_set))
            {
                matched.push(block);
            }
        }
        tx.commit().await?;
        let repo = PgBlockRepo::new(self.pool.clone());
        for source in matched {
            let events = decode_block_events(&source.data)?;
            let input_rows = events.len() as i64;
            let kept: Vec<EventEnvelope> = events
                .into_iter()
                .filter(|event| !event_matches_subjects(event, &related_set))
                .collect();
            let removed_rows = input_rows - kept.len() as i64;
            if removed_rows == 0 {
                continue;
            }
            let outputs = if kept.is_empty() {
                Vec::new()
            } else {
                let merger = Merger::new(self.pool.clone(), CompactionConfig::default())?;
                let options = MergeOptions {
                    level: source.meta.level,
                    window_start: source.meta.window_start,
                    window_end: source.meta.window_end,
                    generation: source.meta.generation.saturating_add(1),
                };
                merger.merge_events(kept, &options).await?
            };
            let output_block_ids: Vec<Uuid> = outputs.iter().map(|o| o.meta.block_id).collect();
            let output_rows: i64 = outputs.iter().map(|o| o.meta.row_count).sum();
            let (ws, we) = (source.meta.window_start, source.meta.window_end);
            let mut tx = self.pool.begin().await?;
            lock_window_advisory(&mut tx, ws, we).await?;
            crate::blocks::lock_manifest(&mut tx, MANIFEST_SCOPE).await?;
            let latest: Option<Vec<Uuid>> = sqlx::query_scalar(
                "SELECT visible_blocks FROM events.block_manifest \
                  WHERE scope = $1 ORDER BY epoch DESC LIMIT 1",
            )
            .bind(MANIFEST_SCOPE)
            .fetch_optional(&mut *tx)
            .await?;
            let latest = latest.unwrap_or_default();
            if !latest.contains(&source.meta.block_id) {
                tx.rollback().await?;
                continue;
            }
            let earliest_unsealed: Option<DateTime<Utc>> = sqlx::query_scalar(
                "SELECT MIN(occurred_at) FROM events.events \
                  WHERE occurred_at < $1 AND compacted_seq IS NULL",
            )
            .bind(we)
            .fetch_one(&mut *tx)
            .await?;
            let cutoff = earliest_unsealed.unwrap_or(we);
            let mut visible: Vec<Uuid> = latest
                .into_iter()
                .filter(|id| *id != source.meta.block_id)
                .collect();
            visible.extend_from_slice(&output_block_ids);
            if visible.len() > MAX_VISIBLE_BLOCKS {
                return Err(ErasureError::conflict(
                    "manifest.visible_blocks_limit_exceeded",
                    "visible manifest would exceed the block bound",
                ));
            }
            for output in &outputs {
                repo.stage_block(&mut tx, &output.meta, &output.bytes)
                    .await?;
            }
            let output_first = output_block_ids.first().copied();
            let mut transition = ManifestTransition::new(MANIFEST_SCOPE, ws, we, visible, cutoff);
            transition.supersede = vec![SupersedeBlock {
                block_id: source.meta.block_id,
                superseded_by: output_first,
            }];
            transition.notes = json!({
                "kind": "erasure_rewrite_standalone",
                "source_block_id": source.meta.block_id.to_string(),
                "output_block_ids": output_block_ids,
                "rows_removed": removed_rows,
            });
            let epoch = repo.commit_generation(&mut tx, transition).await?;
            repo.mark_deleted(&mut tx, &[source.meta.block_id]).await?;
            let output_checksum = outputs.first().map(|o| o.meta.checksum_sha256.to_vec());
            let output_generation = outputs.first().map(|o| o.meta.generation);
            sqlx::query(
                "INSERT INTO ops.erasure_rewrites \
                 (request_id, target_id, source_block_id, output_block_id, source_generation, \
                  output_generation, source_checksum_sha256, output_checksum_sha256, \
                  input_rows, removed_rows, output_rows, manifest_epoch) \
                 VALUES (NULL, NULL, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(source.meta.block_id)
            .bind(output_first)
            .bind(source.meta.generation)
            .bind(output_generation)
            .bind(source.meta.checksum_sha256.as_slice())
            .bind(output_checksum.as_deref())
            .bind(input_rows)
            .bind(removed_rows)
            .bind(output_rows)
            .bind(epoch.epoch)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            summary.targets_processed += 1;
            summary.blocks_rewritten += if output_block_ids.is_empty() { 0 } else { 1 };
            summary.blocks_retired += 1;
            summary.rows_removed += removed_rows;
            summary.rows_remaining += output_rows;
            summary.outputs.extend(output_block_ids);
        }
        Ok(summary)
    }
}

#[derive(Debug, Clone, Default)]
struct BlockClaimOutcome {
    rewritten: i64,
    retired: i64,
    rows_removed: i64,
    rows_remaining: i64,
    outputs: Vec<Uuid>,
}

pub async fn cleanup_verified_block_targets(
    pool: &PgPool,
    request_id: Uuid,
) -> Result<u64, ErasureError> {
    let rows: Vec<(Uuid, String, Option<Uuid>, i64, Value)> = sqlx::query_as(
        "SELECT target_id, object_id, lease_id, fencing_token, result \
           FROM ops.erasure_targets \
          WHERE request_id = $1 AND kind = 'event_block' AND state = 'verified' \
          ORDER BY updated_at ASC",
    )
    .bind(request_id)
    .fetch_all(pool)
    .await?;
    let repo = PgBlockRepo::new(pool.clone());
    let mut done = 0;
    for (target_id, object_id, _lease, fencing_token, result) in rows {
        let block_id = Uuid::parse_str(&object_id).map_err(|_| {
            ErasureError::validation("erasure.invalid_target", "event_block target id is invalid")
        })?;
        let mut tx = pool.begin().await?;
        let block_state: Option<(String,)> = sqlx::query_as(
            "SELECT state FROM events.event_blocks WHERE block_id = $1 FOR UPDATE",
        )
        .bind(block_id)
        .fetch_optional(&mut *tx)
        .await?;
        match block_state.as_ref().map(|(state,)| state.as_str()) {
            Some("retiring") => {
                repo.mark_deleted(&mut tx, &[block_id]).await?;
            }
            Some("deleted") | None => {}
            _ => {
                return Err(ErasureError::conflict(
                    "erasure.source_not_retiring",
                    "rewritten source block is not retiring during cleanup",
                ));
            }
        }
        let updated = sqlx::query(
            "UPDATE ops.erasure_targets \
                SET state = 'done', result = result || '{\"cleanup\":\"done\"}'::jsonb, \
                    updated_at = clock_timestamp() \
              WHERE target_id = $1 AND state = 'verified' AND fencing_token = $2",
        )
        .bind(target_id)
        .bind(fencing_token)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if updated == 1 {
            let ws = result
                .get("window_start")
                .and_then(|v| v.as_str())
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc));
            let we = result
                .get("window_end")
                .and_then(|v| v.as_str())
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc));
            if let (Some(ws), Some(we)) = (ws, we) {
                let previous = result
                    .get("window_previous_state")
                    .and_then(Value::as_str);
                release_window_lock(&mut tx, request_id, ws, we, previous).await?;
            }
            done += 1;
        }
        tx.commit().await?;
    }
    Ok(done)
}

pub async fn rewrite_blocks_for_request(
    pool: &PgPool,
    request_id: Uuid,
    related: &[String],
    config: &ErasureConfig,
) -> Result<RewriteSummary, ErasureError> {
    BlockRewriter::with_config(pool.clone(), *config)
        .rewrite_request(&request_id, related)
        .await
}

// ---------------------------------------------------------------------------
// Derived projection/search purge
// ---------------------------------------------------------------------------

struct StaticProjectionPolicy {
    projection: &'static str,
    table_schema: &'static str,
    table_name: &'static str,
    subject_column: Option<&'static str>,
    policy: &'static str,
    kind: &'static str,
    delete_sql: Option<&'static str>,
}

const PROJECTION_POLICIES: [StaticProjectionPolicy; 6] = [
    StaticProjectionPolicy {
        projection: "profile_attributes",
        table_schema: "identity",
        table_name: "profile_attributes",
        subject_column: Some("user_id"),
        policy: "subject_delete",
        kind: "search_segment",
        delete_sql: Some("DELETE FROM identity.profile_attributes WHERE user_id = $1"),
    },
    StaticProjectionPolicy {
        projection: "profile_tags",
        table_schema: "identity",
        table_name: "profile_tags",
        subject_column: Some("user_id"),
        policy: "subject_delete",
        kind: "search_segment",
        delete_sql: Some("DELETE FROM identity.profile_tags WHERE user_id = $1"),
    },
    StaticProjectionPolicy {
        projection: "customer_features",
        table_schema: "identity",
        table_name: "customer_features",
        subject_column: Some("customer_id"),
        policy: "subject_delete",
        kind: "projection_bucket",
        delete_sql: Some("DELETE FROM identity.customer_features WHERE customer_id = $1"),
    },
    StaticProjectionPolicy {
        projection: "user_daily_features",
        table_schema: "analytics",
        table_name: "user_daily_features",
        subject_column: Some("user_id"),
        policy: "subject_delete",
        kind: "projection_bucket",
        delete_sql: Some("DELETE FROM analytics.user_daily_features WHERE user_id = $1"),
    },
    StaticProjectionPolicy {
        projection: "usage_counters",
        table_schema: "app",
        table_name: "usage_counters",
        subject_column: Some("user_id"),
        policy: "subject_delete",
        kind: "projection_bucket",
        delete_sql: Some("DELETE FROM app.usage_counters WHERE user_id = $1"),
    },
    StaticProjectionPolicy {
        projection: "segment_counts_daily",
        table_schema: "analytics",
        table_name: "segment_counts_daily",
        subject_column: None,
        policy: "aggregate_retain",
        kind: "aggregate",
        delete_sql: None,
    },
];

async fn ensure_projection_policies(conn: &mut PgConnection) -> Result<(), ErasureError> {
    let rows: Vec<(String, String, String, Option<String>, String)> = sqlx::query_as(
        "SELECT projection, table_schema, table_name, subject_column, policy \
           FROM ops.projection_erasure_policies",
    )
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        let Some(registered) = PROJECTION_POLICIES
            .iter()
            .find(|p| p.projection == row.0)
        else {
            return Err(ErasureError::validation(
                "erasure.projection_policy_unknown",
                "unknown projection erasure policy registered",
            ));
        };
        if registered.table_schema != row.1
            || registered.table_name != row.2
            || registered.subject_column != row.3.as_deref()
            || registered.policy != row.4
        {
            return Err(ErasureError::validation(
                "erasure.projection_policy_mismatch",
                "projection erasure policy registry does not match known schema",
            ));
        }
    }
    Ok(())
}

pub async fn bump_erasure_epoch(
    conn: &mut PgConnection,
    name: &str,
) -> Result<i64, ErasureError> {
    let epoch: i64 = sqlx::query_scalar(
        "INSERT INTO ops.erasure_epochs (name, epoch) VALUES ($1, 1) \
         ON CONFLICT (name) DO UPDATE \
         SET epoch = ops.erasure_epochs.epoch + 1, updated_at = clock_timestamp() \
         RETURNING epoch",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await?;
    Ok(epoch)
}

pub async fn purge_derived_targets(
    pool: &PgPool,
    request_id: Uuid,
    related: &[String],
    kind: &str,
    config: &ErasureConfig,
) -> Result<Value, ErasureError> {
    if !matches!(kind, "search_segment" | "projection_bucket") {
        return Err(ErasureError::validation(
            "erasure.invalid_target_kind",
            "unsupported derived target kind",
        ));
    }
    reset_claimed_targets(pool, request_id, kind).await?;
    let mut tx = pool.begin().await?;
    ensure_projection_policies(&mut tx).await?;
    materialize_derived_targets(&mut tx, request_id, related).await?;
    tx.commit().await?;

    let mut processed: i64 = 0;
    let mut rows_removed: i64 = 0;
    let mut per_table: serde_json::Map<String, Value> = serde_json::Map::new();
    loop {
        if processed >= config.max_targets_per_step {
            return Err(ErasureError::conflict(
                "erasure.targets_pending",
                "derived purge targets remain after bounded processing",
            ));
        }
        let Some(claim) = claim_next_target(pool, request_id, kind, config).await? else {
            break;
        };
        processed += 1;
        let mut tx = pool.begin().await?;
        ensure_projection_policies(&mut tx).await?;
        let mut removed_total: i64 = 0;
        for policy in PROJECTION_POLICIES.iter().filter(|p| p.kind == kind) {
            let Some(sql) = policy.delete_sql else {
                continue;
            };
            let n = sqlx::query(sql)
                .bind(&claim.object_id)
                .execute(&mut *tx)
                .await
                .map_err(|error| {
                    let err = ErasureError::from(error);
                    err
                });
            let n = match n {
                Ok(result) => result.rows_affected() as i64,
                Err(error) => {
                    drop(tx);
                    let _ = fail_target(pool, &claim, config, error.code()).await;
                    return Err(error);
                }
            };
            removed_total += n;
            if n > 0 {
                let entry = per_table
                    .entry(policy.projection.to_string())
                    .or_insert_with(|| json!(0));
                if let Some(current) = entry.as_i64() {
                    *entry = json!(current + n);
                }
            }
        }
        let epoch = bump_erasure_epoch(&mut tx, PROJECTION_EPOCH_NAME).await?;
        if let Err(error) = complete_target_claimed(
            &mut tx,
            &claim,
            "done",
            None,
            removed_total,
            &json!({
                "rows_removed": removed_total,
                "projection_epoch": epoch,
                "kind": kind,
            }),
        )
        .await
        {
            drop(tx);
            let _ = fail_target(pool, &claim, config, error.code()).await;
            return Err(error);
        }
        tx.commit().await?;
        rows_removed += removed_total;
    }
    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ops.erasure_targets \
          WHERE request_id = $1 AND kind = $2 \
            AND state IN ('pending', 'claimed', 'rewriting', 'failed')",
    )
    .bind(request_id)
    .bind(kind)
    .fetch_one(pool)
    .await?;
    if remaining > 0 {
        return Err(ErasureError::conflict(
            "erasure.targets_pending",
            "derived purge targets remain after processing",
        ));
    }
    Ok(json!({
        "kind": kind,
        "targets_processed": processed,
        "rows_removed": rows_removed,
        "tables": Value::Object(per_table),
    }))
}

// ---------------------------------------------------------------------------
// Exports
// ---------------------------------------------------------------------------

pub async fn delete_exports_for_request(
    pool: &PgPool,
    request_id: Uuid,
    related: &[String],
    export_dir: &str,
    config: &ErasureConfig,
) -> Result<Value, ErasureError> {
    reset_claimed_targets(pool, request_id, "export_file").await?;
    materialize_export_targets(pool, request_id, related).await?;
    let mut processed: i64 = 0;
    let mut rows_deleted: i64 = 0;
    let mut files_removed: i64 = 0;
    loop {
        if processed >= config.max_targets_per_step {
            return Err(ErasureError::conflict(
                "erasure.targets_pending",
                "export targets remain after bounded processing",
            ));
        }
        let Some(claim) = claim_next_target(pool, request_id, "export_file", config).await? else {
            break;
        };
        processed += 1;
        let file_path = claim
            .result
            .get("file_path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut file_removed = false;
        if !file_path.is_empty() {
            let full = match validate_export_path(export_dir, &file_path) {
                Ok(path) => path,
                Err(error) => {
                    let _ = fail_target(pool, &claim, config, error.code()).await;
                    return Err(error);
                }
            };
            match tokio::fs::remove_file(&full).await {
                Ok(()) => file_removed = true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {
                    let error = ErasureError::Filesystem {
                        code: "erasure.export_unlink_failed",
                        retryable: true,
                    };
                    let _ = fail_target(pool, &claim, config, error.code()).await;
                    return Err(error);
                }
            }
        }
        if file_removed {
            files_removed += 1;
        }
        let mut tx = pool.begin().await?;
        let deleted = sqlx::query("DELETE FROM analytics.export_jobs WHERE export_id::text = $1")
            .bind(&claim.object_id)
            .execute(&mut *tx)
            .await?
            .rows_affected() as i64;
        sqlx::query("DELETE FROM delivery.jobs WHERE payload->>'export_id' = $1")
            .bind(&claim.object_id)
            .execute(&mut *tx)
            .await?;
        if let Err(error) = complete_target_claimed(
            &mut tx,
            &claim,
            "done",
            None,
            deleted,
            &json!({
                "file_removed": file_removed,
                "export_row_deleted": deleted,
            }),
        )
        .await
        {
            let _ = tx.rollback().await;
            let _ = fail_target(pool, &claim, config, error.code()).await;
            return Err(error);
        }
        tx.commit().await?;
        rows_deleted += deleted;
    }
    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ops.erasure_targets \
          WHERE request_id = $1 AND kind = 'export_file' \
            AND state IN ('pending', 'claimed', 'rewriting', 'failed')",
    )
    .bind(request_id)
    .fetch_one(pool)
    .await?;
    if remaining > 0 {
        return Err(ErasureError::conflict(
            "erasure.targets_pending",
            "export targets remain after processing",
        ));
    }
    Ok(json!({
        "targets_processed": processed,
        "export_jobs": rows_deleted,
        "files_removed": files_removed,
    }))
}

pub async fn existing_export_file_count(
    pool: &PgPool,
    request_id: Uuid,
    export_dir: &str,
) -> Result<i64, ErasureError> {
    let rows: Vec<(Option<String>,)> = sqlx::query_as(
        "SELECT result->>'file_path' FROM ops.erasure_targets \
          WHERE request_id = $1 AND kind = 'export_file'",
    )
    .bind(request_id)
    .fetch_all(pool)
    .await?;
    let mut existing: i64 = 0;
    for (raw,) in rows {
        let Some(raw) = raw else { continue };
        if raw.is_empty() {
            continue;
        }
        let path = validate_export_path(export_dir, &raw)?;
        match tokio::fs::metadata(&path).await {
            Ok(_) => existing += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => existing += 1,
        }
    }
    Ok(existing)
}

// ---------------------------------------------------------------------------
// Verification helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct BlockScanSummary {
    pub blocks_scanned: i64,
    pub rows_scanned: i64,
    pub matching_blocks: i64,
    pub matching_rows: i64,
    pub matched_block_ids: Vec<Uuid>,
}

pub async fn scan_visible_blocks_for_subjects(
    pool: &PgPool,
    related: &[String],
) -> Result<BlockScanSummary, ErasureError> {
    let related_set: HashSet<&str> = related.iter().map(String::as_str).collect();
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let snapshot = ReadSnapshot::latest(MANIFEST_SCOPE).with_max_blocks(MAX_VISIBLE_BLOCKS);
    let visible = crate::blocks::query_visible_blocks(&mut tx, &snapshot)
        .await
        .map_err(ErasureError::from)?;
    let mut summary = BlockScanSummary::default();
    for meta in visible {
        summary.blocks_scanned += 1;
        let block = crate::blocks::query_load_block(&mut tx, meta.block_id)
            .await
            .map_err(ErasureError::from)?;
        let events = decode_block_events(&block.data)?;
        if events.len() as i64 != block.meta.row_count {
            return Err(ErasureError::corrupt(
                "erasure.row_count_mismatch",
                "block row count does not match metadata during verification",
            ));
        }
        summary.rows_scanned += events.len() as i64;
        let hits = events
            .iter()
            .filter(|event| event_matches_subjects(event, &related_set))
            .count() as i64;
        if hits > 0 {
            summary.matching_blocks += 1;
            summary.matching_rows += hits;
            summary.matched_block_ids.push(block.meta.block_id);
        }
    }
    tx.commit().await?;
    Ok(summary)
}

pub async fn count_open_targets(
    pool: &PgPool,
    request_id: Uuid,
) -> Result<i64, ErasureError> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ops.erasure_targets \
          WHERE request_id = $1 \
            AND state IN ('pending', 'claimed', 'rewriting', 'failed', 'verified')",
    )
    .bind(request_id)
    .fetch_one(pool)
    .await?;
    Ok(count)
}

#[derive(Debug, Clone)]
pub struct RewriteEvidenceRow {
    pub source_block_id: Uuid,
    pub output_block_id: Option<Uuid>,
    pub source_generation: i32,
    pub output_generation: Option<i32>,
    pub input_rows: i64,
    pub removed_rows: i64,
    pub output_rows: i64,
    pub manifest_epoch: Option<i64>,
    pub source_checksum_sha256: Vec<u8>,
    pub output_checksum_sha256: Option<Vec<u8>>,
}

pub async fn rewrites_for_request(
    conn: &mut PgConnection,
    request_id: Uuid,
) -> Result<Vec<RewriteEvidenceRow>, ErasureError> {
    let rows: Vec<(
        Uuid,
        Option<Uuid>,
        i32,
        Option<i32>,
        i64,
        i64,
        i64,
        Option<i64>,
        Vec<u8>,
        Option<Vec<u8>>,
    )> = sqlx::query_as(
        "SELECT source_block_id, output_block_id, source_generation, output_generation, \
                input_rows, removed_rows, output_rows, manifest_epoch, \
                source_checksum_sha256, output_checksum_sha256 \
           FROM ops.erasure_rewrites WHERE request_id = $1 \
          ORDER BY created_at ASC, rewrite_id ASC",
    )
    .bind(request_id)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| RewriteEvidenceRow {
            source_block_id: r.0,
            output_block_id: r.1,
            source_generation: r.2,
            output_generation: r.3,
            input_rows: r.4,
            removed_rows: r.5,
            output_rows: r.6,
            manifest_epoch: r.7,
            source_checksum_sha256: r.8,
            output_checksum_sha256: r.9,
        })
        .collect())
}

pub async fn insert_erasure_evidence(
    conn: &mut PgConnection,
    request_id: Uuid,
    step_name: &str,
    evidence_kind: &str,
    subject_hash: &[u8],
    object_id: Option<&str>,
    payload: &Value,
) -> Result<Uuid, ErasureError> {
    let digest = canonical_json_sha256(payload);
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO ops.erasure_evidence \
         (request_id, step_name, evidence_kind, subject_hash, object_id, payload, payload_sha256) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING evidence_id",
    )
    .bind(request_id)
    .bind(step_name)
    .bind(evidence_kind)
    .bind(subject_hash)
    .bind(object_id)
    .bind(payload)
    .bind(digest.as_slice())
    .fetch_one(&mut *conn)
    .await?;
    Ok(id)
}

pub async fn evidence_for_request(
    conn: &mut PgConnection,
    request_id: Uuid,
) -> Result<Vec<(String, String, Option<String>, Value, Vec<u8>)>, ErasureError> {
    let rows: Vec<(String, String, Option<String>, Value, Vec<u8>)> = sqlx::query_as(
        "SELECT step_name, evidence_kind, object_id, payload, payload_sha256 \
           FROM ops.erasure_evidence WHERE request_id = $1 ORDER BY created_at ASC",
    )
    .bind(request_id)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn export_path_rejects_traversal_and_absolute() {
        for bad in [
            "",
            "/etc/passwd",
            "../x",
            "a/../b",
            "a//b",
            "./a",
            "a\0b",
        ] {
            assert!(
                validate_export_path("/tmp/exports", bad).is_err(),
                "path must be rejected: {bad:?}"
            );
        }
        assert_eq!(
            validate_export_path("/tmp/exports", "2026/file.csv").unwrap(),
            PathBuf::from("/tmp/exports/2026/file.csv")
        );
    }

    #[test]
    fn merge_group_hash_is_order_independent() {
        let a = vec!["u2".to_string(), "u1".to_string()];
        let b = vec!["u1".to_string(), "u2".to_string()];
        assert_eq!(merge_group_hash(&a), merge_group_hash(&b));
        assert_ne!(merge_group_hash(&a), merge_group_hash(&["u1".to_string()]));
    }

    #[test]
    fn json_digest_is_stable_for_object_keys() {
        let a = json!({"b": 2, "a": [1, 2]});
        let b = json!({"a": [1, 2], "b": 2});
        assert_eq!(canonical_json_sha256(&a), canonical_json_sha256(&b));
        assert_ne!(canonical_json_sha256(&json!({"a": 1})), canonical_json_sha256(&json!({"a": 2})));
    }

    #[test]
    fn erasure_error_retryability_is_explicit() {
        assert!(!ErasureError::validation("x", "y").is_retryable());
        assert!(ErasureError::stale().is_retryable());
        assert!(ErasureError::conflict("x", "y").is_retryable());
        assert!(!ErasureError::Filesystem {
            code: "x",
            retryable: false
        }
        .is_retryable());
    }

    #[test]
    fn config_clamps_env_values() {
        let cfg = ErasureConfig {
            target_batch_size: 5,
            lease_ttl_seconds: 10,
            max_target_attempts: 3,
            max_targets_per_step: 100,
        };
        assert!(cfg.backoff_seconds(0) >= 0.1);
        assert!(cfg.backoff_seconds(20) <= 300.0);
    }
}

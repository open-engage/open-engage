//! STO-005 backfill of retained daily event partitions into immutable blocks.
//!
//! Backfill is resumable, fenced, and additive: it reuses the STO-003 sealer
//! to build blocks and verify row counts, ordered logical checksums, an
//! order-independent multiset digest and STO-004 hybrid query parity before a
//! window is marked verified. Source rows and partitions are never deleted
//! here; partition expiry is blocked by per-partition holds until verification
//! passes and the post-verification hold elapses. `expiry_only` mode marks
//! closed partitions so they may expire under retention without blocks (OQ-13).
//!
//! All SQL is parameterized and bounded. Every non-trivial ledger transition is
//! fenced by the window lease id and fencing token, so a crashed or stalled
//! worker cannot overwrite a newer owner's progress.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use open_engage_domain::{canonicalize, EventEnvelope, EventSource};
use open_engage_formats::{ColumnProjection, EventCodec, EventCodecV1};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::blocks::{BlockRepo, ManifestEpoch, PgBlockRepo, ReadSnapshot};
use crate::compaction::{
    fetch_source_rows_all_in, parse_seal_artifacts, seal_job_state, stream_block_events,
    CompactionConfig, CompactionError, CompactionWindow, Compactor, EnqueueOutcome, LogicalHasher,
    SealArtifacts, SealOutcome, Sealer, MANIFEST_SCOPE,
};
use crate::hybrid::{EventQuery, HybridEventReader, ProjectedEvent};
use crate::maintenance::{
    day_start, insert_partition_hold, lock_partitions, partition_bound, partition_day,
    partition_name, release_backfill_holds,
};

const BACKFILL_HOLD_PREFIX: &str = "backfill:";
const PARITY_LIMIT: u64 = 1_000;
const MAX_PARITY_DEPTH: u32 = 32;
const MAX_PARITY_SCANS: u32 = 100_000;
const MAX_HOLD_REVIEW_DAYS: i64 = 365;
const MAX_HOLD_AFTER_VERIFY_DAYS: i64 = 30;
const MAX_WINDOWS_PER_STEP: u32 = 1_000;

/// Backfill rollout mode (OQ-13 supports both full backfill and expiry-only).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillMode {
    Blocks,
    ExpiryOnly,
}

impl BackfillMode {
    pub fn parse(raw: &str) -> Result<Self, BackfillError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "blocks" | "backfill" => Ok(Self::Blocks),
            "expiry_only" | "expiry-only" | "expire" => Ok(Self::ExpiryOnly),
            _ => Err(BackfillError::validation(
                "backfill.invalid_mode",
                "mode must be blocks or expiry_only",
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocks => "blocks",
            Self::ExpiryOnly => "expiry_only",
        }
    }
}

/// Typed, sanitized backfill error. Raw database details/PII are not exposed.
#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error("backfill validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("backfill reconciliation failed ({code}): {detail}")]
    Reconciliation { code: &'static str, detail: String },
    #[error("backfill corruption ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("backfill deferred ({code})")]
    Deferred { code: &'static str },
    #[error("compaction: {0}")]
    Compaction(#[from] CompactionError),
    #[error("storage: {0}")]
    Storage(#[from] crate::StorageError),
    #[error("blocks: {0}")]
    Block(#[from] crate::blocks::BlockError),
    #[error("hybrid: {0}")]
    Hybrid(#[from] crate::hybrid::HybridError),
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
}

impl BackfillError {
    fn validation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Validation {
            code,
            detail: detail.into(),
        }
    }

    fn reconciliation(code: &'static str, detail: impl Into<String>) -> Self {
        Self::Reconciliation {
            code,
            detail: detail.into(),
        }
    }

    pub fn code(&self) -> String {
        let code = match self {
            Self::Validation { code, .. }
            | Self::Reconciliation { code, .. }
            | Self::Corrupt { code, .. }
            | Self::Deferred { code } => *code,
            Self::Compaction(error) => error.code(),
            Self::Storage(error) => match error {
                crate::StorageError::Db(_) => "backfill.database",
                crate::StorageError::Invalid(_) => "backfill.invalid",
                crate::StorageError::NotFound(_) => "backfill.not_found",
                crate::StorageError::Conflict(_) => "backfill.conflict",
                crate::StorageError::Runtime(_) => "backfill.runtime",
            },
            Self::Block(error) => error.code(),
            Self::Hybrid(error) => error.code(),
            Self::Database(_) => "backfill.database",
        };
        code.to_string()
    }

    fn retryable(&self) -> bool {
        match self {
            Self::Compaction(error) => error.is_retryable(),
            Self::Block(error) => error.is_retryable(),
            Self::Hybrid(error) => error.is_retryable(),
            Self::Database(_) | Self::Storage(crate::StorageError::Db(_)) => true,
            _ => false,
        }
    }
}

/// Validated backfill worker configuration.
#[derive(Debug, Clone)]
pub struct BackfillConfig {
    pub mode: BackfillMode,
    /// Hold owner and release filter; never blank.
    pub owner: String,
    /// Retained history horizon in days; matches partition retention bounds.
    pub retention_days: i64,
    /// Mandatory hold review date offset from planning.
    pub hold_review_days: i64,
    /// Rollback hold kept after verification before expiry may drop source.
    pub hold_after_verification: Duration,
    /// Default per-step window cap (used when building a step budget).
    pub max_windows: u32,
    /// Default per-step wall-clock budget.
    pub step_time_budget: Duration,
    pub compaction: CompactionConfig,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        Self {
            mode: BackfillMode::Blocks,
            owner: "openengage-backfill".to_string(),
            retention_days: 30,
            hold_review_days: 7,
            hold_after_verification: Duration::days(1),
            max_windows: 10,
            step_time_budget: Duration::seconds(30),
            compaction: CompactionConfig::default(),
        }
    }
}

impl BackfillConfig {
    pub fn validate(&self) -> Result<(), BackfillError> {
        if self.owner.trim().is_empty() || self.owner.chars().count() > 128 {
            return Err(BackfillError::validation(
                "backfill.invalid_owner",
                "owner must be 1..=128 characters",
            ));
        }
        if !(7..=90).contains(&self.retention_days) {
            return Err(BackfillError::validation(
                "backfill.invalid_retention",
                "retention_days must be 7..=90",
            ));
        }
        if !(1..=MAX_HOLD_REVIEW_DAYS).contains(&self.hold_review_days) {
            return Err(BackfillError::validation(
                "backfill.invalid_hold_review",
                "hold_review_days must be 1..=365",
            ));
        }
        let hold_micros = self
            .hold_after_verification
            .num_microseconds()
            .ok_or_else(|| {
                BackfillError::validation(
                    "backfill.invalid_hold_after_verify",
                    "hold_after_verification is out of range",
                )
            })?;
        if hold_micros < 0
            || self.hold_after_verification > Duration::days(MAX_HOLD_AFTER_VERIFY_DAYS)
        {
            return Err(BackfillError::validation(
                "backfill.invalid_hold_after_verify",
                "hold_after_verification must be between 0 and 30 days",
            ));
        }
        if self.max_windows == 0 || self.max_windows > MAX_WINDOWS_PER_STEP {
            return Err(BackfillError::validation(
                "backfill.invalid_max_windows",
                "max_windows must be between 1 and 1000",
            ));
        }
        if self
            .step_time_budget
            .num_microseconds()
            .is_none_or(|micros| {
                micros <= 0 || micros > Duration::hours(24).num_microseconds().unwrap_or(i64::MAX)
            })
        {
            return Err(BackfillError::validation(
                "backfill.invalid_step_budget",
                "step_time_budget must be between 1 microsecond and 24 hours",
            ));
        }
        self.compaction.validate().map_err(|error| {
            BackfillError::validation("backfill.invalid_compaction_config", error.to_string())
        })?;
        Ok(())
    }

    pub fn budget(&self) -> BackfillBudget {
        BackfillBudget {
            max_windows: self.max_windows,
            time_budget: self.step_time_budget,
        }
    }
}

/// Per-step work budget: at most `max_windows` and `time_budget` wall time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackfillBudget {
    pub max_windows: u32,
    pub time_budget: Duration,
}

impl BackfillBudget {
    pub fn new(max_windows: u32, time_budget: Duration) -> Result<Self, BackfillError> {
        if max_windows == 0 || max_windows > MAX_WINDOWS_PER_STEP {
            return Err(BackfillError::validation(
                "backfill.invalid_budget",
                "budget max_windows must be between 1 and 1000",
            ));
        }
        if time_budget
            .num_microseconds()
            .is_none_or(|micros| micros <= 0)
        {
            return Err(BackfillError::validation(
                "backfill.invalid_budget",
                "budget time_budget must be positive",
            ));
        }
        Ok(Self {
            max_windows,
            time_budget,
        })
    }
}

/// Per-window observable outcome recorded in the step progress report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackfillWindowOutcome {
    Verified { row_count: i64 },
    ExpiryOnly,
    Deferred { code: String },
    Failed { code: String },
    Aborted { code: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillWindowProgress {
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub outcome: BackfillWindowOutcome,
}

/// Bounded result of one `BackfillJob::step` call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackfillProgress {
    pub planned: u64,
    pub expiry_only_planned: u64,
    pub expiry_only: u64,
    pub claimed: u64,
    pub sealed: u64,
    pub verified: u64,
    pub deferred: u64,
    pub failed: u64,
    pub aborted: u64,
    pub holds_released: u64,
    pub budget_exhausted: bool,
    pub windows: Vec<BackfillWindowProgress>,
}

/// Resumable, fenced backfill worker over `ops.backfill_windows`.
type BackfillCandidate = (DateTime<Utc>, DateTime<Utc>, String, Vec<String>);

#[derive(Debug, Clone)]
pub struct BackfillJob {
    pool: PgPool,
    config: BackfillConfig,
    compactor: Compactor,
    sealer: Sealer,
}

impl BackfillJob {
    pub fn new(pool: PgPool, config: BackfillConfig) -> Result<Self, BackfillError> {
        config.validate()?;
        let compactor = Compactor::new(pool.clone(), config.compaction.clone())?;
        let sealer = Sealer::new(pool.clone(), config.compaction.clone())?;
        Ok(Self {
            pool,
            config,
            compactor,
            sealer,
        })
    }

    pub fn config(&self) -> &BackfillConfig {
        &self.config
    }

    /// Run one bounded, resumable pass.
    pub async fn step(&self, budget: BackfillBudget) -> Result<BackfillProgress, BackfillError> {
        if budget.max_windows == 0 || budget.time_budget.num_microseconds().is_none_or(|m| m <= 0) {
            return Err(BackfillError::validation(
                "backfill.invalid_budget",
                "budget must allow at least one window and a positive time slice",
            ));
        }
        let started = Instant::now();
        let budget_std = budget.time_budget.to_std().map_err(|_| {
            BackfillError::validation("backfill.invalid_budget", "budget out of range")
        })?;
        let mut progress = BackfillProgress {
            holds_released: self.release_verified_holds().await?,
            ..Default::default()
        };

        let plan = self.plan_windows(budget.max_windows).await?;
        progress.planned = plan.blocks;
        progress.expiry_only_planned = plan.expiry_only;
        progress.expiry_only += plan.expiry_only;

        if self.config.mode == BackfillMode::Blocks {
            let mut processed = 0_u32;
            while processed < budget.max_windows {
                if started.elapsed() >= budget_std {
                    progress.budget_exhausted = true;
                    break;
                }
                let Some(claim) = self.claim_next().await? else {
                    break;
                };
                match claim {
                    Claim::ExpiryOnly(window) => {
                        progress.expiry_only += 1;
                        progress.windows.push(BackfillWindowProgress {
                            window_start: window.window_start,
                            window_end: window.window_end,
                            outcome: BackfillWindowOutcome::ExpiryOnly,
                        });
                        processed += 1;
                    }
                    Claim::Blocks(claim) => {
                        progress.claimed += 1;
                        processed += 1;
                        let outcome = self.process_claimed(&claim).await?;
                        match &outcome {
                            BackfillWindowOutcome::Verified { .. } => progress.verified += 1,
                            BackfillWindowOutcome::ExpiryOnly => progress.expiry_only += 1,
                            BackfillWindowOutcome::Deferred { .. } => progress.deferred += 1,
                            BackfillWindowOutcome::Failed { .. } => progress.failed += 1,
                            BackfillWindowOutcome::Aborted { .. } => progress.aborted += 1,
                        }
                        if matches!(
                            outcome,
                            BackfillWindowOutcome::Verified { .. }
                                | BackfillWindowOutcome::ExpiryOnly
                        ) && self.config.mode == BackfillMode::Blocks
                        {
                            // Verified seals increment the sealed-step counter through
                            // the window outcome; kept separate from verified below.
                        }
                        if matches!(outcome, BackfillWindowOutcome::Verified { .. }) {
                            progress.sealed += 1;
                        }
                        progress.windows.push(BackfillWindowProgress {
                            window_start: claim.window.window_start,
                            window_end: claim.window.window_end,
                            outcome,
                        });
                        if started.elapsed() >= budget_std {
                            progress.budget_exhausted = true;
                            break;
                        }
                    }
                }
            }
        }

        progress.holds_released += self.release_verified_holds().await?;
        Ok(progress)
    }

    /// Plan bounded oldest-first backfill windows and holds under the partition
    /// advisory lock. Partitions due for expiry and open/hot partitions are
    /// never planned.
    async fn plan_windows(&self, max_windows: u32) -> Result<PlanCounts, BackfillError> {
        let today = Utc::now().date_naive();
        let cutoff_day = today - Duration::days(self.config.retention_days);
        let today_start = day_start(today);
        let cutoff_start = day_start(cutoff_day);
        let mut tx = self.pool.begin().await?;
        lock_partitions(&mut tx).await?;

        let names: Vec<String> = sqlx::query_scalar(
            "SELECT child.relname \
               FROM pg_inherits i \
               JOIN pg_class parent ON parent.oid = i.inhparent \
               JOIN pg_class child ON child.oid = i.inhrelid \
               JOIN pg_namespace ns ON ns.oid = child.relnamespace \
              WHERE i.inhparent = 'events.events'::regclass \
                AND ns.nspname = 'events' \
                AND child.relname ~ '^events_p[0-9]{8}$' \
              ORDER BY child.relname ASC",
        )
        .fetch_all(&mut *tx)
        .await?;

        let existing: HashSet<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT window_start FROM ops.backfill_windows \
              WHERE window_start >= $1 AND window_start < $2",
        )
        .bind(cutoff_start)
        .bind(today_start)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect();

        let review_at = Utc::now() + Duration::days(self.config.hold_review_days);
        let limit = max_windows as usize;
        let mut counts = PlanCounts::default();
        let mut created = 0_usize;
        for name in names {
            if created >= limit {
                break;
            }
            let Some(day) = partition_day(&name) else {
                continue;
            };
            if name != partition_name(day) {
                continue;
            }
            if day >= today || day < cutoff_day {
                continue;
            }
            let window_start = day_start(day);
            if existing.contains(&window_start) {
                continue;
            }
            let Some((actual, expected)) = partition_bound(&mut tx, &name, day).await? else {
                continue;
            };
            if actual != expected {
                continue;
            }
            let window_end = day_start(day + Duration::days(1));
            let rows: i64 =
                sqlx::query_scalar(&format!("SELECT count(*)::bigint FROM events.{name}"))
                    .fetch_one(&mut *tx)
                    .await?;
            match self.config.mode {
                BackfillMode::Blocks => {
                    if rows == 0 {
                        continue;
                    }
                    let inserted = sqlx::query(
                        "INSERT INTO ops.backfill_windows \
                            (window_start, window_end, mode, status, source_partitions, \
                             max_attempts, source_row_count) \
                         VALUES ($1, $2, 'blocks', 'planned', $3, $4, $5) \
                         ON CONFLICT (window_start, window_end) DO NOTHING",
                    )
                    .bind(window_start)
                    .bind(window_end)
                    .bind(vec![name.clone()])
                    .bind(self.config.compaction.max_attempts)
                    .bind(rows)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                    if inserted == 0 {
                        continue;
                    }
                    let reason =
                        format!("{BACKFILL_HOLD_PREFIX}{}", window_start.format("%Y-%m-%d"));
                    insert_partition_hold(
                        &mut tx,
                        &name,
                        window_start,
                        window_end,
                        &self.config.owner,
                        &reason,
                        review_at,
                    )
                    .await?;
                    counts.blocks += 1;
                    created += 1;
                }
                BackfillMode::ExpiryOnly => {
                    let inserted = sqlx::query(
                        "INSERT INTO ops.backfill_windows \
                            (window_start, window_end, mode, status, source_partitions, \
                             source_row_count, row_count) \
                         VALUES ($1, $2, 'expiry_only', 'expiry_only', $3, $4, $4) \
                         ON CONFLICT (window_start, window_end) DO NOTHING",
                    )
                    .bind(window_start)
                    .bind(window_end)
                    .bind(vec![name.clone()])
                    .bind(rows)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                    if inserted == 0 {
                        continue;
                    }
                    counts.expiry_only += 1;
                    created += 1;
                }
            }
        }
        tx.commit().await?;
        Ok(counts)
    }

    /// Claim one due ledger window with a fresh lease and fencing token.
    async fn claim_next(&self) -> Result<Option<Claim>, BackfillError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE ops.backfill_windows \
                SET status = 'aborted', lease_id = NULL, lease_until = NULL, \
                    last_error = COALESCE(last_error, 'backfill.lease_expired'), \
                    updated_at = clock_timestamp() \
              WHERE status IN ('sealing', 'verifying') \
                AND lease_until <= clock_timestamp() \
                AND attempt >= max_attempts",
        )
        .execute(&mut *tx)
        .await?;
        let candidate: Option<BackfillCandidate> = sqlx::query_as(
            "SELECT window_start, window_end, mode, source_partitions \
                   FROM ops.backfill_windows \
                  WHERE ((status IN ('planned', 'failed') \
                            AND next_attempt_at <= clock_timestamp()) \
                         OR (status IN ('sealing', 'verifying') \
                            AND lease_until <= clock_timestamp() \
                            AND attempt < max_attempts)) \
                  ORDER BY window_start ASC, window_end ASC \
                  LIMIT 1 \
                  FOR UPDATE SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some((window_start, window_end, mode, source_partitions)) = candidate else {
            tx.commit().await?;
            return Ok(None);
        };
        let window = CompactionWindow::new(window_start, window_end)?;
        if mode != BackfillMode::Blocks.as_str() {
            sqlx::query(
                "UPDATE ops.backfill_windows \
                    SET status = 'expiry_only', lease_id = NULL, lease_until = NULL, \
                        updated_at = clock_timestamp() \
                  WHERE window_start = $1 AND window_end = $2 \
                    AND status IN ('planned', 'failed', 'sealing', 'verifying')",
            )
            .bind(window_start)
            .bind(window_end)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(Some(Claim::ExpiryOnly(window)));
        }
        let lease_id = Uuid::now_v7();
        let lease_secs = self.config.compaction.lease_seconds();
        let (fencing_token, attempt, max_attempts): (i64, i32, i32) = sqlx::query_as(
            "UPDATE ops.backfill_windows \
                SET status = 'sealing', lease_id = $3, \
                    lease_until = clock_timestamp() + make_interval(secs => $4), \
                    fencing_token = fencing_token + 1, attempt = attempt + 1, \
                    updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 \
             RETURNING fencing_token, attempt, max_attempts",
        )
        .bind(window_start)
        .bind(window_end)
        .bind(lease_id)
        .bind(lease_secs)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(Claim::Blocks(ClaimedWindow {
            window,
            source_partitions,
            lease_id,
            fencing_token,
            attempt,
            max_attempts,
        })))
    }

    async fn process_claimed(
        &self,
        claim: &ClaimedWindow,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        match self.process_claimed_inner(claim).await {
            Ok(outcome) => Ok(outcome),
            Err(error) => self.record_error_outcome(claim, error).await,
        }
    }

    async fn process_claimed_inner(
        &self,
        claim: &ClaimedWindow,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        let window = claim.window;
        let job_id = match self.compactor.enqueue_window(window).await? {
            EnqueueOutcome::Enqueued(job_id) | EnqueueOutcome::Deduplicated(job_id) => job_id,
        };
        if let Some(lease) = self.compactor.claim_window(window).await? {
            return self.run_seal(claim, lease).await;
        }
        // No claimable compaction job: a normal compaction worker may own the
        // live lease, the job may be done, or it may have terminated.
        let state = seal_job_state(&self.pool, job_id).await?.ok_or_else(|| {
            BackfillError::reconciliation(
                "backfill.job_missing",
                "compaction job disappeared before verification",
            )
        })?;
        match state.status.as_str() {
            "completed" => {
                self.verify_completed_job(claim, job_id, &state.result)
                    .await
            }
            "dead" => Err(BackfillError::reconciliation(
                "backfill.compaction_dead",
                "compaction job dead-lettered before backfill verification",
            )),
            "cancelled" => Err(BackfillError::reconciliation(
                "backfill.compaction_cancelled",
                "compaction job was cancelled before backfill verification",
            )),
            _ => Err(BackfillError::Deferred {
                code: "backfill.compaction_busy",
            }),
        }
    }

    async fn run_seal(
        &self,
        claim: &ClaimedWindow,
        lease: crate::compaction::CompactionLease,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        let window = claim.window;
        match self.sealer.seal_window(window, &lease).await {
            Ok(SealOutcome::Sealed(report)) => {
                self.mark_verifying(claim).await?;
                let artifacts = SealArtifacts {
                    job_id: report.job_id,
                    window: report.window,
                    generation: report.generation,
                    manifest_epoch: report.manifest_epoch,
                    row_count: report.row_count,
                    output_block_ids: report.output_block_ids,
                    logical_checksum: report.logical_checksum,
                };
                self.verify_and_record(claim, Some(artifacts)).await
            }
            Ok(SealOutcome::AlreadySealed { .. }) => {
                let state = seal_job_state(&self.pool, lease.job_id)
                    .await?
                    .ok_or_else(|| {
                        BackfillError::reconciliation(
                            "backfill.job_missing",
                            "already-sealed job result is missing",
                        )
                    })?;
                self.verify_completed_job(claim, lease.job_id, &state.result)
                    .await
            }
            Ok(SealOutcome::Empty { .. }) => {
                self.mark_verifying(claim).await?;
                self.verify_and_record(claim, None).await
            }
            Ok(SealOutcome::Deferred { .. }) => Err(BackfillError::Deferred {
                code: "backfill.deferred_headroom",
            }),
            Err(CompactionError::StaleLease { .. }) => Err(BackfillError::Deferred {
                code: "compaction.stale_lease",
            }),
            Err(error) => Err(BackfillError::Compaction(error)),
        }
    }

    async fn verify_completed_job(
        &self,
        claim: &ClaimedWindow,
        job_id: Uuid,
        result: &Value,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        if completed_empty_result(result, job_id, claim.window)? {
            self.mark_verifying(claim).await?;
            return self.verify_and_record(claim, None).await;
        }
        let artifacts = parse_seal_artifacts(result, job_id, claim.window)?;
        self.mark_verifying(claim).await?;
        self.verify_and_record(claim, Some(artifacts)).await
    }

    async fn mark_verifying(&self, claim: &ClaimedWindow) -> Result<(), BackfillError> {
        let updated = sqlx::query(
            "UPDATE ops.backfill_windows \
                SET status = 'verifying', updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 \
                AND lease_id = $3 AND fencing_token = $4 \
                AND status IN ('sealing', 'verifying')",
        )
        .bind(claim.window.window_start)
        .bind(claim.window.window_end)
        .bind(claim.lease_id)
        .bind(claim.fencing_token)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if updated != 1 {
            return Err(BackfillError::reconciliation(
                "backfill.stale_lease",
                "backfill lease was lost before verification",
            ));
        }
        Ok(())
    }

    async fn verify_and_record(
        &self,
        claim: &ClaimedWindow,
        artifacts: Option<SealArtifacts>,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        let verified = self.verify_window(claim.window, artifacts).await?;
        let hold_secs = duration_secs(self.config.hold_after_verification);
        let updated = sqlx::query(
            "UPDATE ops.backfill_windows \
                SET status = 'verified', lease_id = NULL, lease_until = NULL, \
                    row_count = $4, source_row_count = $5, block_row_count = $6, \
                    logical_checksum = $7, multiset_checksum = $8, \
                    query_parity_digest = $9, output_block_ids = $10, \
                    manifest_epoch = $11, generation = $12, \
                    verified_at = clock_timestamp(), \
                    hold_until = clock_timestamp() + make_interval(secs => $13), \
                    hold_released_at = NULL, last_error = NULL, \
                    updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 \
                AND lease_id = $3 AND fencing_token = $14 \
                AND status = 'verifying'",
        )
        .bind(claim.window.window_start)
        .bind(claim.window.window_end)
        .bind(claim.lease_id)
        .bind(verified.row_count)
        .bind(verified.source_row_count)
        .bind(verified.block_row_count)
        .bind(&verified.logical_checksum)
        .bind(&verified.multiset_checksum)
        .bind(&verified.query_parity_digest)
        .bind(&verified.output_block_ids)
        .bind(verified.manifest_epoch)
        .bind(verified.generation)
        .bind(hold_secs)
        .bind(claim.fencing_token)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if updated != 1 {
            return Err(BackfillError::reconciliation(
                "backfill.stale_lease",
                "backfill lease was lost while recording verification",
            ));
        }
        Ok(BackfillWindowOutcome::Verified {
            row_count: verified.row_count,
        })
    }

    /// Verify source snapshot, decoded blocks, manifest membership and hybrid
    /// query parity for one window. All reads are bounded and streaming.
    async fn verify_window(
        &self,
        window: CompactionWindow,
        artifacts: Option<SealArtifacts>,
    ) -> Result<VerifiedWindow, BackfillError> {
        let repo = PgBlockRepo::new(self.pool.clone());
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;

        let latest = repo
            .manifest_epoch_in(&mut tx, MANIFEST_SCOPE, None)
            .await?;
        let latest_epoch = latest.as_ref().map(|epoch| epoch.epoch);

        let mut block_count = 0_i64;
        let mut block_checksum = String::new();
        let mut block_multiset = String::new();
        let mut parity_manifest_epoch = latest_epoch;

        if let Some(artifact) = &artifacts {
            let pinned = repo
                .manifest_epoch_in(&mut tx, MANIFEST_SCOPE, Some(artifact.manifest_epoch))
                .await?
                .filter(|epoch| epoch.epoch == artifact.manifest_epoch)
                .ok_or_else(|| {
                    BackfillError::reconciliation(
                        "backfill.manifest_epoch_missing",
                        "pinned manifest epoch for the seal is missing",
                    )
                })?;
            validate_manifest_for_artifacts(&pinned, artifact, window)?;
            if !artifact
                .output_block_ids
                .iter()
                .all(|id| pinned.visible_blocks.contains(id))
            {
                return Err(BackfillError::reconciliation(
                    "backfill.manifest_epoch_blocks_missing",
                    "pinned manifest epoch does not contain every output block",
                ));
            }
            let latest = latest.as_ref().ok_or_else(|| {
                BackfillError::reconciliation(
                    "backfill.manifest_latest_missing",
                    "latest visible manifest is missing",
                )
            })?;
            if !artifact
                .output_block_ids
                .iter()
                .all(|id| latest.visible_blocks.contains(id))
            {
                return Err(BackfillError::reconciliation(
                    "backfill.manifest_blocks_missing",
                    "latest manifest does not contain the sealed output blocks",
                ));
            }
            parity_manifest_epoch = Some(latest.epoch);

            let mut hasher = LogicalHasher::new();
            let mut multiset = MultisetHasher::new();
            let mut last_key: Option<(DateTime<Utc>, Uuid)> = None;
            for block_id in &artifact.output_block_ids {
                let record = repo.load_block_in(&mut tx, *block_id).await?;
                if record.meta.window_start != window.window_start
                    || record.meta.window_end != window.window_end
                {
                    return Err(BackfillError::reconciliation(
                        "backfill.block_window_mismatch",
                        "block window does not match the backfill window",
                    ));
                }
                let mut decoded = 0_i64;
                stream_block_events(&record.data, |event| {
                    let key = (event.occurred_at, event.event_id.as_uuid());
                    if let Some(previous) = last_key {
                        if key <= previous {
                            return Err(CompactionError::Reconciliation {
                                code: "backfill.block_key_order",
                                detail: "block events are not strictly ordered".to_string(),
                            });
                        }
                    }
                    last_key = Some(key);
                    hasher.update(&event)?;
                    multiset.update(&event)?;
                    decoded = decoded.saturating_add(1);
                    Ok(())
                })?;
                if decoded != record.meta.row_count {
                    return Err(BackfillError::reconciliation(
                        "backfill.block_row_count_mismatch",
                        "decoded block row count differs from block metadata",
                    ));
                }
                block_count = block_count.saturating_add(decoded);
            }
            if block_count != artifact.row_count {
                return Err(BackfillError::reconciliation(
                    "backfill.block_row_count_mismatch",
                    "decoded block row count differs from seal artifact",
                ));
            }
            let summary = hasher.summary();
            if summary.checksum != artifact.logical_checksum {
                return Err(BackfillError::reconciliation(
                    "backfill.block_checksum_mismatch",
                    "decoded block logical checksum differs from seal artifact",
                ));
            }
            block_checksum = summary.checksum;
            block_multiset = multiset.finalize();
        }

        let unsealed: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM events.events \
              WHERE occurred_at >= $1 AND occurred_at < $2 \
                AND compacted_seq IS NULL",
        )
        .bind(window.window_start)
        .bind(window.window_end)
        .fetch_one(&mut *tx)
        .await?;
        if unsealed > 0 {
            tx.rollback().await?;
            return Err(BackfillError::Deferred {
                code: "backfill.unsealed_rows_remaining",
            });
        }

        let mut source_hasher = LogicalHasher::new();
        let mut source_multiset = MultisetHasher::new();
        let mut source_parity = ParityHasher::new();
        let batch_size = self.config.compaction.max_rows_per_block;
        let mut cursor: Option<(DateTime<Utc>, Uuid)> = None;
        let mut source_count = 0_i64;
        loop {
            let events = fetch_source_rows_all_in(&mut tx, window, cursor, batch_size).await?;
            let Some(last) = events.last() else {
                break;
            };
            for event in &events {
                if event.occurred_at < window.window_start || event.occurred_at >= window.window_end
                {
                    return Err(BackfillError::Corrupt {
                        code: "backfill.source_out_of_window",
                        detail: "source row outside the backfill window".to_string(),
                    });
                }
                source_hasher.update(event)?;
                source_multiset.update(event)?;
                source_parity.update_envelope(event)?;
                source_count = source_count.saturating_add(1);
            }
            cursor = Some((last.occurred_at, last.event_id.as_uuid()));
            if events.len() < batch_size {
                break;
            }
        }
        let source_summary = source_hasher.summary();
        let source_multiset = source_multiset.finalize();
        let (source_parity_count, source_parity_digest) = source_parity.finalize();

        match &artifacts {
            Some(artifact) => {
                if source_count != artifact.row_count || block_count != artifact.row_count {
                    return Err(BackfillError::reconciliation(
                        "backfill.row_count_mismatch",
                        "source count, block count and seal artifact row count differ",
                    ));
                }
                if source_summary.checksum != artifact.logical_checksum
                    || block_checksum != artifact.logical_checksum
                {
                    return Err(BackfillError::reconciliation(
                        "backfill.logical_checksum_mismatch",
                        "source and block logical checksums differ from seal artifact",
                    ));
                }
                if source_multiset != block_multiset {
                    return Err(BackfillError::reconciliation(
                        "backfill.multiset_mismatch",
                        "source and block logical multisets differ",
                    ));
                }
            }
            None => {
                if source_count != 0 || block_count != 0 {
                    return Err(BackfillError::reconciliation(
                        "backfill.empty_job_nonempty_source",
                        "empty seal verification found source or block rows",
                    ));
                }
            }
        }
        tx.commit().await?;

        // Query parity against the STO-004 hybrid reader over the same window.
        let reader = HybridEventReader::new(self.pool.clone());
        let snapshot = match parity_manifest_epoch {
            Some(epoch) => ReadSnapshot::pinned(MANIFEST_SCOPE, epoch),
            None => ReadSnapshot::latest(MANIFEST_SCOPE),
        };
        let mut hybrid_parity = ParityHasher::new();
        let mut last_key: Option<(DateTime<Utc>, Uuid)> = None;
        let mut stack = vec![(window.window_start, window.window_end, 0_u32)];
        let mut scans = 0_u32;
        while let Some((start, end, depth)) = stack.pop() {
            if start >= end {
                continue;
            }
            scans = scans.saturating_add(1);
            if scans > MAX_PARITY_SCANS {
                return Err(BackfillError::reconciliation(
                    "backfill.parity_scan_limit",
                    "query parity bisection exceeded the scan bound",
                ));
            }
            let query = EventQuery {
                time_range: Some((start, end)),
                projection: ColumnProjection::All,
                limit: Some(PARITY_LIMIT),
                snapshot: Some(snapshot.clone()),
                ..EventQuery::default()
            };
            let stream = reader.scan(query).await?;
            if stream.trace().limit_applied {
                if depth >= MAX_PARITY_DEPTH {
                    return Err(BackfillError::reconciliation(
                        "backfill.parity_limit_unsplittable",
                        "query parity window exceeded the recursion bound",
                    ));
                }
                // shortcut: time-slice bisection cannot separate >1000 events
                // sharing one microsecond; upgrade with keyset pagination if the
                // hybrid query API gains a cursor.
                let start_micros = start.timestamp_micros();
                let end_micros = end.timestamp_micros();
                let mid_micros = start_micros + (end_micros - start_micros) / 2;
                if mid_micros <= start_micros || mid_micros >= end_micros {
                    return Err(BackfillError::reconciliation(
                        "backfill.parity_limit_unsplittable",
                        "query parity range cannot be split further",
                    ));
                }
                let mid = DateTime::<Utc>::from_timestamp_micros(mid_micros).ok_or_else(|| {
                    BackfillError::reconciliation(
                        "backfill.parity_range_invalid",
                        "query parity split timestamp is out of range",
                    )
                })?;
                stack.push((mid, end, depth + 1));
                stack.push((start, mid, depth + 1));
                continue;
            }
            for event in stream.events() {
                let key = (event.occurred_at, event.event_id);
                if let Some(previous) = last_key {
                    if key <= previous {
                        return Err(BackfillError::reconciliation(
                            "backfill.parity_order",
                            "hybrid query parity stream is not strictly ordered",
                        ));
                    }
                }
                last_key = Some(key);
                if event.occurred_at < window.window_start || event.occurred_at >= window.window_end
                {
                    return Err(BackfillError::reconciliation(
                        "backfill.parity_out_of_window",
                        "hybrid query parity returned an event outside the window",
                    ));
                }
                hybrid_parity.update_projected(event)?;
            }
        }
        let (hybrid_count, hybrid_digest) = hybrid_parity.finalize();
        if hybrid_count != source_parity_count || hybrid_digest != source_parity_digest {
            return Err(BackfillError::reconciliation(
                "backfill.query_parity_mismatch",
                "hybrid reader results differ from the source snapshot",
            ));
        }

        let logical_checksum = match &artifacts {
            Some(artifact) => artifact.logical_checksum.clone(),
            None => source_summary.checksum.clone(),
        };
        Ok(VerifiedWindow {
            row_count: source_count,
            source_row_count: source_count,
            block_row_count: block_count,
            logical_checksum,
            multiset_checksum: source_multiset,
            query_parity_digest: hybrid_digest,
            output_block_ids: artifacts
                .as_ref()
                .map(|artifact| artifact.output_block_ids.clone())
                .unwrap_or_default(),
            manifest_epoch: artifacts.as_ref().map(|artifact| artifact.manifest_epoch),
            generation: artifacts.as_ref().map(|artifact| artifact.generation),
        })
    }

    async fn record_error_outcome(
        &self,
        claim: &ClaimedWindow,
        error: BackfillError,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        match error {
            BackfillError::Deferred { code } => {
                let affected = self.record_deferred(claim, code).await?;
                if affected == 0 {
                    return Ok(BackfillWindowOutcome::Deferred {
                        code: "backfill.stale_lease".to_string(),
                    });
                }
                Ok(BackfillWindowOutcome::Deferred {
                    code: code.to_string(),
                })
            }
            other if other.retryable() => {
                let code = other.code();
                if claim.attempt < claim.max_attempts {
                    let affected = self.record_failed(claim, &code).await?;
                    if affected == 0 {
                        return Ok(BackfillWindowOutcome::Deferred {
                            code: "backfill.stale_lease".to_string(),
                        });
                    }
                    Ok(BackfillWindowOutcome::Failed { code })
                } else {
                    self.record_aborted(claim, &code).await
                }
            }
            other => {
                let code = other.code();
                self.record_aborted(claim, &code).await
            }
        }
    }

    async fn record_deferred(
        &self,
        claim: &ClaimedWindow,
        code: &str,
    ) -> Result<u64, BackfillError> {
        let defer_secs = self.config.compaction.defer_seconds();
        let updated = sqlx::query(
            "UPDATE ops.backfill_windows \
                SET status = 'planned', lease_id = NULL, lease_until = NULL, \
                    attempt = GREATEST(attempt - 1, 0), \
                    next_attempt_at = clock_timestamp() + make_interval(secs => $5), \
                    last_error = $4, updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 \
                AND lease_id = $3 AND fencing_token = $6 \
                AND status IN ('sealing', 'verifying')",
        )
        .bind(claim.window.window_start)
        .bind(claim.window.window_end)
        .bind(claim.lease_id)
        .bind(truncate_code(code))
        .bind(defer_secs)
        .bind(claim.fencing_token)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(updated)
    }

    async fn record_failed(&self, claim: &ClaimedWindow, code: &str) -> Result<u64, BackfillError> {
        let backoff = self.config.compaction.retry_backoff_seconds(claim.attempt);
        let updated = sqlx::query(
            "UPDATE ops.backfill_windows \
                SET status = 'failed', lease_id = NULL, lease_until = NULL, \
                    next_attempt_at = clock_timestamp() + make_interval(secs => $4), \
                    last_error = $3, updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 \
                AND lease_id = $5 AND fencing_token = $6 \
                AND status IN ('sealing', 'verifying')",
        )
        .bind(claim.window.window_start)
        .bind(claim.window.window_end)
        .bind(truncate_code(code))
        .bind(backoff)
        .bind(claim.lease_id)
        .bind(claim.fencing_token)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(updated)
    }

    async fn record_aborted(
        &self,
        claim: &ClaimedWindow,
        code: &str,
    ) -> Result<BackfillWindowOutcome, BackfillError> {
        let affected = sqlx::query(
            "UPDATE ops.backfill_windows \
                SET status = 'aborted', lease_id = NULL, lease_until = NULL, \
                    last_error = $3, updated_at = clock_timestamp() \
              WHERE window_start = $1 AND window_end = $2 \
                AND lease_id = $4 AND fencing_token = $5 \
                AND status IN ('sealing', 'verifying')",
        )
        .bind(claim.window.window_start)
        .bind(claim.window.window_end)
        .bind(truncate_code(code))
        .bind(claim.lease_id)
        .bind(claim.fencing_token)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if affected == 0 {
            return Ok(BackfillWindowOutcome::Deferred {
                code: "backfill.stale_lease".to_string(),
            });
        }
        Ok(BackfillWindowOutcome::Aborted {
            code: code.to_string(),
        })
    }

    /// Release holds whose verified rollback hold period has elapsed.
    async fn release_verified_holds(&self) -> Result<u64, BackfillError> {
        let mut tx = self.pool.begin().await?;
        lock_partitions(&mut tx).await?;
        let due: Vec<(DateTime<Utc>, DateTime<Utc>, Vec<String>)> = sqlx::query_as(
            "SELECT window_start, window_end, source_partitions \
               FROM ops.backfill_windows \
              WHERE status = 'verified' AND hold_released_at IS NULL \
                AND hold_until IS NOT NULL \
                AND hold_until <= clock_timestamp() \
              ORDER BY hold_until ASC, window_start ASC \
              LIMIT 100",
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut released = 0_u64;
        for (window_start, window_end, partitions) in due {
            release_backfill_holds(&mut tx, &self.config.owner, &partitions).await?;
            let updated = sqlx::query(
                "UPDATE ops.backfill_windows \
                    SET hold_released_at = clock_timestamp(), \
                        updated_at = clock_timestamp() \
                  WHERE window_start = $1 AND window_end = $2 \
                    AND status = 'verified' AND hold_released_at IS NULL",
            )
            .bind(window_start)
            .bind(window_end)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if updated > 0 {
                released = released.saturating_add(1);
            }
        }
        tx.commit().await?;
        Ok(released)
    }
}

#[derive(Debug, Default)]
struct PlanCounts {
    blocks: u64,
    expiry_only: u64,
}

#[derive(Debug, Clone)]
struct ClaimedWindow {
    window: CompactionWindow,
    #[allow(dead_code)]
    source_partitions: Vec<String>,
    lease_id: Uuid,
    fencing_token: i64,
    attempt: i32,
    max_attempts: i32,
}

enum Claim {
    Blocks(ClaimedWindow),
    ExpiryOnly(CompactionWindow),
}

struct VerifiedWindow {
    row_count: i64,
    source_row_count: i64,
    block_row_count: i64,
    logical_checksum: String,
    multiset_checksum: String,
    query_parity_digest: String,
    output_block_ids: Vec<Uuid>,
    manifest_epoch: Option<i64>,
    generation: Option<i32>,
}

fn truncate_code(code: &str) -> String {
    code.chars().take(128).collect()
}

fn duration_secs(duration: Duration) -> f64 {
    duration.num_microseconds().unwrap_or(i64::MAX) as f64 / 1_000_000.0
}

fn result_datetime(
    value: &Value,
    key: &str,
    code: &'static str,
) -> Result<DateTime<Utc>, BackfillError> {
    let raw = value.get(key).ok_or_else(|| {
        BackfillError::reconciliation(code, format!("seal result is missing {key}"))
    })?;
    serde_json::from_value::<DateTime<Utc>>(raw.clone())
        .map_err(|_| BackfillError::reconciliation(code, format!("seal result {key} is invalid")))
}

fn completed_empty_result(
    result: &Value,
    job_id: Uuid,
    window: CompactionWindow,
) -> Result<bool, BackfillError> {
    let code = "backfill.job_result_invalid";
    if result.get("phase").and_then(Value::as_str) != Some("completed") {
        return Err(BackfillError::reconciliation(
            code,
            "completed job result phase is not completed",
        ));
    }
    let stored_job = result
        .get("job_id")
        .and_then(Value::as_str)
        .and_then(|text| Uuid::parse_str(text).ok());
    if stored_job != Some(job_id) {
        return Err(BackfillError::reconciliation(
            code,
            "completed job result job id does not match",
        ));
    }
    if result_datetime(result, "window_start", code)? != window.window_start
        || result_datetime(result, "window_end", code)? != window.window_end
    {
        return Err(BackfillError::reconciliation(
            code,
            "completed job result window does not match",
        ));
    }
    let row_count = result
        .get("row_count")
        .and_then(Value::as_i64)
        .ok_or_else(|| BackfillError::reconciliation(code, "completed job row_count missing"))?;
    if row_count < 0 {
        return Err(BackfillError::reconciliation(
            code,
            "completed job row_count is invalid",
        ));
    }
    Ok(row_count == 0)
}

fn validate_manifest_for_artifacts(
    epoch: &ManifestEpoch,
    artifact: &SealArtifacts,
    window: CompactionWindow,
) -> Result<(), BackfillError> {
    let code = "backfill.manifest_notes_mismatch";
    if epoch.window_start != window.window_start
        || epoch.window_end != window.window_end
        || epoch.epoch != artifact.manifest_epoch
    {
        return Err(BackfillError::reconciliation(
            code,
            "manifest window or epoch does not match the seal artifact",
        ));
    }
    let notes = &epoch.notes;
    let notes_job = notes
        .get("job_id")
        .and_then(Value::as_str)
        .and_then(|text| Uuid::parse_str(text).ok());
    if notes_job != Some(artifact.job_id) {
        return Err(BackfillError::reconciliation(
            code,
            "manifest notes job id does not match",
        ));
    }
    if result_datetime(notes, "window_start", code)? != window.window_start
        || result_datetime(notes, "window_end", code)? != window.window_end
    {
        return Err(BackfillError::reconciliation(
            code,
            "manifest notes window does not match",
        ));
    }
    let notes_rows = notes.get("row_count").and_then(Value::as_i64);
    let notes_generation = notes.get("generation").and_then(Value::as_i64);
    let notes_checksum = notes.get("logical_checksum").and_then(Value::as_str);
    if notes_rows != Some(artifact.row_count)
        || notes_generation != Some(i64::from(artifact.generation))
        || notes_checksum != Some(artifact.logical_checksum.as_str())
    {
        return Err(BackfillError::reconciliation(
            code,
            "manifest notes counters or checksum do not match",
        ));
    }
    Ok(())
}

/// Additive order-independent SHA-256 multiset digest (bytewise mod 2^256).
struct MultisetHasher {
    limbs: [u32; 8],
    count: i64,
}

impl MultisetHasher {
    fn new() -> Self {
        Self {
            limbs: [0; 8],
            count: 0,
        }
    }

    fn update(&mut self, event: &EventEnvelope) -> Result<(), CompactionError> {
        let encoded = EventCodecV1
            .encode(event)
            .map_err(|error| CompactionError::Validation {
                code: error.code(),
                detail: "event envelope failed validation".to_string(),
            })?;
        let mut hasher = Sha256::new();
        hasher.update(b"openengage.backfill.multiset.v1\0");
        let length =
            u32::try_from(encoded.as_bytes().len()).map_err(|_| CompactionError::Validation {
                code: "backfill.event_too_large",
                detail: "encoded event exceeds u32 length".to_string(),
            })?;
        hasher.update(length.to_be_bytes());
        hasher.update(encoded.as_bytes());
        let digest: [u8; 32] = hasher.finalize().into();
        for (index, chunk) in digest.as_chunks::<4>().0.iter().enumerate() {
            let value = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
            self.limbs[index] = self.limbs[index].wrapping_add(value);
        }
        self.count = self.count.saturating_add(1);
        Ok(())
    }

    fn finalize(&self) -> String {
        let mut bytes = [0_u8; 32];
        for (index, limb) in self.limbs.iter().enumerate() {
            bytes[index * 4..index * 4 + 4].copy_from_slice(&limb.to_be_bytes());
        }
        hex::encode(bytes)
    }
}

/// Ordered canonical parity digest over the full projected event columns used
/// for source-vs-hybrid query parity comparison.
struct ParityHasher {
    hasher: Sha256,
    count: i64,
}

impl ParityHasher {
    fn new() -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"openengage.backfill.parity.v1\0");
        Self { hasher, count: 0 }
    }

    fn update_envelope(&mut self, event: &EventEnvelope) -> Result<(), BackfillError> {
        let source = match event.source {
            EventSource::Http => "http",
            EventSource::Batch => "batch",
            EventSource::Sdk => "sdk",
            EventSource::Import => "import",
            EventSource::Internal => "internal",
        };
        let customer_id = event.subject.customer_id.as_ref().map(|id| id.as_str());
        let message_id = event.message_id.as_ref().map(|id| id.as_str());
        let anonymous_id = event.subject.anonymous_id.as_deref();
        self.update_fields(
            event.event_id.as_uuid(),
            event.occurred_at,
            Some(event.received_at),
            Some(event.event_type.as_str()),
            customer_id,
            message_id,
            anonymous_id,
            Some(source),
            Some(event.properties.as_str()),
        );
        Ok(())
    }

    fn update_projected(&mut self, event: &ProjectedEvent) -> Result<(), BackfillError> {
        let canonical_properties = match event.properties.as_ref() {
            Some(value) => {
                let canonical = canonicalize(value).map_err(|_| BackfillError::Corrupt {
                    code: "backfill.parity_properties_invalid",
                    detail: "hybrid projected properties are not canonical JSON".to_string(),
                })?;
                Some(canonical.as_str().to_string())
            }
            None => None,
        };
        self.update_fields(
            event.event_id,
            event.occurred_at,
            event.received_at,
            event.event_type.as_deref(),
            event.customer_id.as_deref(),
            event.message_id.as_deref(),
            event.anonymous_id.as_deref(),
            event.source.as_deref(),
            canonical_properties.as_deref(),
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn update_fields(
        &mut self,
        event_id: Uuid,
        occurred_at: DateTime<Utc>,
        received_at: Option<DateTime<Utc>>,
        event_type: Option<&str>,
        customer_id: Option<&str>,
        message_id: Option<&str>,
        anonymous_id: Option<&str>,
        source: Option<&str>,
        properties: Option<&str>,
    ) {
        self.hasher.update(event_id.as_bytes());
        self.hasher
            .update(occurred_at.timestamp_micros().to_be_bytes());
        hash_opt_timestamp(&mut self.hasher, received_at);
        hash_opt_str(&mut self.hasher, event_type);
        hash_opt_str(&mut self.hasher, customer_id);
        hash_opt_str(&mut self.hasher, message_id);
        hash_opt_str(&mut self.hasher, anonymous_id);
        hash_opt_str(&mut self.hasher, source);
        hash_opt_str(&mut self.hasher, properties);
        self.count = self.count.saturating_add(1);
    }

    fn finalize(&self) -> (i64, String) {
        let mut hasher = self.hasher.clone();
        hasher.update((self.count as u64).to_be_bytes());
        (self.count, hex::encode(hasher.finalize()))
    }
}

fn hash_opt_str(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(text) => {
            hasher.update([1_u8]);
            hasher.update((text.len() as u64).to_be_bytes());
            hasher.update(text.as_bytes());
        }
        None => hasher.update([0_u8]),
    }
}

fn hash_opt_timestamp(hasher: &mut Sha256, value: Option<DateTime<Utc>>) {
    match value {
        Some(timestamp) => {
            hasher.update([1_u8]);
            hasher.update(timestamp.timestamp_micros().to_be_bytes());
        }
        None => hasher.update([0_u8]),
    }
}

// Keep helper imports used across cfg/feature variations explicit.
#[allow(dead_code)]
fn _assert_hash_map_import(_: HashMap<(), ()>, _: &mut PgConnection) {}

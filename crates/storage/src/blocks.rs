//! FMT-003 immutable block store and crash-safe manifest visibility.
//!
//! Blocks move `building -> ready -> retiring -> deleted`; readers only see
//! blocks referenced by the latest committed manifest epoch and in `ready`
//! state. Manifest transitions and block state changes happen atomically in
//! the caller's transaction. All SQL is parameterized and bounded.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use sqlx::Row;
use uuid::Uuid;

use crate::event_log::is_retryable_sqlstate;
use crate::stores::BoxFuture;

/// Hard cap for one compressed block (`BYTEA` value) in bytes.
pub const MAX_BLOCK_BYTES: usize = 256 * 1024 * 1024;
/// Hard cap for blocks referenced by one manifest or read snapshot.
pub const MAX_VISIBLE_BLOCKS: usize = 4096;
/// Default bounded read size for visible block metadata.
pub const DEFAULT_MAX_VISIBLE_BLOCKS: usize = 1024;
/// Maximum serialized `stats` JSON object size in bytes.
pub const MAX_STATS_BYTES: usize = 1024 * 1024;
/// Maximum serialized manifest `notes` JSON object size in bytes.
pub const MAX_NOTES_BYTES: usize = 64 * 1024;
/// Maximum manifest scope length in characters.
pub const MAX_SCOPE_CHARS: usize = 255;
/// Maximum writer version length in characters.
pub const MAX_WRITER_VERSION_CHARS: usize = 128;
const MAX_CODEC_CHARS: usize = 128;

const BLOCK_STATES: [(&str, BlockState); 4] = [
    ("building", BlockState::Building),
    ("ready", BlockState::Ready),
    ("retiring", BlockState::Retiring),
    ("deleted", BlockState::Deleted),
];

/// Durable block lifecycle state (`compaction.md` §4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockState {
    Building,
    Ready,
    Retiring,
    Deleted,
}

/// Metadata stored alongside immutable block bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct BlockMeta {
    pub block_id: Uuid,
    pub format_version: i16,
    pub writer_version: String,
    pub schema_fingerprint: [u8; 32],
    pub promoted_version: i32,
    pub level: i16,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub row_count: i64,
    pub uncompressed_bytes: i64,
    pub compressed_bytes: i64,
    pub codec: String,
    pub checksum_sha256: [u8; 32],
    pub stats: Value,
    pub generation: i32,
}

/// Full block row loaded for decoding/verification.
#[derive(Debug, Clone, PartialEq)]
pub struct BlockRecord {
    pub meta: BlockMeta,
    pub state: BlockState,
    pub superseded_by: Option<Uuid>,
    pub data: Vec<u8>,
    pub created_at: DateTime<Utc>,
    pub ready_at: Option<DateTime<Utc>>,
}

/// One block retirement within a manifest transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersedeBlock {
    pub block_id: Uuid,
    pub superseded_by: Option<Uuid>,
}

/// Requested manifest generation transition. Caller fills optional fields
/// (`supersede`, `notes`) before calling `commit_generation`.
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestTransition {
    pub scope: String,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub visible_blocks: Vec<Uuid>,
    pub cutoff: DateTime<Utc>,
    pub supersede: Vec<SupersedeBlock>,
    pub notes: Value,
}

impl ManifestTransition {
    pub fn new(
        scope: impl AsRef<str>,
        window_start: DateTime<Utc>,
        window_end: DateTime<Utc>,
        visible_blocks: Vec<Uuid>,
        cutoff: DateTime<Utc>,
    ) -> Self {
        Self {
            scope: scope.as_ref().to_string(),
            window_start,
            window_end,
            visible_blocks,
            cutoff,
            supersede: Vec::new(),
            notes: json!({}),
        }
    }
}

/// Committed manifest epoch returned by `commit_generation`.
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestEpoch {
    pub manifest_id: i64,
    pub scope: String,
    pub epoch: i64,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub visible_blocks: Vec<Uuid>,
    pub cutoff: DateTime<Utc>,
    pub notes: Value,
    pub created_at: DateTime<Utc>,
}

/// Reader snapshot: latest or pinned manifest epoch, bounded result size.
/// `visible_blocks_in` resolves the manifest in the caller's REPEATABLE READ
/// transaction so one call is snapshot-consistent. A single hybrid scan uses
/// one transaction/snapshot, but repeated scans with the same `ReadSnapshot`
/// (multi-call pagination) do not share a PostgreSQL snapshot handle and may
/// observe newer manifest epochs between calls; pin the returned manifest
/// epoch explicitly when paginating across snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSnapshot {
    pub scope: String,
    pub pinned_epoch: Option<i64>,
    pub max_blocks: usize,
}

impl ReadSnapshot {
    pub fn latest(scope: impl AsRef<str>) -> Self {
        Self {
            scope: scope.as_ref().to_string(),
            pinned_epoch: None,
            max_blocks: DEFAULT_MAX_VISIBLE_BLOCKS,
        }
    }

    pub fn pinned(scope: impl AsRef<str>, epoch: i64) -> Self {
        Self {
            scope: scope.as_ref().to_string(),
            pinned_epoch: Some(epoch),
            max_blocks: DEFAULT_MAX_VISIBLE_BLOCKS,
        }
    }

    pub fn with_max_blocks(mut self, max_blocks: usize) -> Self {
        self.max_blocks = max_blocks;
        self
    }
}

/// Typed, sanitized block/manifest error with stable codes and explicit
/// retryability. Raw database messages are never exposed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BlockError {
    #[error("block validation failed ({code}): {detail}")]
    Validation { code: &'static str, detail: String },
    #[error("block conflict ({code}): {detail}")]
    Conflict { code: &'static str, detail: String },
    #[error("block not found ({code}): {detail}")]
    NotFound { code: &'static str, detail: String },
    #[error("block corrupt ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("block database failure ({code})")]
    Database {
        code: &'static str,
        sqlstate: Option<String>,
        constraint: Option<String>,
        retryable: bool,
    },
}

impl BlockError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation { code, .. }
            | Self::Conflict { code, .. }
            | Self::NotFound { code, .. }
            | Self::Corrupt { code, .. }
            | Self::Database { code, .. } => code,
        }
    }

    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Conflict {
                code: "manifest.epoch_conflict",
                ..
            } | Self::Database {
                retryable: true,
                ..
            }
        )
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

    fn not_found(code: &'static str, detail: impl Into<String>) -> Self {
        Self::NotFound {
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

    fn from_sqlx(error: sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(db_error) => {
                let sqlstate = db_error.code().map(|code| code.into_owned());
                let constraint = db_error.constraint().map(str::to_string);
                if constraint.as_deref() == Some("block_manifest_scope_epoch_key") {
                    return Self::conflict(
                        "manifest.epoch_conflict",
                        "manifest epoch was committed concurrently",
                    );
                }
                if constraint.is_some() {
                    return Self::Database {
                        code: "block.constraint_violation",
                        sqlstate,
                        constraint,
                        retryable: false,
                    };
                }
                if sqlstate.as_deref().is_some_and(is_retryable_sqlstate) {
                    return Self::Database {
                        code: "block.retryable",
                        sqlstate,
                        constraint,
                        retryable: true,
                    };
                }
                Self::Database {
                    code: "block.database_error",
                    sqlstate,
                    constraint,
                    retryable: false,
                }
            }
            sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::WorkerCrashed => Self::Database {
                code: "block.database_unavailable",
                sqlstate: None,
                constraint: None,
                retryable: true,
            },
            _ => Self::Database {
                code: "block.database_error",
                sqlstate: None,
                constraint: None,
                retryable: false,
            },
        }
    }
}

impl From<sqlx::Error> for BlockError {
    fn from(error: sqlx::Error) -> Self {
        Self::from_sqlx(error)
    }
}

/// Transactional block/manifest repository interface.
pub trait BlockRepo: Send + Sync {
    fn stage_block<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        meta: &'a BlockMeta,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<(), BlockError>>;

    fn commit_generation<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        transition: ManifestTransition,
    ) -> BoxFuture<'a, Result<ManifestEpoch, BlockError>>;

    fn mark_deleted<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        block_ids: &'a [Uuid],
    ) -> BoxFuture<'a, Result<u64, BlockError>>;

    fn load_block<'a>(&'a self, block_id: Uuid) -> BoxFuture<'a, Result<BlockRecord, BlockError>>;

    fn load_block_in<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        block_id: Uuid,
    ) -> BoxFuture<'a, Result<BlockRecord, BlockError>>;

    fn visible_blocks<'a>(
        &'a self,
        snapshot: &'a ReadSnapshot,
    ) -> BoxFuture<'a, Result<Vec<BlockMeta>, BlockError>>;

    fn visible_blocks_in<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        snapshot: &'a ReadSnapshot,
    ) -> BoxFuture<'a, Result<Vec<BlockMeta>, BlockError>>;

    fn manifest_epoch<'a>(
        &'a self,
        scope: &'a str,
        pinned_epoch: Option<i64>,
    ) -> BoxFuture<'a, Result<Option<ManifestEpoch>, BlockError>>;

    fn manifest_epoch_in<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        scope: &'a str,
        pinned_epoch: Option<i64>,
    ) -> BoxFuture<'a, Result<Option<ManifestEpoch>, BlockError>>;
}

/// PostgreSQL adapter over `events.event_blocks` / `events.block_manifest`.
#[derive(Debug, Clone)]
pub struct PgBlockRepo {
    pool: PgPool,
}

impl PgBlockRepo {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl BlockRepo for PgBlockRepo {
    fn stage_block<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        meta: &'a BlockMeta,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<(), BlockError>> {
        Box::pin(async move {
            validate_block_meta(meta, bytes)?;
            let inserted = sqlx::query(
                "INSERT INTO events.event_blocks \
                    (block_id, format_version, writer_version, schema_fingerprint, \
                     promoted_version, level, window_start, window_end, row_count, \
                     uncompressed_bytes, compressed_bytes, codec, checksum_sha256, stats, \
                     generation, data, state) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                         $15, $16, 'building') \
                 ON CONFLICT (block_id) DO NOTHING",
            )
            .bind(meta.block_id)
            .bind(meta.format_version)
            .bind(&meta.writer_version)
            .bind(meta.schema_fingerprint.as_slice())
            .bind(meta.promoted_version)
            .bind(meta.level)
            .bind(meta.window_start)
            .bind(meta.window_end)
            .bind(meta.row_count)
            .bind(meta.uncompressed_bytes)
            .bind(meta.compressed_bytes)
            .bind(&meta.codec)
            .bind(meta.checksum_sha256.as_slice())
            .bind(&meta.stats)
            .bind(meta.generation)
            .bind(bytes)
            .execute(&mut *tx)
            .await?;
            if inserted.rows_affected() == 1 {
                tracing::debug!(
                    block_id = %meta.block_id,
                    bytes = bytes.len(),
                    "block staged in building state"
                );
                return Ok(());
            }

            let existing = sqlx::query_as::<_, BlockMetaRow>(
                "SELECT block_id, format_version, writer_version, schema_fingerprint, \
                        promoted_version, level, window_start, window_end, row_count, \
                        uncompressed_bytes, compressed_bytes, codec, checksum_sha256, \
                        stats, generation \
                   FROM events.event_blocks WHERE block_id = $1",
            )
            .bind(meta.block_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(existing) = existing else {
                return Err(BlockError::conflict(
                    "block.already_exists_different",
                    "block id conflict with missing row",
                ));
            };
            let existing = meta_from_row(existing)?;
            if existing != *meta {
                return Err(BlockError::conflict(
                    "block.already_exists_different",
                    "block id already exists with different metadata",
                ));
            }
            tracing::debug!(
                block_id = %meta.block_id,
                "idempotent block stage replay"
            );
            Ok(())
        })
    }

    fn commit_generation<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        transition: ManifestTransition,
    ) -> BoxFuture<'a, Result<ManifestEpoch, BlockError>> {
        Box::pin(async move {
            validate_transition(&transition)?;
            let ManifestTransition {
                scope,
                window_start,
                window_end,
                visible_blocks,
                cutoff,
                supersede,
                notes,
            } = transition;

            lock_manifest(&mut *tx, &scope).await?;

            let visible_set: HashSet<Uuid> = visible_blocks.iter().copied().collect();
            let mut all_ids: BTreeSet<Uuid> = visible_set.iter().copied().collect();
            for entry in &supersede {
                all_ids.insert(entry.block_id);
                if let Some(target) = entry.superseded_by {
                    all_ids.insert(target);
                }
            }
            let states = lock_block_states(tx, &all_ids).await?;

            for id in &visible_blocks {
                match states.get(id) {
                    None => {
                        return Err(BlockError::not_found(
                            "block.not_found",
                            "visible block row missing",
                        ));
                    }
                    Some(BlockState::Building | BlockState::Ready) => {}
                    Some(BlockState::Retiring | BlockState::Deleted) => {
                        return Err(BlockError::conflict(
                            "block.state_invalid_transition",
                            "only building or ready blocks can be published",
                        ));
                    }
                }
            }
            for entry in &supersede {
                match states.get(&entry.block_id) {
                    None => {
                        return Err(BlockError::not_found(
                            "block.not_found",
                            "superseded block row missing",
                        ));
                    }
                    Some(BlockState::Ready) => {}
                    Some(BlockState::Building | BlockState::Retiring | BlockState::Deleted) => {
                        return Err(BlockError::conflict(
                            "block.state_invalid_transition",
                            "only ready blocks can be superseded",
                        ));
                    }
                }
            }
            for entry in &supersede {
                let Some(target) = entry.superseded_by else {
                    continue;
                };
                match states.get(&target) {
                    None => {
                        return Err(BlockError::not_found(
                            "block.not_found",
                            "replacement block row missing",
                        ));
                    }
                    Some(BlockState::Ready) => {}
                    Some(BlockState::Building) if visible_set.contains(&target) => {}
                    Some(_) => {
                        return Err(BlockError::validation(
                            "manifest.invalid_supersede",
                            "replacement block must be ready or published",
                        ));
                    }
                }
            }

            let building_ids: Vec<Uuid> = visible_blocks
                .iter()
                .copied()
                .filter(|id| states.get(id) == Some(&BlockState::Building))
                .collect();
            if !building_ids.is_empty() {
                let updated = sqlx::query(
                    "UPDATE events.event_blocks \
                        SET state = 'ready', ready_at = now() \
                      WHERE block_id = ANY($1::uuid[]) AND state = 'building'",
                )
                .bind(&building_ids)
                .execute(&mut *tx)
                .await?;
                if updated.rows_affected() != building_ids.len() as u64 {
                    return Err(BlockError::conflict(
                        "block.state_invalid_transition",
                        "block changed state during publish",
                    ));
                }
            }
            for entry in &supersede {
                let updated = sqlx::query(
                    "UPDATE events.event_blocks \
                        SET state = 'retiring', superseded_by = $2 \
                      WHERE block_id = $1 AND state = 'ready'",
                )
                .bind(entry.block_id)
                .bind(entry.superseded_by)
                .execute(&mut *tx)
                .await?;
                if updated.rows_affected() != 1 {
                    return Err(BlockError::conflict(
                        "block.state_invalid_transition",
                        "block changed state during supersede",
                    ));
                }
            }

            let next_epoch: i64 = sqlx::query_scalar(
                "SELECT COALESCE(MAX(epoch), 0) + 1 \
                   FROM events.block_manifest WHERE scope COLLATE \"C\" = $1",
            )
            .bind(&scope)
            .fetch_one(&mut *tx)
            .await?;
            let row = sqlx::query_as::<_, ManifestEpochRow>(
                "INSERT INTO events.block_manifest \
                    (scope, epoch, window_start, window_end, visible_blocks, cutoff, notes) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7) \
                 RETURNING manifest_id, scope, epoch, window_start, window_end, \
                           visible_blocks, cutoff, notes, created_at",
            )
            .bind(&scope)
            .bind(next_epoch)
            .bind(window_start)
            .bind(window_end)
            .bind(&visible_blocks)
            .bind(cutoff)
            .bind(&notes)
            .fetch_one(&mut *tx)
            .await?;
            let epoch = manifest_from_row(row);
            tracing::debug!(
                manifest_id = epoch.manifest_id,
                scope = %epoch.scope,
                epoch = epoch.epoch,
                visible = epoch.visible_blocks.len(),
                superseded = supersede.len(),
                "block manifest committed"
            );
            Ok(epoch)
        })
    }

    fn mark_deleted<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        block_ids: &'a [Uuid],
    ) -> BoxFuture<'a, Result<u64, BlockError>> {
        Box::pin(async move {
            if block_ids.len() > MAX_VISIBLE_BLOCKS {
                return Err(BlockError::validation(
                    "block.invalid_block_id",
                    "too many block ids",
                ));
            }
            if block_ids.is_empty() {
                return Ok(0);
            }
            let mut unique = BTreeSet::new();
            for id in block_ids {
                if id.is_nil() {
                    return Err(BlockError::validation(
                        "block.invalid_block_id",
                        "block id must not be nil",
                    ));
                }
                if !unique.insert(*id) {
                    return Err(BlockError::validation(
                        "block.invalid_block_id",
                        "duplicate block id",
                    ));
                }
            }
            let ids: Vec<Uuid> = unique.into_iter().collect();
            let rows = sqlx::query_as::<_, (Uuid, String)>(
                "SELECT block_id, state FROM events.event_blocks \
                  WHERE block_id = ANY($1::uuid[]) ORDER BY block_id FOR UPDATE",
            )
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await?;
            if rows.len() != ids.len() {
                return Err(BlockError::not_found(
                    "block.not_found",
                    "block row missing",
                ));
            }
            for (_, state) in &rows {
                if parse_state(state)? != BlockState::Retiring {
                    return Err(BlockError::conflict(
                        "block.state_invalid_transition",
                        "only retiring blocks can be marked deleted",
                    ));
                }
            }
            let updated = sqlx::query(
                "UPDATE events.event_blocks SET state = 'deleted' \
                  WHERE block_id = ANY($1::uuid[]) AND state = 'retiring'",
            )
            .bind(&ids)
            .execute(&mut *tx)
            .await?;
            if updated.rows_affected() != ids.len() as u64 {
                return Err(BlockError::conflict(
                    "block.state_invalid_transition",
                    "block changed state during delete",
                ));
            }
            tracing::debug!(blocks = ids.len(), "retiring blocks marked deleted");
            Ok(updated.rows_affected())
        })
    }

    fn load_block<'a>(&'a self, block_id: Uuid) -> BoxFuture<'a, Result<BlockRecord, BlockError>> {
        Box::pin(async move {
            let mut conn = self.pool.acquire().await?;
            query_load_block(&mut conn, block_id).await
        })
    }

    fn load_block_in<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        block_id: Uuid,
    ) -> BoxFuture<'a, Result<BlockRecord, BlockError>> {
        Box::pin(async move { query_load_block(conn, block_id).await })
    }

    fn visible_blocks<'a>(
        &'a self,
        snapshot: &'a ReadSnapshot,
    ) -> BoxFuture<'a, Result<Vec<BlockMeta>, BlockError>> {
        Box::pin(async move {
            validate_snapshot(snapshot)?;
            let mut conn = self.pool.acquire().await?;
            query_visible_blocks(&mut conn, snapshot).await
        })
    }

    fn visible_blocks_in<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        snapshot: &'a ReadSnapshot,
    ) -> BoxFuture<'a, Result<Vec<BlockMeta>, BlockError>> {
        Box::pin(async move {
            validate_snapshot(snapshot)?;
            query_visible_blocks(conn, snapshot).await
        })
    }

    fn manifest_epoch<'a>(
        &'a self,
        scope: &'a str,
        pinned_epoch: Option<i64>,
    ) -> BoxFuture<'a, Result<Option<ManifestEpoch>, BlockError>> {
        Box::pin(async move {
            let mut conn = self.pool.acquire().await?;
            query_manifest_epoch(&mut conn, scope, pinned_epoch).await
        })
    }

    fn manifest_epoch_in<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        scope: &'a str,
        pinned_epoch: Option<i64>,
    ) -> BoxFuture<'a, Result<Option<ManifestEpoch>, BlockError>> {
        Box::pin(async move { query_manifest_epoch(conn, scope, pinned_epoch).await })
    }
}

pub(crate) async fn query_load_block(
    conn: &mut PgConnection,
    block_id: Uuid,
) -> Result<BlockRecord, BlockError> {
    if block_id.is_nil() {
        return Err(BlockError::validation(
            "block.invalid_block_id",
            "block id must not be nil",
        ));
    }
    let row = sqlx::query_as::<_, BlockRecordRow>(
        "SELECT block_id, format_version, writer_version, schema_fingerprint, \
                promoted_version, level, window_start, window_end, row_count, \
                uncompressed_bytes, compressed_bytes, codec, checksum_sha256, \
                stats, generation, state, superseded_by, data, created_at, ready_at \
           FROM events.event_blocks WHERE block_id = $1",
    )
    .bind(block_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Err(BlockError::not_found(
            "block.not_found",
            "block row missing",
        ));
    };
    let record = row.into_record()?;
    if record.data.len() as i64 != record.meta.compressed_bytes {
        tracing::warn!(block_id = %block_id, "stored block size mismatch");
        return Err(BlockError::corrupt(
            "block.size_mismatch",
            "stored block size does not match metadata",
        ));
    }
    if record.data.len() > MAX_BLOCK_BYTES {
        tracing::warn!(block_id = %block_id, "stored block exceeds size bound");
        return Err(BlockError::corrupt(
            "block.bytes_too_large",
            "stored block exceeds the size bound",
        ));
    }
    let digest: [u8; 32] = Sha256::digest(&record.data).into();
    if digest != record.meta.checksum_sha256 {
        tracing::warn!(block_id = %block_id, "stored block checksum mismatch");
        return Err(BlockError::corrupt(
            "block.checksum_mismatch",
            "stored block checksum mismatch",
        ));
    }
    Ok(record)
}

async fn query_manifest_epoch(
    conn: &mut PgConnection,
    scope: &str,
    pinned_epoch: Option<i64>,
) -> Result<Option<ManifestEpoch>, BlockError> {
    validate_scope(scope)?;
    if pinned_epoch.is_some_and(|epoch| epoch < 1) {
        return Err(BlockError::validation(
            "manifest.invalid_snapshot",
            "pinned epoch must be at least 1",
        ));
    }
    let row = sqlx::query_as::<_, ManifestEpochRow>(
        "SELECT manifest_id, scope, epoch, window_start, window_end, \
                visible_blocks, cutoff, notes, created_at \
           FROM events.block_manifest \
          WHERE scope COLLATE \"C\" = $1 AND ($2::bigint IS NULL OR epoch <= $2) \
          ORDER BY epoch DESC \
          LIMIT 1",
    )
    .bind(scope)
    .bind(pinned_epoch)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(manifest_from_row))
}

type BlockMetaRow = (
    Uuid,
    i16,
    String,
    Vec<u8>,
    i32,
    i16,
    DateTime<Utc>,
    DateTime<Utc>,
    i64,
    i64,
    i64,
    String,
    Vec<u8>,
    Value,
    i32,
);

type ManifestEpochRow = (
    i64,
    String,
    i64,
    DateTime<Utc>,
    DateTime<Utc>,
    Vec<Uuid>,
    DateTime<Utc>,
    Value,
    DateTime<Utc>,
);

struct BlockRecordRow {
    block_id: Uuid,
    format_version: i16,
    writer_version: String,
    schema_fingerprint: Vec<u8>,
    promoted_version: i32,
    level: i16,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    row_count: i64,
    uncompressed_bytes: i64,
    compressed_bytes: i64,
    codec: String,
    checksum_sha256: Vec<u8>,
    stats: Value,
    generation: i32,
    state: String,
    superseded_by: Option<Uuid>,
    data: Vec<u8>,
    created_at: DateTime<Utc>,
    ready_at: Option<DateTime<Utc>>,
}

impl<'r> sqlx::FromRow<'r, PgRow> for BlockRecordRow {
    fn from_row(row: &'r PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            block_id: row.try_get("block_id")?,
            format_version: row.try_get("format_version")?,
            writer_version: row.try_get("writer_version")?,
            schema_fingerprint: row.try_get("schema_fingerprint")?,
            promoted_version: row.try_get("promoted_version")?,
            level: row.try_get("level")?,
            window_start: row.try_get("window_start")?,
            window_end: row.try_get("window_end")?,
            row_count: row.try_get("row_count")?,
            uncompressed_bytes: row.try_get("uncompressed_bytes")?,
            compressed_bytes: row.try_get("compressed_bytes")?,
            codec: row.try_get("codec")?,
            checksum_sha256: row.try_get("checksum_sha256")?,
            stats: row.try_get("stats")?,
            generation: row.try_get("generation")?,
            state: row.try_get("state")?,
            superseded_by: row.try_get("superseded_by")?,
            data: row.try_get("data")?,
            created_at: row.try_get("created_at")?,
            ready_at: row.try_get("ready_at")?,
        })
    }
}

impl BlockRecordRow {
    fn into_record(self) -> Result<BlockRecord, BlockError> {
        let meta = BlockMeta {
            block_id: self.block_id,
            format_version: self.format_version,
            writer_version: self.writer_version,
            schema_fingerprint: fixed_32(self.schema_fingerprint)?,
            promoted_version: self.promoted_version,
            level: self.level,
            window_start: self.window_start,
            window_end: self.window_end,
            row_count: self.row_count,
            uncompressed_bytes: self.uncompressed_bytes,
            compressed_bytes: self.compressed_bytes,
            codec: self.codec,
            checksum_sha256: fixed_32(self.checksum_sha256)?,
            stats: self.stats,
            generation: self.generation,
        };
        let state = parse_state(&self.state)?;
        Ok(BlockRecord {
            meta,
            state,
            superseded_by: self.superseded_by,
            data: self.data,
            created_at: self.created_at,
            ready_at: self.ready_at,
        })
    }
}

fn fixed_32(bytes: Vec<u8>) -> Result<[u8; 32], BlockError> {
    bytes.try_into().map_err(|_| {
        BlockError::corrupt(
            "block.metadata_invalid",
            "stored 32-byte metadata field has invalid length",
        )
    })
}

fn meta_from_row(row: BlockMetaRow) -> Result<BlockMeta, BlockError> {
    let (
        block_id,
        format_version,
        writer_version,
        schema_fingerprint,
        promoted_version,
        level,
        window_start,
        window_end,
        row_count,
        uncompressed_bytes,
        compressed_bytes,
        codec,
        checksum_sha256,
        stats,
        generation,
    ) = row;
    Ok(BlockMeta {
        block_id,
        format_version,
        writer_version,
        schema_fingerprint: fixed_32(schema_fingerprint)?,
        promoted_version,
        level,
        window_start,
        window_end,
        row_count,
        uncompressed_bytes,
        compressed_bytes,
        codec,
        checksum_sha256: fixed_32(checksum_sha256)?,
        stats,
        generation,
    })
}

fn manifest_from_row(row: ManifestEpochRow) -> ManifestEpoch {
    let (
        manifest_id,
        scope,
        epoch,
        window_start,
        window_end,
        visible_blocks,
        cutoff,
        notes,
        created_at,
    ) = row;
    ManifestEpoch {
        manifest_id,
        scope,
        epoch,
        window_start,
        window_end,
        visible_blocks,
        cutoff,
        notes,
        created_at,
    }
}

fn parse_state(value: &str) -> Result<BlockState, BlockError> {
    BLOCK_STATES
        .iter()
        .find(|(name, _)| *name == value)
        .map(|(_, state)| *state)
        .ok_or_else(|| BlockError::corrupt("block.metadata_invalid", "unknown stored block state"))
}

fn valid_text(value: &str, max_chars: usize) -> bool {
    !value.trim().is_empty() && value.chars().count() <= max_chars && !value.contains('\0')
}

fn validate_scope(scope: &str) -> Result<(), BlockError> {
    if !valid_text(scope, MAX_SCOPE_CHARS) {
        return Err(BlockError::validation(
            "manifest.invalid_scope",
            format!("scope must be 1..={MAX_SCOPE_CHARS} characters"),
        ));
    }
    Ok(())
}

fn validate_block_meta(meta: &BlockMeta, bytes: &[u8]) -> Result<(), BlockError> {
    if meta.block_id.is_nil() {
        return Err(BlockError::validation(
            "block.invalid_block_id",
            "block id must not be nil",
        ));
    }
    if meta.format_version < 1 {
        return Err(BlockError::validation(
            "block.invalid_format_version",
            "format version must be at least 1",
        ));
    }
    if !valid_text(&meta.writer_version, MAX_WRITER_VERSION_CHARS) {
        return Err(BlockError::validation(
            "block.invalid_writer_version",
            format!("writer version must be 1..={MAX_WRITER_VERSION_CHARS} characters"),
        ));
    }
    if !valid_text(&meta.codec, MAX_CODEC_CHARS) {
        return Err(BlockError::validation(
            "block.invalid_codec",
            format!("codec must be 1..={MAX_CODEC_CHARS} characters"),
        ));
    }
    if meta.window_end <= meta.window_start {
        return Err(BlockError::validation(
            "block.invalid_window",
            "window end must be after window start",
        ));
    }
    if meta.row_count <= 0
        || meta.uncompressed_bytes < 0
        || meta.compressed_bytes < 0
        || meta.generation < 1
        || meta.level < 0
        || u32::try_from(meta.promoted_version).map_or(true, |version| {
            version > open_engage_formats::MAX_PROMOTED_VERSION
        })
    {
        return Err(BlockError::validation(
            "block.invalid_counts",
            "block counts and versions are out of range",
        ));
    }
    if !meta.stats.is_object() || jsonb_len(&meta.stats) > MAX_STATS_BYTES {
        return Err(BlockError::validation(
            "block.invalid_stats",
            format!("stats must be a JSON object up to {MAX_STATS_BYTES} bytes"),
        ));
    }
    if bytes.len() > MAX_BLOCK_BYTES || meta.compressed_bytes > MAX_BLOCK_BYTES as i64 {
        return Err(BlockError::validation(
            "block.bytes_too_large",
            format!("block must be at most {MAX_BLOCK_BYTES} compressed bytes"),
        ));
    }
    if meta.compressed_bytes != bytes.len() as i64 {
        return Err(BlockError::validation(
            "block.size_mismatch",
            "compressed_bytes must equal payload length",
        ));
    }
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    if digest != meta.checksum_sha256 {
        return Err(BlockError::validation(
            "block.checksum_mismatch",
            "payload checksum does not match metadata",
        ));
    }
    Ok(())
}

/// Serialize manifest visibility transitions for one scope within `tx`.
pub(crate) async fn lock_manifest(conn: &mut PgConnection, scope: &str) -> Result<(), BlockError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('events.manifest:' || $1, 0))")
        .bind(scope)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

fn validate_transition(transition: &ManifestTransition) -> Result<(), BlockError> {
    validate_scope(&transition.scope)?;
    if transition.window_end <= transition.window_start {
        return Err(BlockError::validation(
            "manifest.invalid_window",
            "window end must be after window start",
        ));
    }
    // A conservative cutoff may lag the scored window start (unretired rows in
    // older or sealed windows), but may never advance past the window end.
    if transition.cutoff > transition.window_end {
        return Err(BlockError::validation(
            "manifest.invalid_cutoff",
            "cutoff must not exceed the manifest window end",
        ));
    }
    if transition.visible_blocks.len() > MAX_VISIBLE_BLOCKS {
        return Err(BlockError::validation(
            "manifest.invalid_visible_blocks",
            format!("visible blocks must not exceed {MAX_VISIBLE_BLOCKS}"),
        ));
    }
    let mut visible = HashSet::with_capacity(transition.visible_blocks.len());
    for id in &transition.visible_blocks {
        if id.is_nil() || !visible.insert(*id) {
            return Err(BlockError::validation(
                "manifest.invalid_visible_blocks",
                "visible blocks must be non-nil and unique",
            ));
        }
    }
    if transition.supersede.len() > MAX_VISIBLE_BLOCKS {
        return Err(BlockError::validation(
            "manifest.invalid_supersede",
            format!("superseded blocks must not exceed {MAX_VISIBLE_BLOCKS}"),
        ));
    }
    let mut superseded = HashSet::with_capacity(transition.supersede.len());
    for entry in &transition.supersede {
        if entry.block_id.is_nil()
            || visible.contains(&entry.block_id)
            || !superseded.insert(entry.block_id)
        {
            return Err(BlockError::validation(
                "manifest.invalid_supersede",
                "superseded blocks must be unique, non-nil and absent from visible blocks",
            ));
        }
    }
    for entry in &transition.supersede {
        if let Some(target) = entry.superseded_by {
            if target.is_nil() || target == entry.block_id || superseded.contains(&target) {
                return Err(BlockError::validation(
                    "manifest.invalid_supersede",
                    "replacement block is invalid",
                ));
            }
        }
    }
    if !transition.notes.is_object() || jsonb_len(&transition.notes) > MAX_NOTES_BYTES {
        return Err(BlockError::validation(
            "manifest.invalid_notes",
            format!("notes must be a JSON object up to {MAX_NOTES_BYTES} bytes"),
        ));
    }
    Ok(())
}

fn validate_snapshot(snapshot: &ReadSnapshot) -> Result<(), BlockError> {
    validate_scope(&snapshot.scope)?;
    if snapshot.max_blocks == 0 || snapshot.max_blocks > MAX_VISIBLE_BLOCKS {
        return Err(BlockError::validation(
            "manifest.invalid_snapshot",
            format!("max_blocks must be 1..={MAX_VISIBLE_BLOCKS}"),
        ));
    }
    if snapshot.pinned_epoch.is_some_and(|epoch| epoch < 1) {
        return Err(BlockError::validation(
            "manifest.invalid_snapshot",
            "pinned epoch must be at least 1",
        ));
    }
    Ok(())
}

fn jsonb_len(value: &Value) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

async fn lock_block_states(
    tx: &mut PgConnection,
    ids: &BTreeSet<Uuid>,
) -> Result<HashMap<Uuid, BlockState>, BlockError> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let ordered: Vec<Uuid> = ids.iter().copied().collect();
    let rows = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT block_id, state FROM events.event_blocks \
          WHERE block_id = ANY($1::uuid[]) ORDER BY block_id FOR UPDATE",
    )
    .bind(&ordered)
    .fetch_all(&mut *tx)
    .await?;
    let mut states = HashMap::with_capacity(rows.len());
    for (id, state) in rows {
        states.insert(id, parse_state(&state)?);
    }
    Ok(states)
}

pub(crate) async fn query_visible_blocks(
    conn: &mut PgConnection,
    snapshot: &ReadSnapshot,
) -> Result<Vec<BlockMeta>, BlockError> {
    let manifest: Option<Vec<Uuid>> = sqlx::query_scalar(
        "SELECT visible_blocks FROM events.block_manifest \
          WHERE scope COLLATE \"C\" = $1 AND ($2::bigint IS NULL OR epoch <= $2) \
          ORDER BY epoch DESC LIMIT 1",
    )
    .bind(&snapshot.scope)
    .bind(snapshot.pinned_epoch)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(visible_ids) = manifest else {
        return Ok(Vec::new());
    };
    if visible_ids.len() > snapshot.max_blocks {
        return Err(BlockError::validation(
            "manifest.visible_blocks_limit_exceeded",
            format!(
                "visible block query exceeded {} blocks",
                snapshot.max_blocks
            ),
        ));
    }
    let mut seen = HashSet::with_capacity(visible_ids.len());
    for id in &visible_ids {
        if id.is_nil() || !seen.insert(*id) {
            return Err(BlockError::corrupt(
                "block.manifest_block_duplicate",
                "manifest visible blocks must be non-nil and unique",
            ));
        }
    }
    if visible_ids.is_empty() {
        return Ok(Vec::new());
    }
    let meta_rows = sqlx::query_as::<_, BlockMetaRow>(
        "SELECT block_id, format_version, writer_version, schema_fingerprint, \
                promoted_version, level, window_start, window_end, row_count, \
                uncompressed_bytes, compressed_bytes, codec, checksum_sha256, \
                stats, generation \
           FROM events.event_blocks WHERE block_id = ANY($1::uuid[])",
    )
    .bind(&visible_ids)
    .fetch_all(&mut *conn)
    .await?;
    let state_rows = sqlx::query_as::<_, (Uuid, String, Option<Uuid>)>(
        "SELECT block_id, state, superseded_by FROM events.event_blocks \
          WHERE block_id = ANY($1::uuid[])",
    )
    .bind(&visible_ids)
    .fetch_all(&mut *conn)
    .await?;
    let mut metas = HashMap::with_capacity(meta_rows.len());
    for row in meta_rows {
        let meta = meta_from_row(row)?;
        metas.insert(meta.block_id, meta);
    }
    let mut states = HashMap::with_capacity(state_rows.len());
    for (id, state, superseded_by) in state_rows {
        states.insert(id, (state, superseded_by));
    }
    let mut visible = Vec::with_capacity(visible_ids.len());
    for id in visible_ids {
        let Some(meta) = metas.remove(&id) else {
            return Err(BlockError::corrupt(
                "block.manifest_block_missing",
                "manifest visible block metadata missing",
            ));
        };
        let Some((state, superseded_by)) = states.remove(&id) else {
            return Err(BlockError::corrupt(
                "block.manifest_block_missing",
                "manifest visible block state missing",
            ));
        };
        if state != "ready" || superseded_by.is_some() {
            return Err(BlockError::corrupt(
                "block.manifest_block_unavailable",
                "manifest visible block is not ready",
            ));
        }
        visible.push(meta);
    }
    Ok(visible)
}

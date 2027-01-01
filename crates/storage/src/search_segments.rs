//! SRCH-002/SRCH-003 persistent manifest and storage for embedded search
//! segments. Segment bytes are immutable `BuiltSegment` payloads split across
//! `search.segment_blocks` parts; manifest transitions are transactional and
//! visible sets are checksum-verified on every load.

use chrono::{DateTime, Utc};
use open_engage_search::{
    BuiltSegment, EntityKind, FieldConfig, FieldSource, FieldType, SearchError, SearchSchema,
    SEGMENT_FORMAT_VERSION,
};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::StorageError;

pub const DEFAULT_PART_BYTES: usize = 1_048_576;
pub const MAX_VISIBLE_SEGMENTS: usize = 64;

#[derive(Debug, thiserror::Error)]
pub enum SearchSegmentError {
    #[error("search store database error")]
    Db,
    #[error("invalid search input ({code}): {detail}")]
    Invalid { code: &'static str, detail: String },
    #[error(transparent)]
    Search(#[from] SearchError),
    #[error("search segment corrupt ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("search conflict ({code}): {detail}")]
    Conflict { code: &'static str, detail: String },
    #[error("search segment not found")]
    NotFound,
}

impl SearchSegmentError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Db => "search.db_error",
            Self::Invalid { code, .. } | Self::Corrupt { code, .. } | Self::Conflict { code, .. } => {
                code
            }
            Self::Search(error) => error.code(),
            Self::NotFound => "search.not_found",
        }
    }
}

impl From<sqlx::Error> for SearchSegmentError {
    fn from(_: sqlx::Error) -> Self {
        Self::Db
    }
}

impl From<StorageError> for SearchSegmentError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Db(_) => Self::Db,
            StorageError::Invalid(detail) => Self::Invalid {
                code: "search.invalid_input",
                detail,
            },
            StorageError::NotFound(detail) => Self::Conflict {
                code: "search.not_found",
                detail,
            },
            StorageError::Conflict(detail) => Self::Conflict {
                code: "search.conflict",
                detail,
            },
            StorageError::Runtime(_) => Self::Db,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SearchSegmentMeta {
    pub segment_id: Uuid,
    pub entity: EntityKind,
    pub format_version: i32,
    pub level: i16,
    pub state: String,
    pub generation: i64,
    pub doc_count: i64,
    pub source_window_start: Option<DateTime<Utc>>,
    pub source_window_end: Option<DateTime<Utc>>,
    pub source_block_ids: Vec<Uuid>,
    pub source_config_version: i32,
    pub uncompressed_bytes: i64,
    pub compressed_bytes: i64,
    pub checksum: Vec<u8>,
    pub built_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct SearchIndexStateRow {
    pub entity: EntityKind,
    pub indexed_through: Option<DateTime<Utc>>,
    pub config_version: i32,
    pub visible_segment_set_hash: Option<Vec<u8>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct PersistSegment<'a> {
    pub entity: EntityKind,
    pub level: i16,
    pub generation: i64,
    pub built: &'a BuiltSegment,
    pub source_window_start: Option<DateTime<Utc>>,
    pub source_window_end: Option<DateTime<Utc>>,
    pub source_block_ids: Vec<Uuid>,
    pub replace_visible: bool,
}

fn entity_from_str(raw: &str) -> Result<EntityKind, SearchSegmentError> {
    EntityKind::parse(raw).ok_or_else(|| SearchSegmentError::Invalid {
        code: "search.invalid_entity",
        detail: "entity must be profile or event".to_string(),
    })
}

/// Upsert one configured field for an entity (operator config, audited via
/// updated_at/config_version). Only configured fields are ever indexed.
pub async fn upsert_index_config(
    pool: &PgPool,
    entity: EntityKind,
    field_name: &str,
    source: &str,
    field_type: &str,
    tokenizer: &str,
) -> Result<(), SearchSegmentError> {
    if field_name.trim().is_empty() || field_name.len() > 128 || field_name.contains('\0') {
        return Err(SearchSegmentError::Invalid {
            code: "search.invalid_config",
            detail: "field_name must be 1..=128 nonblank characters".to_string(),
        });
    }
    if !matches!(source, "column" | "attribute" | "property") {
        return Err(SearchSegmentError::Invalid {
            code: "search.invalid_config",
            detail: "unknown field source".to_string(),
        });
    }
    if FieldType::parse(field_type).is_none() {
        return Err(SearchSegmentError::Invalid {
            code: "search.invalid_config",
            detail: "unknown field type".to_string(),
        });
    }
    if !matches!(tokenizer, "default" | "raw" | "whitespace" | "en_stem") {
        return Err(SearchSegmentError::Invalid {
            code: "search.invalid_config",
            detail: "unknown tokenizer".to_string(),
        });
    }
    sqlx::query(
        "INSERT INTO search.index_configs \
         (entity, field_name, field_source, field_type, tokenizer, indexed, stored, config_version) \
         VALUES ($1, $2, $3, $4, $5, true, false, 1) \
         ON CONFLICT (entity, field_name) DO UPDATE \
         SET field_source = EXCLUDED.field_source, \
             field_type = EXCLUDED.field_type, \
             tokenizer = EXCLUDED.tokenizer, \
             config_version = search.index_configs.config_version + 1, \
             updated_at = clock_timestamp()",
    )
    .bind(entity.as_str())
    .bind(field_name)
    .bind(source)
    .bind(field_type)
    .bind(tokenizer)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn load_search_schema(
    pool: &PgPool,
    entity: EntityKind,
) -> Result<SearchSchema, SearchSegmentError> {
    let rows = sqlx::query(
        "SELECT field_name, field_source, field_type, tokenizer, indexed, stored, config_version \
           FROM search.index_configs WHERE entity = $1 ORDER BY field_name",
    )
    .bind(entity.as_str())
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Err(SearchSegmentError::Conflict {
            code: "search.no_config",
            detail: "no search index configuration for entity".to_string(),
        });
    }
    let mut config_version = 1;
    let mut fields = Vec::with_capacity(rows.len());
    for row in rows {
        config_version = config_version.max(row.try_get::<i32, _>("config_version")?);
        let source = match row.try_get::<String, _>("field_source")?.as_str() {
            "column" => FieldSource::Column,
            "attribute" => FieldSource::Attribute,
            _ => FieldSource::Property,
        };
        let kind_raw: String = row.try_get("field_type")?;
        let field_type =
            FieldType::parse(&kind_raw).ok_or_else(|| SearchSegmentError::Invalid {
                code: "search.invalid_config",
                detail: "stored field type is invalid".to_string(),
            })?;
        fields.push(FieldConfig {
            field_name: row.try_get("field_name")?,
            field_source: source,
            field_type,
            tokenizer: row.try_get("tokenizer")?,
            indexed: row.try_get("indexed")?,
            stored: row.try_get("stored")?,
        });
    }
    let schema = SearchSchema {
        entity,
        config_version,
        fields,
    };
    schema.validate()?;
    Ok(schema)
}

fn segment_meta_from_row(row: &sqlx::postgres::PgRow) -> Result<SearchSegmentMeta, SearchSegmentError> {
    let entity_raw: String = row.try_get("entity")?;
    Ok(SearchSegmentMeta {
        segment_id: row.try_get("segment_id")?,
        entity: entity_from_str(&entity_raw)?,
        format_version: row.try_get("format_version")?,
        level: row.try_get("level")?,
        state: row.try_get("state")?,
        generation: row.try_get("generation")?,
        doc_count: row.try_get("doc_count")?,
        source_window_start: row.try_get("source_window_start")?,
        source_window_end: row.try_get("source_window_end")?,
        source_block_ids: row.try_get("source_block_ids")?,
        source_config_version: row.try_get("source_config_version")?,
        uncompressed_bytes: row.try_get("uncompressed_bytes")?,
        compressed_bytes: row.try_get("compressed_bytes")?,
        checksum: row.try_get("checksum")?,
        built_at: row.try_get("built_at")?,
    })
}

async fn visible_hash(
    conn: &mut sqlx::PgConnection,
    entity: EntityKind,
) -> Result<Vec<u8>, SearchSegmentError> {
    let ids: Vec<(Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT segment_id, checksum FROM search.segments \
          WHERE entity = $1 AND state = 'ready' \
          ORDER BY generation DESC, built_at DESC, segment_id DESC LIMIT $2",
    )
    .bind(entity.as_str())
    .bind(MAX_VISIBLE_SEGMENTS as i64)
    .fetch_all(&mut *conn)
    .await?;
    let mut hasher = Sha256::new();
    for (id, checksum) in ids {
        hasher.update(id.as_bytes());
        hasher.update(&checksum);
    }
    Ok(hasher.finalize().to_vec())
}

/// Persist a built segment atomically: writing manifest/parts (invisible),
/// then marking ready and updating index_state. With `replace_visible` the old
/// ready segments are superseded (`retiring`, `superseded_by=new`). Returns
/// the new segment id.
pub async fn persist_segment(
    pool: &PgPool,
    input: PersistSegment<'_>,
) -> Result<Uuid, SearchSegmentError> {
    input.built.verify()?;
    if input.built.bytes.is_empty() {
        return Err(SearchSegmentError::Invalid {
            code: "search.invalid_segment",
            detail: "segment bytes are empty".to_string(),
        });
    }
    let segment_id = Uuid::now_v7();
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO search.segments \
         (segment_id, entity, format_version, level, state, generation, doc_count, \
          source_window_start, source_window_end, source_block_ids, source_config_version, \
          uncompressed_bytes, compressed_bytes, checksum, built_at) \
         VALUES ($1, $2, $3, $4, 'building', $5, $6, $7, $8, $9, $10, $11, $11, $12, clock_timestamp())",
    )
    .bind(segment_id)
    .bind(input.entity.as_str())
    .bind(SEGMENT_FORMAT_VERSION as i32)
    .bind(input.level)
    .bind(input.generation)
    .bind(input.built.doc_count)
    .bind(input.source_window_start)
    .bind(input.source_window_end)
    .bind(&input.source_block_ids)
    .bind(input.built.schema_version)
    .bind(input.built.bytes.len() as i64)
    .bind(&input.built.checksum)
    .execute(&mut *tx)
    .await?;
    let mut part_no = 0i32;
    for chunk in input.built.bytes.chunks(DEFAULT_PART_BYTES) {
        sqlx::query(
            "INSERT INTO search.segment_blocks (segment_id, part_no, data, bytes) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(segment_id)
        .bind(part_no)
        .bind(chunk)
        .bind(chunk.len() as i64)
        .execute(&mut *tx)
        .await?;
        part_no += 1;
    }
    if input.replace_visible {
        sqlx::query(
            "UPDATE search.segments \
                SET state = 'retiring', superseded_by = $2, retired_at = clock_timestamp() \
              WHERE entity = $1 AND state = 'ready'",
        )
        .bind(input.entity.as_str())
        .bind(segment_id)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "UPDATE search.segments SET state = 'ready' \
          WHERE segment_id = $1 AND state = 'building'",
    )
    .bind(segment_id)
    .execute(&mut *tx)
    .await?;
    let hash = visible_hash(&mut *tx, input.entity).await?;
    let indexed_through = input
        .source_window_end
        .or(input.built.max_occurred_at);
    sqlx::query(
        "INSERT INTO search.index_state \
         (entity, indexed_through, config_version, visible_segment_set_hash, updated_at) \
         VALUES ($1, $2, $3, $4, clock_timestamp()) \
         ON CONFLICT (entity) DO UPDATE \
         SET indexed_through = GREATEST(search.index_state.indexed_through, EXCLUDED.indexed_through), \
             config_version = EXCLUDED.config_version, \
             visible_segment_set_hash = EXCLUDED.visible_segment_set_hash, \
             updated_at = clock_timestamp()",
    )
    .bind(input.entity.as_str())
    .bind(indexed_through)
    .bind(input.built.schema_version)
    .bind(&hash)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(segment_id)
}

/// Visible (ready) segments for an entity, newest generation first.
pub async fn visible_segments(
    pool: &PgPool,
    entity: EntityKind,
) -> Result<Vec<SearchSegmentMeta>, SearchSegmentError> {
    let rows = sqlx::query(
        "SELECT segment_id, entity, format_version, level, state, generation, doc_count, \
                source_window_start, source_window_end, source_block_ids, source_config_version, \
                uncompressed_bytes, compressed_bytes, checksum, built_at \
           FROM search.segments \
          WHERE entity = $1 AND state = 'ready' \
          ORDER BY generation DESC, built_at DESC, segment_id DESC LIMIT $2",
    )
    .bind(entity.as_str())
    .bind(MAX_VISIBLE_SEGMENTS as i64)
    .fetch_all(pool)
    .await?;
    rows.iter().map(segment_meta_from_row).collect()
}

/// Load and verify a segment's concatenated bytes. On checksum/size mismatch
/// the segment is quarantined (`retiring`) and a loud corrupt error returned.
pub async fn load_segment_bytes(
    pool: &PgPool,
    segment_id: Uuid,
) -> Result<(Vec<u8>, SearchSegmentMeta), SearchSegmentError> {
    let row = sqlx::query(
        "SELECT segment_id, entity, format_version, level, state, generation, doc_count, \
                source_window_start, source_window_end, source_block_ids, source_config_version, \
                uncompressed_bytes, compressed_bytes, checksum, built_at \
           FROM search.segments WHERE segment_id = $1",
    )
    .bind(segment_id)
    .fetch_optional(pool)
    .await?
    .ok_or(SearchSegmentError::NotFound)?;
    let meta = segment_meta_from_row(&row)?;
    let parts: Vec<(Vec<u8>,)> = sqlx::query_as(
        "SELECT data FROM search.segment_blocks WHERE segment_id = $1 ORDER BY part_no",
    )
    .bind(segment_id)
    .fetch_all(pool)
    .await?;
    let mut bytes = Vec::with_capacity(meta.uncompressed_bytes.max(0) as usize);
    for (part,) in parts {
        bytes.extend_from_slice(&part);
    }
    let digest = Sha256::digest(&bytes);
    if digest.as_slice() != meta.checksum.as_slice()
        || bytes.len() as i64 != meta.uncompressed_bytes
    {
        let _ = quarantine_segment(pool, segment_id).await;
        return Err(SearchSegmentError::Corrupt {
            code: "search.checksum_mismatch",
            detail: "stored segment bytes failed checksum/size verification".to_string(),
        });
    }
    Ok((bytes, meta))
}

pub async fn quarantine_segment(
    pool: &PgPool,
    segment_id: Uuid,
) -> Result<bool, SearchSegmentError> {
    let updated = sqlx::query(
        "UPDATE search.segments SET state = 'retiring', retired_at = clock_timestamp() \
          WHERE segment_id = $1 AND state IN ('ready', 'building')",
    )
    .bind(segment_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

/// Mark a segment retiring and point `superseded_by` at the replacement.
pub async fn retire_segment(
    pool: &PgPool,
    segment_id: Uuid,
    superseded_by: Option<Uuid>,
) -> Result<bool, SearchSegmentError> {
    let updated = sqlx::query(
        "UPDATE search.segments             SET state = 'retiring', superseded_by = COALESCE($2, superseded_by),                 retired_at = COALESCE(retired_at, clock_timestamp())           WHERE segment_id = $1 AND state IN ('ready', 'building')",
    )
    .bind(segment_id)
    .bind(superseded_by)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

pub async fn delete_segment(
    pool: &PgPool,
    segment_id: Uuid,
) -> Result<bool, SearchSegmentError> {
    let mut tx = pool.begin().await?;
    let updated = sqlx::query(
        "UPDATE search.segments SET state = 'deleted', deleted_at = clock_timestamp() \
          WHERE segment_id = $1 AND state IN ('retiring', 'ready')",
    )
    .bind(segment_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if updated == 1 {
        sqlx::query("DELETE FROM search.segment_blocks WHERE segment_id = $1")
            .bind(segment_id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(updated == 1)
}

pub async fn index_state(
    pool: &PgPool,
    entity: EntityKind,
) -> Result<Option<SearchIndexStateRow>, SearchSegmentError> {
    let row = sqlx::query(
        "SELECT entity, indexed_through, config_version, visible_segment_set_hash, updated_at \
           FROM search.index_state WHERE entity = $1",
    )
    .bind(entity.as_str())
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let raw: String = row.try_get("entity")?;
    Ok(Some(SearchIndexStateRow {
        entity: entity_from_str(&raw)?,
        indexed_through: row.try_get("indexed_through")?,
        config_version: row.try_get("config_version")?,
        visible_segment_set_hash: row.try_get("visible_segment_set_hash")?,
        updated_at: row.try_get("updated_at")?,
    }))
}

/// Mark `building` rows/parts older than a janitor horizon as failed/deleted
/// (crash-orphan cleanup; invisible segments are never queryable).
pub async fn cleanup_building_segments(
    pool: &PgPool,
    older_than: DateTime<Utc>,
) -> Result<u64, SearchSegmentError> {
    let deleted = sqlx::query(
        "DELETE FROM search.segments \
          WHERE state = 'building' AND built_at < $1",
    )
    .bind(older_than)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(deleted)
}

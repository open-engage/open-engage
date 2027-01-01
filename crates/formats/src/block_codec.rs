//! Immutable Parquet block codec (FMT-002, ADR-003, ADR-004).
//!
//! Blocks are a Parquet v1 file with Zstd compression, dictionary encoding,
//! page/chunk statistics, an external SHA-256 checksum over the whole encoded
//! block, and deterministic row ordering by `(occurred_at, event_id, input
//! index)`. Metadata keys under `open_engage.*` carry the format version,
//! Arrow schema fingerprint, promoted schema, row/byte counts and block stats.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use arrow_array::builder::StringDictionaryBuilder;
use arrow_array::types::{UInt16Type, UInt8Type};
use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray, UInt16Array, UInt64Array,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use open_engage_domain::{CanonicalJson, EventEnvelope, EventSource};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::{encode_arrow_schema, ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::{KeyValue, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::event_codec::CodecError;
use crate::promoted::{
    is_promoted_name, resolve_promoted_schema, PromotedPropertyDef, MAX_PROMOTED_COLUMNS,
    MAX_PROMOTED_COLUMN_NAME_LEN, MAX_PROMOTED_PATH_CHARS, MAX_PROMOTED_PATH_DEPTH,
    MAX_PROMOTED_PATH_SEGMENT_CHARS, MAX_PROMOTED_VERSION,
};

pub const BLOCK_FORMAT_VERSION_V1: u16 = 1;
/// Hard upper bound for a single encoded block (spec §3).
pub const MAX_BLOCK_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_ROW_GROUP_ROWS: usize = 65_536;
const DEFAULT_ZSTD_LEVEL: i32 = 3;
const DEFAULT_MAX_UNCOMPRESSED_BYTES: usize = 1024 * 1024 * 1024;
const DEFAULT_MAX_ROWS: usize = 1_000_000;
const DEFAULT_MAX_PROPERTIES_BYTES: usize = 32 * 1024;
const DEFAULT_READ_BATCH_ROWS: usize = 1024;
const DICTIONARY_PAGE_SIZE_LIMIT: usize = 1024 * 1024;
const WRITER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Arrow type of a promoted property column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PromotedType {
    Utf8,
    Int64,
    Float64,
    Bool,
    TimestampMicrosUtc,
}

/// Declarative promoted property column definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromotedColumn {
    pub name: String,
    pub path: Vec<String>,
    pub data_type: PromotedType,
}

/// Versioned promoted-property schema recorded in block metadata.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PromotedSchema {
    pub version: u32,
    pub columns: Vec<PromotedColumn>,
}

/// Per-column min/max/null statistics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub null_count: u64,
}

/// Row-group statistics for every block column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowGroupStats {
    pub row_count: u64,
    pub columns: BTreeMap<String, ColumnStats>,
}

/// Block-level statistics (block min/max/null + row-group stats summary).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStats {
    pub row_count: u64,
    pub row_groups: Vec<RowGroupStats>,
    pub columns: BTreeMap<String, ColumnStats>,
    pub promoted_invalid_counts: BTreeMap<String, u64>,
}

/// Writer configuration and resource bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockWriteOptions {
    pub row_group_rows: usize,
    pub zstd_level: i32,
    pub max_block_bytes: usize,
    pub max_uncompressed_bytes: usize,
    pub max_rows: usize,
    pub max_properties_bytes: usize,
    pub promoted: PromotedSchema,
    pub promoted_definitions: Vec<PromotedPropertyDef>,
}

impl Default for BlockWriteOptions {
    fn default() -> Self {
        Self {
            row_group_rows: DEFAULT_ROW_GROUP_ROWS,
            zstd_level: DEFAULT_ZSTD_LEVEL,
            max_block_bytes: MAX_BLOCK_BYTES,
            max_uncompressed_bytes: DEFAULT_MAX_UNCOMPRESSED_BYTES,
            max_rows: DEFAULT_MAX_ROWS,
            max_properties_bytes: DEFAULT_MAX_PROPERTIES_BYTES,
            promoted: PromotedSchema::default(),
            promoted_definitions: Vec::new(),
        }
    }
}

/// Result of encoding one immutable block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockWriteResult {
    pub bytes: Vec<u8>,
    pub row_count: u64,
    pub uncompressed_bytes: u64,
    pub stats: BlockStats,
    pub checksum: [u8; 32],
    pub schema_fingerprint: [u8; 32],
}

/// Parsed and validated block metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockMetadata {
    pub format_version: u16,
    pub writer_version: String,
    pub codec: &'static str,
    pub zstd_level: i32,
    pub schema_fingerprint: [u8; 32],
    pub promoted_schema: PromotedSchema,
    pub promoted_version: u32,
    pub row_count: u64,
    pub uncompressed_bytes: u64,
    pub stats: BlockStats,
}

/// Column projection; `All` returns fixed columns, promoted columns, then raw properties.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ColumnProjection {
    #[default]
    All,
    Columns(Vec<String>),
}

impl ColumnProjection {
    pub fn columns<I, S>(columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Columns(columns.into_iter().map(Into::into).collect())
    }
}

/// Inclusive row-group pruning predicate evaluated against block statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockPredicate {
    pub column: String,
    pub min: Option<Value>,
    pub max: Option<Value>,
}

impl BlockPredicate {
    pub fn range(column: impl Into<String>, min: Value, max: Value) -> Self {
        Self {
            column: column.into(),
            min: Some(min),
            max: Some(max),
        }
    }

    pub fn eq(column: impl Into<String>, value: Value) -> Self {
        Self {
            column: column.into(),
            min: Some(value.clone()),
            max: Some(value),
        }
    }
}

/// Cooperative cancellation token shared between readers and callers.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, AtomicOrdering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(AtomicOrdering::SeqCst)
    }
}

/// Bounded streaming reader options.
#[derive(Debug, Clone)]
pub struct BlockReadOptions {
    pub batch_rows: usize,
    pub max_rows: Option<u64>,
    pub max_uncompressed_bytes: usize,
    pub max_compressed_bytes: usize,
    pub cancellation: CancellationToken,
}

impl Default for BlockReadOptions {
    fn default() -> Self {
        Self {
            batch_rows: DEFAULT_READ_BATCH_ROWS,
            max_rows: None,
            max_uncompressed_bytes: DEFAULT_MAX_UNCOMPRESSED_BYTES,
            max_compressed_bytes: MAX_BLOCK_BYTES,
            cancellation: CancellationToken::new(),
        }
    }
}

enum StreamColumn {
    Block(usize),
    Null(PromotedType),
}

/// Streaming block reader bounded by batch rows and configured limits.
pub struct BlockStream {
    reader: Option<ParquetRecordBatchReader>,
    output_schema: SchemaRef,
    columns: Vec<StreamColumn>,
    selected_row_groups: Vec<usize>,
    total_row_groups: usize,
    cancellation: CancellationToken,
    remaining_rows: Option<u64>,
    finished: bool,
}

impl BlockStream {
    pub fn schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    pub fn total_row_groups(&self) -> usize {
        self.total_row_groups
    }

    pub fn selected_row_groups(&self) -> &[usize] {
        &self.selected_row_groups
    }

    pub fn pruned_row_groups(&self) -> usize {
        self.total_row_groups
            .saturating_sub(self.selected_row_groups.len())
    }

    fn project_batch(&self, batch: RecordBatch) -> Result<RecordBatch, CodecError> {
        let rows = batch.num_rows();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            match column {
                StreamColumn::Block(source) => {
                    let column = batch
                        .columns()
                        .get(*source)
                        .ok_or(CodecError::CorruptBlock("projected batch missing column"))?;
                    columns.push(column.clone());
                }
                StreamColumn::Null(data_type) => {
                    columns.push(null_promoted_array(*data_type, rows));
                }
            }
        }
        RecordBatch::try_new(self.output_schema.clone(), columns)
            .map_err(|_| CodecError::CorruptBlock("projected batch schema mismatch"))
    }
}

impl Iterator for BlockStream {
    type Item = Result<RecordBatch, CodecError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.finished {
                return None;
            }
            if self.cancellation.is_cancelled() {
                self.finished = true;
                return Some(Err(CodecError::Cancelled));
            }
            if self.remaining_rows == Some(0) {
                self.finished = true;
                return None;
            }
            let Some(reader) = self.reader.as_mut() else {
                self.finished = true;
                return None;
            };
            let batch = match reader.next() {
                Some(Ok(batch)) => batch,
                Some(Err(error)) => {
                    self.finished = true;
                    return Some(Err(map_read_error(error)));
                }
                None => {
                    self.finished = true;
                    return None;
                }
            };
            if batch.num_rows() == 0 {
                continue;
            }
            let take_rows = match self.remaining_rows {
                Some(remaining) if remaining < batch.num_rows() as u64 => remaining as usize,
                _ => batch.num_rows(),
            };
            if take_rows == 0 {
                continue;
            }
            let batch = if take_rows == batch.num_rows() {
                batch
            } else {
                batch.slice(0, take_rows)
            };
            if let Some(remaining) = self.remaining_rows.as_mut() {
                *remaining -= take_rows as u64;
            }
            return match self.project_batch(batch) {
                Ok(batch) => Some(Ok(batch)),
                Err(error) => {
                    self.finished = true;
                    Some(Err(error))
                }
            };
        }
    }
}

/// Block codec boundary (spec §6).
pub trait BlockCodec {
    fn write(
        &self,
        events: impl Iterator<Item = Result<EventEnvelope, CodecError>>,
        opts: &BlockWriteOptions,
    ) -> Result<BlockWriteResult, CodecError>;

    fn read(
        &self,
        bytes: &[u8],
        projection: &ColumnProjection,
        predicate: Option<&BlockPredicate>,
    ) -> Result<BlockStream, CodecError>;

    fn verify(&self, bytes: &[u8], expected_checksum: &[u8; 32]) -> Result<(), CodecError>;
}

/// Parquet block codec v1.
#[derive(Debug, Clone, Copy, Default)]
pub struct BlockCodecV1;

impl BlockCodecV1 {
    pub fn read_with_options(
        &self,
        bytes: &[u8],
        projection: &ColumnProjection,
        predicate: Option<&BlockPredicate>,
        options: &BlockReadOptions,
    ) -> Result<BlockStream, CodecError> {
        self.read_core(bytes, projection, predicate, options, None)
    }

    /// Read a block through a target promoted schema, synthesizing typed nulls
    /// for promoted columns the block predates.
    pub fn read_evolved(
        &self,
        bytes: &[u8],
        target: &PromotedSchema,
        projection: &ColumnProjection,
        predicate: Option<&BlockPredicate>,
    ) -> Result<BlockStream, CodecError> {
        self.read_with_promoted_schema(
            bytes,
            target,
            projection,
            predicate,
            &BlockReadOptions::default(),
        )
    }

    /// Evolved read with explicit streaming/cancellation bounds.
    pub fn read_with_promoted_schema(
        &self,
        bytes: &[u8],
        target: &PromotedSchema,
        projection: &ColumnProjection,
        predicate: Option<&BlockPredicate>,
        options: &BlockReadOptions,
    ) -> Result<BlockStream, CodecError> {
        self.read_core(bytes, projection, predicate, options, Some(target))
    }

    fn read_core(
        &self,
        bytes: &[u8],
        projection: &ColumnProjection,
        predicate: Option<&BlockPredicate>,
        options: &BlockReadOptions,
        target: Option<&PromotedSchema>,
    ) -> Result<BlockStream, CodecError> {
        validate_read_options(options)?;
        if let Some(target) = target {
            validate_promoted_schema(target).map_err(CodecError::InvalidOptions)?;
        }
        if options.cancellation.is_cancelled() {
            return Err(CodecError::Cancelled);
        }
        let parsed = parse_block(
            bytes,
            options.max_compressed_bytes,
            Some(options.max_uncompressed_bytes),
        )?;
        let parquet_schema = parsed.parquet.file_metadata().schema_descr();
        let resolved = match target {
            None => resolve_projection(&parsed.schema, parquet_schema, projection)?,
            Some(target) => {
                resolve_evolved_projection(&parsed.schema, parquet_schema, target, projection)?
            }
        };
        let selected = match target {
            None => select_row_groups(predicate, &parsed.metadata, &parsed.schema)?,
            Some(target) => {
                select_row_groups_evolved(predicate, &parsed.metadata, &parsed.schema, target)?
            }
        };
        let total_row_groups = parsed.parquet.num_row_groups();
        let arrow_meta = ArrowReaderMetadata::try_new(
            Arc::clone(&parsed.parquet),
            ArrowReaderOptions::new().with_schema(parsed.schema.clone()),
        )
        .map_err(|_| CodecError::InvalidSchema("block schema does not match parquet layout"))?;
        let ResolvedProjection {
            output_schema,
            mask,
            columns,
        } = resolved;
        let reader = if selected.is_empty() || options.max_rows == Some(0) {
            None
        } else {
            let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                parsed.bytes.clone(),
                arrow_meta,
            )
            .with_batch_size(options.batch_rows)
            .with_row_groups(selected.clone())
            .with_projection(mask);
            Some(
                builder
                    .build()
                    .map_err(|_| CodecError::CorruptBlock("failed to initialize block reader"))?,
            )
        };
        Ok(BlockStream {
            reader,
            output_schema,
            columns,
            selected_row_groups: selected,
            total_row_groups,
            cancellation: options.cancellation.clone(),
            remaining_rows: options.max_rows,
            finished: false,
        })
    }

    pub fn inspect(&self, bytes: &[u8]) -> Result<BlockMetadata, CodecError> {
        parse_block(bytes, MAX_BLOCK_BYTES, None).map(|parsed| parsed.metadata)
    }

    pub fn inspect_with_options(
        &self,
        bytes: &[u8],
        options: &BlockReadOptions,
    ) -> Result<BlockMetadata, CodecError> {
        validate_read_options(options)?;
        if options.cancellation.is_cancelled() {
            return Err(CodecError::Cancelled);
        }
        parse_block(
            bytes,
            options.max_compressed_bytes,
            Some(options.max_uncompressed_bytes),
        )
        .map(|parsed| parsed.metadata)
    }
}

impl BlockCodec for BlockCodecV1 {
    fn write(
        &self,
        events: impl Iterator<Item = Result<EventEnvelope, CodecError>>,
        opts: &BlockWriteOptions,
    ) -> Result<BlockWriteResult, CodecError> {
        validate_write_options(opts)?;
        let mut collected = Vec::new();
        let mut estimated_bytes: usize = 0;
        for item in events {
            let event = item?;
            if collected.len() >= opts.max_rows {
                return Err(CodecError::RowLimitExceeded { max: opts.max_rows });
            }
            validate_event(&event, opts)?;
            let estimate = event.properties.as_bytes().len().saturating_add(256);
            estimated_bytes = estimated_bytes.saturating_add(estimate);
            if estimated_bytes > opts.max_uncompressed_bytes {
                return Err(CodecError::MemoryLimitExceeded {
                    limit: opts.max_uncompressed_bytes,
                });
            }
            collected.push(event);
        }
        if collected.is_empty() {
            return Err(CodecError::EmptyBlock);
        }
        collected.sort_by_key(|a| (a.occurred_at, a.event_id));

        let plan = resolve_write_promoted_plan(opts, &collected)?;
        let schema: SchemaRef = Arc::new(build_schema(&plan.schema));
        let schema_fingerprint: [u8; 32] =
            Sha256::digest(encode_arrow_schema(&schema).as_bytes()).into();
        let mut block_stats_builder = StatsBuilder::new(&schema);
        let mut promoted_invalid_counts: BTreeMap<String, u64> = plan
            .schema
            .columns
            .iter()
            .map(|column| (column.name.clone(), 0))
            .collect();
        let mut batches = Vec::new();
        let mut row_group_stats = Vec::new();
        let mut uncompressed_bytes: u64 = 0;
        for chunk in collected.chunks(opts.row_group_rows) {
            let (batch, stats) = build_row_group(
                chunk,
                &schema,
                &plan.schema,
                &plan.scopes,
                &mut block_stats_builder,
                &mut promoted_invalid_counts,
            )?;
            uncompressed_bytes = uncompressed_bytes
                .checked_add(batch.get_array_memory_size() as u64)
                .ok_or(CodecError::MemoryLimitExceeded {
                    limit: opts.max_uncompressed_bytes,
                })?;
            if uncompressed_bytes > opts.max_uncompressed_bytes as u64 {
                return Err(CodecError::MemoryLimitExceeded {
                    limit: opts.max_uncompressed_bytes,
                });
            }
            batches.push(batch);
            row_group_stats.push(stats);
        }
        let row_count = collected.len() as u64;
        let stats = BlockStats {
            row_count,
            row_groups: row_group_stats,
            columns: block_stats_builder.finish(),
            promoted_invalid_counts,
        };

        let promoted_json =
            serde_json::to_string(&plan.schema).map_err(|_| CodecError::EncodeFailed)?;
        let stats_json = serde_json::to_string(&stats).map_err(|_| CodecError::EncodeFailed)?;
        let key_values = vec![
            KeyValue::new(
                "open_engage.format_version".to_string(),
                BLOCK_FORMAT_VERSION_V1.to_string(),
            ),
            KeyValue::new(
                "open_engage.writer_version".to_string(),
                WRITER_VERSION.to_string(),
            ),
            KeyValue::new(
                "open_engage.schema_fingerprint".to_string(),
                hex::encode(schema_fingerprint),
            ),
            KeyValue::new("open_engage.codec".to_string(), "zstd".to_string()),
            KeyValue::new(
                "open_engage.zstd_level".to_string(),
                opts.zstd_level.to_string(),
            ),
            KeyValue::new(
                "open_engage.promoted_schema_version".to_string(),
                plan.schema.version.to_string(),
            ),
            KeyValue::new(
                "open_engage.promoted_version".to_string(),
                plan.schema.version.to_string(),
            ),
            KeyValue::new("open_engage.promoted_schema".to_string(), promoted_json),
            KeyValue::new("open_engage.row_count".to_string(), row_count.to_string()),
            KeyValue::new(
                "open_engage.uncompressed_bytes".to_string(),
                uncompressed_bytes.to_string(),
            ),
            KeyValue::new("open_engage.stats".to_string(), stats_json),
            KeyValue::new(
                "open_engage.checksum_algorithm".to_string(),
                "sha256".to_string(),
            ),
            KeyValue::new(
                "open_engage.checksum_scope".to_string(),
                "whole_block".to_string(),
            ),
        ];
        let zstd_level = ZstdLevel::try_new(opts.zstd_level)
            .map_err(|_| CodecError::InvalidOptions("invalid zstd level"))?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(zstd_level))
            .set_dictionary_enabled(true)
            .set_dictionary_page_size_limit(DICTIONARY_PAGE_SIZE_LIMIT)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(opts.row_group_rows))
            .set_created_by(format!("open-engage-formats {WRITER_VERSION}"))
            .set_key_value_metadata(Some(key_values))
            .build();

        let exceeded = Arc::new(AtomicBool::new(false));
        let sink = LimitedBlockWriter::new(opts.max_block_bytes, Arc::clone(&exceeded));
        let mut writer = ArrowWriter::try_new(sink, schema, Some(props))
            .map_err(|_| write_error(&exceeded, opts.max_block_bytes))?;
        for batch in &batches {
            writer
                .write(batch)
                .map_err(|_| write_error(&exceeded, opts.max_block_bytes))?;
            writer
                .flush()
                .map_err(|_| write_error(&exceeded, opts.max_block_bytes))?;
        }
        let sink = writer
            .into_inner()
            .map_err(|_| write_error(&exceeded, opts.max_block_bytes))?;
        let bytes = sink.into_bytes();
        if bytes.len() > opts.max_block_bytes {
            return Err(CodecError::MemoryLimitExceeded {
                limit: opts.max_block_bytes,
            });
        }
        let checksum: [u8; 32] = Sha256::digest(&bytes).into();
        Ok(BlockWriteResult {
            bytes,
            row_count,
            uncompressed_bytes,
            stats,
            checksum,
            schema_fingerprint,
        })
    }

    fn read(
        &self,
        bytes: &[u8],
        projection: &ColumnProjection,
        predicate: Option<&BlockPredicate>,
    ) -> Result<BlockStream, CodecError> {
        self.read_with_options(bytes, projection, predicate, &BlockReadOptions::default())
    }

    fn verify(&self, bytes: &[u8], expected_checksum: &[u8; 32]) -> Result<(), CodecError> {
        let actual: [u8; 32] = Sha256::digest(bytes).into();
        if &actual != expected_checksum {
            return Err(CodecError::ChecksumMismatch);
        }
        parse_block(bytes, MAX_BLOCK_BYTES, None)?;
        Ok(())
    }
}

fn validate_write_options(opts: &BlockWriteOptions) -> Result<(), CodecError> {
    if opts.row_group_rows == 0 {
        return Err(CodecError::InvalidOptions(
            "row_group_rows must be positive",
        ));
    }
    if ZstdLevel::try_new(opts.zstd_level).is_err() {
        return Err(CodecError::InvalidOptions("invalid zstd_level"));
    }
    if opts.max_block_bytes == 0 || opts.max_block_bytes > MAX_BLOCK_BYTES {
        return Err(CodecError::InvalidOptions("invalid max_block_bytes"));
    }
    if opts.max_uncompressed_bytes == 0 {
        return Err(CodecError::InvalidOptions("invalid max_uncompressed_bytes"));
    }
    if opts.max_rows == 0 {
        return Err(CodecError::InvalidOptions("invalid max_rows"));
    }
    if opts.max_properties_bytes == 0 || opts.max_properties_bytes > DEFAULT_MAX_PROPERTIES_BYTES {
        return Err(CodecError::InvalidOptions("invalid max_properties_bytes"));
    }
    if opts.promoted_definitions.is_empty() {
        return validate_promoted_schema(&opts.promoted).map_err(CodecError::InvalidOptions);
    }
    if opts.promoted != PromotedSchema::default() {
        return Err(CodecError::InvalidOptions(
            "promoted schema and promoted definitions are mutually exclusive",
        ));
    }
    let mut names = BTreeSet::new();
    for definition in &opts.promoted_definitions {
        definition
            .validate()
            .map_err(|error| CodecError::InvalidOptions(error.code()))?;
        if !names.insert(definition.name.as_str()) {
            return Err(CodecError::InvalidOptions("promoted.duplicate_column"));
        }
    }
    Ok(())
}

struct WritePromotedPlan {
    schema: PromotedSchema,
    scopes: Vec<Option<String>>,
}

fn resolve_write_promoted_plan(
    opts: &BlockWriteOptions,
    events: &[EventEnvelope],
) -> Result<WritePromotedPlan, CodecError> {
    if opts.promoted_definitions.is_empty() {
        return Ok(WritePromotedPlan {
            scopes: vec![None; opts.promoted.columns.len()],
            schema: opts.promoted.clone(),
        });
    }
    let active: Vec<&PromotedPropertyDef> = opts
        .promoted_definitions
        .iter()
        .filter(|definition| definition.active)
        .collect();
    let event_types: BTreeSet<&str> = events
        .iter()
        .map(|event| event.event_type.as_str())
        .collect();
    let mut applicable: BTreeSet<String> = BTreeSet::new();
    for event_type in &event_types {
        let resolved = resolve_promoted_schema(event_type, &opts.promoted_definitions, None)
            .map_err(|error| CodecError::InvalidOptions(error.code()))?;
        applicable.extend(resolved.columns.into_iter().map(|column| column.name));
    }
    let mut selected: Vec<&PromotedPropertyDef> = active
        .into_iter()
        .filter(|definition| applicable.contains(&definition.name))
        .collect();
    selected.sort_by(|left, right| {
        (left.position, left.name.as_str()).cmp(&(right.position, right.name.as_str()))
    });
    if selected.len() > MAX_PROMOTED_COLUMNS {
        return Err(CodecError::InvalidOptions("promoted.too_many_columns"));
    }
    let version = selected
        .iter()
        .map(|definition| definition.version)
        .max()
        .unwrap_or(0);
    let mut columns = Vec::with_capacity(selected.len());
    let mut scopes = Vec::with_capacity(selected.len());
    for definition in selected {
        columns.push(PromotedColumn {
            name: definition.name.clone(),
            path: definition.path.clone(),
            data_type: definition.data_type,
        });
        scopes.push(
            (definition.event_type != crate::promoted::PROMOTED_EVENT_TYPE_ANY)
                .then(|| definition.event_type.clone()),
        );
    }
    Ok(WritePromotedPlan {
        schema: PromotedSchema { version, columns },
        scopes,
    })
}

fn validate_read_options(opts: &BlockReadOptions) -> Result<(), CodecError> {
    if opts.batch_rows == 0 {
        return Err(CodecError::InvalidOptions("batch_rows must be positive"));
    }
    if opts.max_uncompressed_bytes == 0 {
        return Err(CodecError::InvalidOptions(
            "max_uncompressed_bytes must be positive",
        ));
    }
    if opts.max_compressed_bytes == 0 || opts.max_compressed_bytes > MAX_BLOCK_BYTES {
        return Err(CodecError::InvalidOptions("invalid max_compressed_bytes"));
    }
    Ok(())
}

fn validate_promoted_schema(promoted: &PromotedSchema) -> Result<(), &'static str> {
    if promoted.version > MAX_PROMOTED_VERSION
        || (!promoted.columns.is_empty() && promoted.version == 0)
    {
        return Err("invalid promoted schema version");
    }
    if promoted.columns.len() > MAX_PROMOTED_COLUMNS {
        return Err("too many promoted columns");
    }
    let mut names = BTreeSet::new();
    for column in &promoted.columns {
        if !is_promoted_name(&column.name) || column.name.len() > MAX_PROMOTED_COLUMN_NAME_LEN {
            return Err("invalid promoted column name");
        }
        if !names.insert(column.name.as_str()) {
            return Err("duplicate promoted column name");
        }
        let total_chars: usize = column
            .path
            .iter()
            .map(|segment| segment.chars().count())
            .sum();
        if column.path.is_empty()
            || column.path.len() > MAX_PROMOTED_PATH_DEPTH
            || column.path.iter().any(|segment| {
                segment.is_empty() || segment.chars().count() > MAX_PROMOTED_PATH_SEGMENT_CHARS
            })
            || total_chars > MAX_PROMOTED_PATH_CHARS
        {
            return Err("invalid promoted column path");
        }
    }
    Ok(())
}

fn validate_event(event: &EventEnvelope, opts: &BlockWriteOptions) -> Result<(), CodecError> {
    if !event
        .occurred_at
        .timestamp_subsec_nanos()
        .is_multiple_of(1000)
    {
        return Err(CodecError::InvalidEvent {
            code: "invalid_timestamp_precision",
            detail: "occurred_at has sub-microsecond precision".to_string(),
        });
    }
    if !event
        .received_at
        .timestamp_subsec_nanos()
        .is_multiple_of(1000)
    {
        return Err(CodecError::InvalidEvent {
            code: "invalid_timestamp_precision",
            detail: "received_at has sub-microsecond precision".to_string(),
        });
    }
    let canonical = CanonicalJson::parse_json(event.properties.as_str()).map_err(|error| {
        CodecError::InvalidEvent {
            code: error.code(),
            detail: error.to_string(),
        }
    })?;
    if canonical != event.properties {
        return Err(CodecError::InvalidEvent {
            code: "validation_failed",
            detail: "non-canonical properties encoding".to_string(),
        });
    }
    if event.properties.as_bytes().len() > opts.max_properties_bytes {
        return Err(CodecError::InvalidEvent {
            code: "payload_too_large",
            detail: "event properties exceed configured maximum".to_string(),
        });
    }
    Ok(())
}

fn build_schema(promoted: &PromotedSchema) -> Schema {
    let utc = Some("UTC".into());
    let mut fields = vec![
        Field::new("event_id", DataType::FixedSizeBinary(16), false),
        Field::new(
            "occurred_at",
            DataType::Timestamp(TimeUnit::Microsecond, utc.clone()),
            false,
        ),
        Field::new(
            "received_at",
            DataType::Timestamp(TimeUnit::Microsecond, utc.clone()),
            false,
        ),
        Field::new(
            "event_type",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("schema_version", DataType::UInt16, false),
        Field::new("format_version", DataType::UInt16, false),
        Field::new("customer_id", DataType::Utf8, true),
        Field::new("external_id", DataType::Utf8, true),
        Field::new("anonymous_id", DataType::Utf8, true),
        Field::new("message_id", DataType::Utf8, true),
        Field::new(
            "source",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("ingest_seq", DataType::UInt64, true),
    ];
    for column in &promoted.columns {
        fields.push(Field::new(
            &column.name,
            promoted_arrow_type(column.data_type),
            true,
        ));
    }
    fields.push(Field::new("properties", DataType::Utf8, false));
    Schema::new(fields)
}

fn promoted_arrow_type(data_type: PromotedType) -> DataType {
    match data_type {
        PromotedType::Utf8 => DataType::Utf8,
        PromotedType::Int64 => DataType::Int64,
        PromotedType::Float64 => DataType::Float64,
        PromotedType::Bool => DataType::Boolean,
        PromotedType::TimestampMicrosUtc => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
    }
}

fn build_row_group(
    events: &[EventEnvelope],
    schema: &SchemaRef,
    promoted: &PromotedSchema,
    scopes: &[Option<String>],
    block_stats: &mut StatsBuilder,
    promoted_invalid_counts: &mut BTreeMap<String, u64>,
) -> Result<(RecordBatch, RowGroupStats), CodecError> {
    let mut rg_stats = StatsBuilder::new(schema);
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    let mut ids: Vec<[u8; 16]> = Vec::with_capacity(events.len());
    for event in events {
        let id = *event.event_id.as_uuid().as_bytes();
        push_both(
            &mut rg_stats,
            block_stats,
            "event_id",
            Scalar::Text(hex::encode(id)),
        );
        ids.push(id);
    }
    columns.push(Arc::new(
        FixedSizeBinaryArray::try_from_iter(ids.iter().copied())
            .map_err(|_| CodecError::EncodeFailed)?,
    ));

    let occurred: Vec<i64> = events
        .iter()
        .map(|event| event.occurred_at.timestamp_micros())
        .collect();
    for value in &occurred {
        push_both(
            &mut rg_stats,
            block_stats,
            "occurred_at",
            Scalar::Int(*value),
        );
    }
    columns.push(Arc::new(
        TimestampMicrosecondArray::from(occurred).with_timezone("UTC"),
    ));

    let received: Vec<i64> = events
        .iter()
        .map(|event| event.received_at.timestamp_micros())
        .collect();
    for value in &received {
        push_both(
            &mut rg_stats,
            block_stats,
            "received_at",
            Scalar::Int(*value),
        );
    }
    columns.push(Arc::new(
        TimestampMicrosecondArray::from(received).with_timezone("UTC"),
    ));

    let mut event_types =
        StringDictionaryBuilder::<UInt16Type>::with_capacity(events.len(), 16, 256);
    for event in events {
        let value = event.event_type.as_str();
        push_both(
            &mut rg_stats,
            block_stats,
            "event_type",
            Scalar::Text(value.to_string()),
        );
        event_types
            .append(value)
            .map_err(|_| CodecError::EncodeFailed)?;
    }
    columns.push(Arc::new(event_types.finish()));

    let schema_versions: Vec<u16> = events.iter().map(|event| event.schema_version).collect();
    for value in &schema_versions {
        push_both(
            &mut rg_stats,
            block_stats,
            "schema_version",
            Scalar::Int(i64::from(*value)),
        );
    }
    columns.push(Arc::new(UInt16Array::from(schema_versions)));

    let format_versions: Vec<u16> = events.iter().map(|event| event.format_version).collect();
    for value in &format_versions {
        push_both(
            &mut rg_stats,
            block_stats,
            "format_version",
            Scalar::Int(i64::from(*value)),
        );
    }
    columns.push(Arc::new(UInt16Array::from(format_versions)));

    let customer_ids: Vec<Option<&str>> = events
        .iter()
        .map(|event| event.subject.customer_id.as_ref().map(|id| id.as_str()))
        .collect();
    for value in &customer_ids {
        match value {
            Some(text) => push_both(
                &mut rg_stats,
                block_stats,
                "customer_id",
                Scalar::Text((*text).to_string()),
            ),
            None => push_null_both(&mut rg_stats, block_stats, "customer_id"),
        }
    }
    columns.push(Arc::new(StringArray::from(customer_ids)));

    let external_ids: Vec<Option<&str>> = events
        .iter()
        .map(|event| event.subject.external_id.as_deref())
        .collect();
    for value in &external_ids {
        match value {
            Some(text) => push_both(
                &mut rg_stats,
                block_stats,
                "external_id",
                Scalar::Text((*text).to_string()),
            ),
            None => push_null_both(&mut rg_stats, block_stats, "external_id"),
        }
    }
    columns.push(Arc::new(StringArray::from(external_ids)));

    let anonymous_ids: Vec<Option<&str>> = events
        .iter()
        .map(|event| event.subject.anonymous_id.as_deref())
        .collect();
    for value in &anonymous_ids {
        match value {
            Some(text) => push_both(
                &mut rg_stats,
                block_stats,
                "anonymous_id",
                Scalar::Text((*text).to_string()),
            ),
            None => push_null_both(&mut rg_stats, block_stats, "anonymous_id"),
        }
    }
    columns.push(Arc::new(StringArray::from(anonymous_ids)));

    let message_ids: Vec<Option<&str>> = events
        .iter()
        .map(|event| event.message_id.as_ref().map(|id| id.as_str()))
        .collect();
    for value in &message_ids {
        match value {
            Some(text) => push_both(
                &mut rg_stats,
                block_stats,
                "message_id",
                Scalar::Text((*text).to_string()),
            ),
            None => push_null_both(&mut rg_stats, block_stats, "message_id"),
        }
    }
    columns.push(Arc::new(StringArray::from(message_ids)));

    let mut sources = StringDictionaryBuilder::<UInt8Type>::with_capacity(events.len(), 8, 64);
    for event in events {
        let value = source_name(event.source)?;
        push_both(
            &mut rg_stats,
            block_stats,
            "source",
            Scalar::Text(value.to_string()),
        );
        sources
            .append(value)
            .map_err(|_| CodecError::EncodeFailed)?;
    }
    columns.push(Arc::new(sources.finish()));

    let ingest_values: Vec<Option<u64>> = events
        .iter()
        .map(|event| event.ingest_seq.map(|seq| seq.0 as u64))
        .collect();
    for event in events {
        match event.ingest_seq {
            Some(seq) => push_both(&mut rg_stats, block_stats, "ingest_seq", Scalar::Int(seq.0)),
            None => push_null_both(&mut rg_stats, block_stats, "ingest_seq"),
        }
    }
    columns.push(Arc::new(UInt64Array::from(ingest_values)));

    if !promoted.columns.is_empty() {
        let mut parsed_properties = Vec::with_capacity(events.len());
        for event in events {
            let value: Value = serde_json::from_str(event.properties.as_str())
                .map_err(|_| CodecError::EncodeFailed)?;
            parsed_properties.push(value);
        }
        for (column_index, column) in promoted.columns.iter().enumerate() {
            let scope = scopes.get(column_index).and_then(Option::as_deref);
            let mut extracts: Vec<PromotedExtract> = Vec::with_capacity(events.len());
            for (event, value) in events.iter().zip(&parsed_properties) {
                let extract = if scope.is_some_and(|scope| event.event_type.as_str() != scope) {
                    PromotedExtract::Null
                } else {
                    extract_promoted(value, column)
                };
                match &extract {
                    PromotedExtract::Valid(scalar) => {
                        push_both(&mut rg_stats, block_stats, &column.name, scalar.clone())
                    }
                    PromotedExtract::Null => {
                        push_null_both(&mut rg_stats, block_stats, &column.name);
                    }
                    PromotedExtract::Invalid => {
                        push_null_both(&mut rg_stats, block_stats, &column.name);
                        let count = promoted_invalid_counts
                            .entry(column.name.clone())
                            .or_insert(0);
                        *count = count.saturating_add(1);
                    }
                }
                extracts.push(extract);
            }
            columns.push(build_promoted_array(column.data_type, &extracts)?);
        }
    }

    let properties: Vec<&str> = events
        .iter()
        .map(|event| event.properties.as_str())
        .collect();
    for text in &properties {
        push_both(
            &mut rg_stats,
            block_stats,
            "properties",
            Scalar::Text((*text).to_string()),
        );
    }
    columns.push(Arc::new(StringArray::from(properties)));

    let batch =
        RecordBatch::try_new(schema.clone(), columns).map_err(|_| CodecError::EncodeFailed)?;
    Ok((
        batch,
        RowGroupStats {
            row_count: events.len() as u64,
            columns: rg_stats.finish(),
        },
    ))
}

fn source_name(source: EventSource) -> Result<&'static str, CodecError> {
    const NAMES: [(EventSource, &str); 5] = [
        (EventSource::Http, "http"),
        (EventSource::Batch, "batch"),
        (EventSource::Sdk, "sdk"),
        (EventSource::Import, "import"),
        (EventSource::Internal, "internal"),
    ];
    NAMES
        .iter()
        .find(|(candidate, _)| *candidate == source)
        .map(|(_, name)| *name)
        .ok_or(CodecError::EncodeFailed)
}

enum PromotedExtract {
    Valid(Scalar),
    Null,
    Invalid,
}

enum Lookup<'a> {
    Value(&'a Value),
    Null,
    Missing,
    WrongType,
}

fn lookup_path<'a>(root: &'a Value, path: &[String]) -> Lookup<'a> {
    let mut current = root;
    for segment in path {
        match current {
            Value::Object(map) => match map.get(segment) {
                Some(Value::Null) => return Lookup::Null,
                Some(next) => current = next,
                None => return Lookup::Missing,
            },
            _ => return Lookup::WrongType,
        }
    }
    if current.is_null() {
        Lookup::Null
    } else {
        Lookup::Value(current)
    }
}

fn extract_promoted(value: &Value, column: &PromotedColumn) -> PromotedExtract {
    match lookup_path(value, &column.path) {
        Lookup::Null => PromotedExtract::Null,
        Lookup::Missing | Lookup::WrongType => PromotedExtract::Invalid,
        Lookup::Value(found) => match parse_promoted_scalar(found, column.data_type) {
            Some(scalar) => PromotedExtract::Valid(scalar),
            None => PromotedExtract::Invalid,
        },
    }
}

fn parse_promoted_scalar(value: &Value, data_type: PromotedType) -> Option<Scalar> {
    match data_type {
        PromotedType::Utf8 => value.as_str().map(|text| Scalar::Text(text.to_string())),
        PromotedType::Int64 => value.as_i64().map(Scalar::Int),
        PromotedType::Float64 => value
            .as_f64()
            .filter(|number| number.is_finite())
            .map(Scalar::Float),
        PromotedType::Bool => value.as_bool().map(Scalar::Bool),
        PromotedType::TimestampMicrosUtc => {
            let text = value.as_str()?;
            let parsed = DateTime::parse_from_rfc3339(text).ok()?;
            if !parsed.timestamp_subsec_nanos().is_multiple_of(1000) {
                return None;
            }
            Some(Scalar::Int(parsed.with_timezone(&Utc).timestamp_micros()))
        }
    }
}

fn null_promoted_array(data_type: PromotedType, rows: usize) -> ArrayRef {
    match data_type {
        PromotedType::Utf8 => Arc::new(StringArray::from(vec![None::<&str>; rows])),
        PromotedType::Int64 => Arc::new(Int64Array::from(vec![None::<i64>; rows])),
        PromotedType::Float64 => Arc::new(Float64Array::from(vec![None::<f64>; rows])),
        PromotedType::Bool => Arc::new(BooleanArray::from(vec![None::<bool>; rows])),
        PromotedType::TimestampMicrosUtc => {
            Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>; rows]).with_timezone("UTC"))
        }
    }
}

fn build_promoted_array(
    data_type: PromotedType,
    extracts: &[PromotedExtract],
) -> Result<ArrayRef, CodecError> {
    let array: ArrayRef = match data_type {
        PromotedType::Utf8 => {
            let values: Vec<Option<&str>> = extracts
                .iter()
                .map(|extract| match extract {
                    PromotedExtract::Valid(Scalar::Text(text)) => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            Arc::new(StringArray::from(values))
        }
        PromotedType::Int64 => {
            let values: Vec<Option<i64>> = extracts
                .iter()
                .map(|extract| match extract {
                    PromotedExtract::Valid(Scalar::Int(value)) => Some(*value),
                    _ => None,
                })
                .collect();
            Arc::new(Int64Array::from(values))
        }
        PromotedType::Float64 => {
            let values: Vec<Option<f64>> = extracts
                .iter()
                .map(|extract| match extract {
                    PromotedExtract::Valid(Scalar::Float(value)) => Some(*value),
                    _ => None,
                })
                .collect();
            Arc::new(Float64Array::from(values))
        }
        PromotedType::Bool => {
            let values: Vec<Option<bool>> = extracts
                .iter()
                .map(|extract| match extract {
                    PromotedExtract::Valid(Scalar::Bool(value)) => Some(*value),
                    _ => None,
                })
                .collect();
            Arc::new(BooleanArray::from(values))
        }
        PromotedType::TimestampMicrosUtc => {
            let values: Vec<Option<i64>> = extracts
                .iter()
                .map(|extract| match extract {
                    PromotedExtract::Valid(Scalar::Int(value)) => Some(*value),
                    _ => None,
                })
                .collect();
            Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
        }
    };
    Ok(array)
}

#[derive(Debug, Clone, PartialEq)]
enum Scalar {
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
}

impl Scalar {
    fn to_json(&self) -> Value {
        match self {
            Scalar::Int(value) => Value::from(*value),
            Scalar::Float(value) => Value::from(*value),
            Scalar::Text(value) => Value::String(value.clone()),
            Scalar::Bool(value) => Value::Bool(*value),
        }
    }
}

impl PartialOrd for Scalar {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Scalar::Int(left), Scalar::Int(right)) => left.partial_cmp(right),
            (Scalar::Float(left), Scalar::Float(right)) => left.partial_cmp(right),
            (Scalar::Text(left), Scalar::Text(right)) => left.partial_cmp(right),
            (Scalar::Bool(left), Scalar::Bool(right)) => left.partial_cmp(right),
            _ => None,
        }
    }
}

#[derive(Debug, Default, Clone)]
struct ScalarStats {
    min: Option<Scalar>,
    max: Option<Scalar>,
    null_count: u64,
}

impl ScalarStats {
    fn push(&mut self, value: Scalar) {
        let lower = self
            .min
            .as_ref()
            .is_none_or(|current| matches!(value.partial_cmp(current), Some(Ordering::Less)));
        if lower {
            self.min = Some(value.clone());
        }
        let higher = self
            .max
            .as_ref()
            .is_none_or(|current| matches!(value.partial_cmp(current), Some(Ordering::Greater)));
        if higher {
            self.max = Some(value);
        }
    }

    fn push_null(&mut self) {
        self.null_count = self.null_count.saturating_add(1);
    }

    fn finish(&self) -> ColumnStats {
        ColumnStats {
            min: self.min.as_ref().map(Scalar::to_json),
            max: self.max.as_ref().map(Scalar::to_json),
            null_count: self.null_count,
        }
    }
}

struct StatsBuilder {
    columns: BTreeMap<String, ScalarStats>,
}

impl StatsBuilder {
    fn new(schema: &Schema) -> Self {
        Self {
            columns: schema
                .fields()
                .iter()
                .map(|field| (field.name().clone(), ScalarStats::default()))
                .collect(),
        }
    }

    fn push(&mut self, name: &str, value: Scalar) {
        if let Some(stats) = self.columns.get_mut(name) {
            stats.push(value);
        }
    }

    fn push_null(&mut self, name: &str) {
        if let Some(stats) = self.columns.get_mut(name) {
            stats.push_null();
        }
    }

    fn finish(&self) -> BTreeMap<String, ColumnStats> {
        self.columns
            .iter()
            .map(|(name, stats)| (name.clone(), stats.finish()))
            .collect()
    }
}

fn push_both(rg: &mut StatsBuilder, block: &mut StatsBuilder, name: &str, value: Scalar) {
    rg.push(name, value.clone());
    block.push(name, value);
}

fn push_null_both(rg: &mut StatsBuilder, block: &mut StatsBuilder, name: &str) {
    rg.push_null(name);
    block.push_null(name);
}

struct LimitedBlockWriter {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: Arc<AtomicBool>,
}

impl LimitedBlockWriter {
    fn new(limit: usize, exceeded: Arc<AtomicBool>) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            exceeded,
        }
    }

    fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for LimitedBlockWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.bytes.len().checked_add(buf.len()) {
            Some(total) if total <= self.limit => {
                self.bytes.extend_from_slice(buf);
                Ok(buf.len())
            }
            _ => {
                self.exceeded.store(true, AtomicOrdering::SeqCst);
                Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "block exceeds byte limit",
                ))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_error(exceeded: &AtomicBool, limit: usize) -> CodecError {
    if exceeded.load(AtomicOrdering::SeqCst) {
        CodecError::MemoryLimitExceeded { limit }
    } else {
        CodecError::EncodeFailed
    }
}

struct ParsedBlock {
    bytes: Bytes,
    parquet: Arc<ParquetMetaData>,
    metadata: BlockMetadata,
    schema: SchemaRef,
}

fn parse_block(
    bytes: &[u8],
    max_compressed_bytes: usize,
    max_uncompressed_bytes: Option<usize>,
) -> Result<ParsedBlock, CodecError> {
    if bytes.len() > max_compressed_bytes {
        return Err(CodecError::MemoryLimitExceeded {
            limit: max_compressed_bytes,
        });
    }
    if bytes.len() < 12 {
        return Err(CodecError::CorruptMetadata("truncated block"));
    }
    if &bytes[..4] != b"PAR1" || &bytes[bytes.len() - 4..] != b"PAR1" {
        return Err(CodecError::CorruptMetadata("invalid parquet magic"));
    }
    let footer_len = u32::from_le_bytes([
        bytes[bytes.len() - 8],
        bytes[bytes.len() - 7],
        bytes[bytes.len() - 6],
        bytes[bytes.len() - 5],
    ]) as usize;
    let metadata_start = bytes
        .len()
        .checked_sub(8)
        .and_then(|value| value.checked_sub(footer_len))
        .ok_or(CodecError::CorruptMetadata("invalid footer length"))?;
    if metadata_start < 4 {
        return Err(CodecError::CorruptMetadata("invalid footer length"));
    }
    let owned = Bytes::copy_from_slice(bytes);
    let parquet = ParquetMetaDataReader::new()
        .parse_and_finish(&owned)
        .map_err(|_| CodecError::CorruptMetadata("invalid parquet metadata"))?;
    let parquet = Arc::new(parquet);
    let key_values = collect_key_values(parquet.file_metadata().key_value_metadata())?;

    let raw_format_version = required_key(&key_values, "open_engage.format_version")?;
    let format_version: u16 = raw_format_version
        .parse()
        .map_err(|_| CodecError::CorruptMetadata("invalid format version"))?;
    if format_version != BLOCK_FORMAT_VERSION_V1 {
        return Err(CodecError::UnsupportedFormatVersion {
            found: format_version,
        });
    }
    let writer_version = required_key(&key_values, "open_engage.writer_version")?;
    if writer_version.is_empty() {
        return Err(CodecError::CorruptMetadata("missing writer version"));
    }
    if required_key(&key_values, "open_engage.codec")? != "zstd" {
        return Err(CodecError::CorruptMetadata("unsupported codec"));
    }
    let zstd_level: i32 = required_key(&key_values, "open_engage.zstd_level")?
        .parse()
        .map_err(|_| CodecError::CorruptMetadata("invalid zstd level"))?;
    if ZstdLevel::try_new(zstd_level).is_err() {
        return Err(CodecError::CorruptMetadata("invalid zstd level"));
    }

    let promoted_schema_version: u32 =
        required_key(&key_values, "open_engage.promoted_schema_version")?
            .parse()
            .map_err(|_| CodecError::CorruptMetadata("invalid promoted schema version"))?;
    let promoted_version = match key_values.get("open_engage.promoted_version") {
        Some(raw) => raw
            .parse::<u32>()
            .map_err(|_| CodecError::CorruptMetadata("invalid promoted version"))?,
        None => promoted_schema_version,
    };
    if promoted_version != promoted_schema_version {
        return Err(CodecError::CorruptMetadata("promoted version mismatch"));
    }
    let promoted_schema: PromotedSchema =
        serde_json::from_str(required_key(&key_values, "open_engage.promoted_schema")?)
            .map_err(|_| CodecError::CorruptMetadata("invalid promoted schema"))?;
    if promoted_schema.version != promoted_schema_version {
        return Err(CodecError::CorruptMetadata(
            "promoted schema version mismatch",
        ));
    }
    validate_promoted_schema(&promoted_schema).map_err(CodecError::CorruptMetadata)?;
    let schema: SchemaRef = Arc::new(build_schema(&promoted_schema));
    let fingerprint =
        decode_fingerprint(required_key(&key_values, "open_engage.schema_fingerprint")?)?;
    let expected_fingerprint: [u8; 32] =
        Sha256::digest(encode_arrow_schema(&schema).as_bytes()).into();
    if fingerprint != expected_fingerprint {
        return Err(CodecError::InvalidSchema("schema fingerprint mismatch"));
    }

    let row_count: u64 = required_key(&key_values, "open_engage.row_count")?
        .parse()
        .map_err(|_| CodecError::CorruptMetadata("invalid row count"))?;
    if row_count == 0 || parquet.num_row_groups() == 0 {
        return Err(CodecError::CorruptMetadata("empty block"));
    }
    let footer_rows = u64::try_from(parquet.file_metadata().num_rows())
        .map_err(|_| CodecError::CorruptMetadata("negative row count"))?;
    if footer_rows != row_count {
        return Err(CodecError::CorruptMetadata("row count mismatch"));
    }
    let mut sum_rows: u64 = 0;
    let mut footer_uncompressed: u64 = 0;
    for row_group in parquet.row_groups() {
        let group_rows = u64::try_from(row_group.num_rows())
            .map_err(|_| CodecError::CorruptMetadata("negative row group rows"))?;
        sum_rows = sum_rows
            .checked_add(group_rows)
            .ok_or(CodecError::CorruptMetadata("row count overflow"))?;
        let group_bytes = u64::try_from(row_group.total_byte_size())
            .map_err(|_| CodecError::CorruptMetadata("negative row group bytes"))?;
        footer_uncompressed = footer_uncompressed
            .checked_add(group_bytes)
            .ok_or(CodecError::CorruptMetadata("row group bytes overflow"))?;
    }
    if sum_rows != row_count {
        return Err(CodecError::CorruptMetadata("row group row count mismatch"));
    }

    let uncompressed_bytes: u64 = required_key(&key_values, "open_engage.uncompressed_bytes")?
        .parse()
        .map_err(|_| CodecError::CorruptMetadata("invalid uncompressed bytes"))?;
    if let Some(limit) = max_uncompressed_bytes {
        if uncompressed_bytes > limit as u64 || footer_uncompressed > limit as u64 {
            return Err(CodecError::MemoryLimitExceeded { limit });
        }
    }

    let stats: BlockStats = serde_json::from_str(required_key(&key_values, "open_engage.stats")?)
        .map_err(|_| CodecError::CorruptMetadata("invalid stats metadata"))?;
    validate_stats(&stats, &schema, &promoted_schema, &parquet, row_count)?;
    if required_key(&key_values, "open_engage.checksum_algorithm")? != "sha256" {
        return Err(CodecError::CorruptMetadata(
            "unsupported checksum algorithm",
        ));
    }
    if required_key(&key_values, "open_engage.checksum_scope")? != "whole_block" {
        return Err(CodecError::CorruptMetadata("invalid checksum scope"));
    }
    let encoded_schema = required_key(&key_values, "ARROW:schema")?;
    if encoded_schema.is_empty() {
        return Err(CodecError::CorruptMetadata("missing arrow schema"));
    }
    validate_parquet_schema(&schema, &parquet)?;
    for row_group in parquet.row_groups() {
        for column in row_group.columns() {
            if !matches!(column.compression(), Compression::ZSTD(_)) {
                return Err(CodecError::CorruptMetadata("unexpected compression codec"));
            }
        }
    }

    let metadata = BlockMetadata {
        format_version,
        writer_version: writer_version.to_string(),
        codec: "zstd",
        zstd_level,
        schema_fingerprint: fingerprint,
        promoted_schema,
        promoted_version,
        row_count,
        uncompressed_bytes,
        stats,
    };
    Ok(ParsedBlock {
        bytes: owned,
        parquet,
        metadata,
        schema,
    })
}

fn collect_key_values(raw: Option<&Vec<KeyValue>>) -> Result<BTreeMap<String, String>, CodecError> {
    let Some(entries) = raw else {
        return Err(CodecError::CorruptMetadata("missing key-value metadata"));
    };
    let mut map = BTreeMap::new();
    for entry in entries {
        let value = entry
            .value
            .clone()
            .ok_or(CodecError::CorruptMetadata("missing metadata value"))?;
        if map.insert(entry.key.clone(), value).is_some() {
            return Err(CodecError::CorruptMetadata("duplicate metadata key"));
        }
    }
    Ok(map)
}

fn required_key<'a>(map: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str, CodecError> {
    map.get(key)
        .map(String::as_str)
        .ok_or(CodecError::CorruptMetadata("missing required metadata key"))
}

fn decode_fingerprint(text: &str) -> Result<[u8; 32], CodecError> {
    let bytes =
        hex::decode(text).map_err(|_| CodecError::CorruptMetadata("invalid schema fingerprint"))?;
    let array: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| CodecError::CorruptMetadata("invalid schema fingerprint"))?;
    Ok(array)
}

fn validate_parquet_schema(schema: &Schema, parquet: &ParquetMetaData) -> Result<(), CodecError> {
    let columns = parquet.file_metadata().schema_descr().columns();
    if columns.len() != schema.fields().len() {
        return Err(CodecError::InvalidSchema(
            "parquet schema column count mismatch",
        ));
    }
    for (column, field) in columns.iter().zip(schema.fields().iter()) {
        if column.name() != field.name() {
            return Err(CodecError::InvalidSchema(
                "parquet schema column name mismatch",
            ));
        }
    }
    Ok(())
}

fn validate_stats(
    stats: &BlockStats,
    schema: &Schema,
    promoted: &PromotedSchema,
    parquet: &ParquetMetaData,
    row_count: u64,
) -> Result<(), CodecError> {
    if stats.row_count != row_count {
        return Err(CodecError::CorruptMetadata("stats row count mismatch"));
    }
    let expected_columns: BTreeSet<String> = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    if stats.columns.len() != expected_columns.len()
        || !stats
            .columns
            .keys()
            .all(|key| expected_columns.contains(key))
    {
        return Err(CodecError::CorruptMetadata("stats columns mismatch"));
    }
    let expected_promoted: BTreeSet<String> = promoted
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    if stats.promoted_invalid_counts.len() != expected_promoted.len()
        || !stats
            .promoted_invalid_counts
            .keys()
            .all(|key| expected_promoted.contains(key))
    {
        return Err(CodecError::CorruptMetadata(
            "promoted invalid counts mismatch",
        ));
    }
    if stats.row_groups.len() != parquet.num_row_groups() {
        return Err(CodecError::CorruptMetadata(
            "row group stats count mismatch",
        ));
    }
    let mut null_totals: BTreeMap<String, u64> = expected_columns
        .iter()
        .map(|name| (name.clone(), 0))
        .collect();
    let mut sum_rows: u64 = 0;
    for (index, group) in stats.row_groups.iter().enumerate() {
        let footer_rows = u64::try_from(parquet.row_group(index).num_rows())
            .map_err(|_| CodecError::CorruptMetadata("negative row group rows"))?;
        if group.row_count != footer_rows {
            return Err(CodecError::CorruptMetadata(
                "row group stats row count mismatch",
            ));
        }
        sum_rows = sum_rows
            .checked_add(group.row_count)
            .ok_or(CodecError::CorruptMetadata("row count overflow"))?;
        if group.columns.len() != expected_columns.len()
            || !group
                .columns
                .keys()
                .all(|key| expected_columns.contains(key))
        {
            return Err(CodecError::CorruptMetadata(
                "row group stats columns mismatch",
            ));
        }
        for (name, column) in &group.columns {
            let field = schema
                .field_with_name(name)
                .map_err(|_| CodecError::CorruptMetadata("stats column missing from schema"))?;
            validate_column_stats(column, field, group.row_count)?;
            if let Some(total) = null_totals.get_mut(name) {
                *total = total
                    .checked_add(column.null_count)
                    .ok_or(CodecError::CorruptMetadata("null count overflow"))?;
            }
        }
    }
    if sum_rows != row_count {
        return Err(CodecError::CorruptMetadata("stats row count mismatch"));
    }
    for (name, column) in &stats.columns {
        let field = schema
            .field_with_name(name)
            .map_err(|_| CodecError::CorruptMetadata("stats column missing from schema"))?;
        validate_column_stats(column, field, row_count)?;
        if let Some(total) = null_totals.get(name) {
            if column.null_count != *total {
                return Err(CodecError::CorruptMetadata("block null count mismatch"));
            }
        }
    }
    Ok(())
}

fn validate_column_stats(
    column: &ColumnStats,
    field: &Field,
    row_count: u64,
) -> Result<(), CodecError> {
    if column.null_count > row_count {
        return Err(CodecError::CorruptMetadata("null count exceeds row count"));
    }
    if !field.is_nullable() && column.null_count != 0 {
        return Err(CodecError::CorruptMetadata(
            "null count on non-nullable column",
        ));
    }
    if column.min.is_some() != column.max.is_some() {
        return Err(CodecError::CorruptMetadata("inconsistent column stats"));
    }
    let expects_bounds = column.null_count < row_count;
    if column.min.is_some() != expects_bounds {
        return Err(CodecError::CorruptMetadata(
            "column bounds presence mismatch",
        ));
    }
    let (Some(min_json), Some(max_json)) = (&column.min, &column.max) else {
        return Ok(());
    };
    let min = parse_scalar(min_json, field.data_type())
        .ok_or(CodecError::CorruptMetadata("invalid column statistics"))?;
    let max = parse_scalar(max_json, field.data_type())
        .ok_or(CodecError::CorruptMetadata("invalid column statistics"))?;
    match min.partial_cmp(&max) {
        Some(Ordering::Greater) => {
            Err(CodecError::CorruptMetadata("inverted column stats bounds"))
        }
        Some(_) => Ok(()),
        None => Err(CodecError::CorruptMetadata("invalid column statistics")),
    }
}

struct ResolvedProjection {
    output_schema: SchemaRef,
    mask: ProjectionMask,
    columns: Vec<StreamColumn>,
}

fn resolve_projection(
    schema: &SchemaRef,
    parquet_schema: &parquet::schema::types::SchemaDescriptor,
    projection: &ColumnProjection,
) -> Result<ResolvedProjection, CodecError> {
    match projection {
        ColumnProjection::All => Ok(ResolvedProjection {
            output_schema: schema.clone(),
            mask: ProjectionMask::all(),
            columns: (0..schema.fields().len())
                .map(StreamColumn::Block)
                .collect(),
        }),
        ColumnProjection::Columns(columns) => {
            if columns.is_empty() {
                return Err(CodecError::InvalidOptions(
                    "projection must request at least one column",
                ));
            }
            let mut seen = BTreeSet::new();
            let mut indices = Vec::with_capacity(columns.len());
            for name in columns {
                if !seen.insert(name.as_str()) {
                    return Err(CodecError::InvalidOptions("duplicate projection column"));
                }
                let index = schema
                    .index_of(name)
                    .map_err(|_| CodecError::MissingColumn {
                        column: name.clone(),
                    })?;
                indices.push(index);
            }
            let mut sorted = indices.clone();
            sorted.sort_unstable();
            sorted.dedup();
            let mask = ProjectionMask::roots(parquet_schema, sorted.iter().copied());
            let mut output_columns = Vec::with_capacity(indices.len());
            for index in &indices {
                let position = sorted
                    .iter()
                    .position(|candidate| candidate == index)
                    .ok_or(CodecError::CorruptBlock("projection mapping failed"))?;
                output_columns.push(StreamColumn::Block(position));
            }
            let fields: Vec<Field> = indices
                .iter()
                .map(|index| schema.field(*index).clone())
                .collect();
            Ok(ResolvedProjection {
                output_schema: Arc::new(Schema::new(fields)),
                mask,
                columns: output_columns,
            })
        }
    }
}

fn resolve_evolved_projection(
    block_schema: &SchemaRef,
    parquet_schema: &parquet::schema::types::SchemaDescriptor,
    target: &PromotedSchema,
    projection: &ColumnProjection,
) -> Result<ResolvedProjection, CodecError> {
    for column in &target.columns {
        if let Ok(index) = block_schema.index_of(&column.name) {
            if block_schema.field(index).data_type() != &promoted_arrow_type(column.data_type) {
                return Err(CodecError::InvalidSchema("promoted column type mismatch"));
            }
        }
    }
    match projection {
        ColumnProjection::All => {
            let mut fields = Vec::new();
            let mut columns = Vec::new();
            let mut properties: Option<(Field, usize)> = None;
            for (index, field) in block_schema.fields().iter().enumerate() {
                if field.name() == "properties" {
                    properties = Some((field.as_ref().clone(), index));
                } else if !is_promoted_name(field.name()) {
                    fields.push(field.as_ref().clone());
                    columns.push(StreamColumn::Block(index));
                }
            }
            for column in &target.columns {
                match block_schema.index_of(&column.name) {
                    Ok(index) => {
                        fields.push(block_schema.field(index).clone());
                        columns.push(StreamColumn::Block(index));
                    }
                    Err(_) => {
                        fields.push(Field::new(
                            &column.name,
                            promoted_arrow_type(column.data_type),
                            true,
                        ));
                        columns.push(StreamColumn::Null(column.data_type));
                    }
                }
            }
            if let Some((field, index)) = properties {
                fields.push(field);
                columns.push(StreamColumn::Block(index));
            }
            Ok(ResolvedProjection {
                output_schema: Arc::new(Schema::new(fields)),
                mask: ProjectionMask::all(),
                columns,
            })
        }
        ColumnProjection::Columns(requested) => {
            if requested.is_empty() {
                return Err(CodecError::InvalidOptions(
                    "projection must request at least one column",
                ));
            }
            let mut seen = BTreeSet::new();
            let mut fields = Vec::with_capacity(requested.len());
            let mut requested_columns = Vec::with_capacity(requested.len());
            let mut needed: Vec<usize> = Vec::new();
            for name in requested {
                if !seen.insert(name.as_str()) {
                    return Err(CodecError::InvalidOptions("duplicate projection column"));
                }
                if let Ok(index) = block_schema.index_of(name) {
                    fields.push(block_schema.field(index).clone());
                    requested_columns.push(StreamColumn::Block(index));
                    needed.push(index);
                } else if let Some(column) =
                    target.columns.iter().find(|column| column.name == *name)
                {
                    fields.push(Field::new(
                        name,
                        promoted_arrow_type(column.data_type),
                        true,
                    ));
                    requested_columns.push(StreamColumn::Null(column.data_type));
                } else {
                    return Err(CodecError::MissingColumn {
                        column: name.clone(),
                    });
                }
            }
            needed.sort_unstable();
            needed.dedup();
            let mask = if needed.is_empty() {
                ProjectionMask::roots(parquet_schema, [0])
            } else {
                ProjectionMask::roots(parquet_schema, needed.iter().copied())
            };
            let mut columns = Vec::with_capacity(requested_columns.len());
            for column in requested_columns {
                match column {
                    StreamColumn::Block(index) => {
                        let position = needed
                            .iter()
                            .position(|candidate| *candidate == index)
                            .ok_or(CodecError::CorruptBlock("projection mapping failed"))?;
                        columns.push(StreamColumn::Block(position));
                    }
                    StreamColumn::Null(data_type) => columns.push(StreamColumn::Null(data_type)),
                }
            }
            Ok(ResolvedProjection {
                output_schema: Arc::new(Schema::new(fields)),
                mask,
                columns,
            })
        }
    }
}

fn parse_predicate_bound(
    value: &Option<Value>,
    data_type: &DataType,
) -> Result<Option<Scalar>, CodecError> {
    match value {
        Some(value) => parse_scalar(value, data_type)
            .map(Some)
            .ok_or(CodecError::InvalidOptions("predicate value type mismatch")),
        None => Ok(None),
    }
}

fn validate_predicate_bounds(
    predicate: &BlockPredicate,
    data_type: &DataType,
) -> Result<(Option<Scalar>, Option<Scalar>), CodecError> {
    let min_scalar = parse_predicate_bound(&predicate.min, data_type)?;
    let max_scalar = parse_predicate_bound(&predicate.max, data_type)?;
    if let (Some(lower), Some(upper)) = (&min_scalar, &max_scalar) {
        if matches!(lower.partial_cmp(upper), Some(Ordering::Greater)) {
            return Err(CodecError::InvalidOptions("predicate min exceeds max"));
        }
    }
    Ok((min_scalar, max_scalar))
}

fn select_row_groups_evolved(
    predicate: Option<&BlockPredicate>,
    metadata: &BlockMetadata,
    block_schema: &Schema,
    target: &PromotedSchema,
) -> Result<Vec<usize>, CodecError> {
    let total = metadata.stats.row_groups.len();
    let Some(predicate) = predicate else {
        return Ok((0..total).collect());
    };
    if block_schema.field_with_name(&predicate.column).is_ok() {
        return select_row_groups(Some(predicate), metadata, block_schema);
    }
    let Some(column) = target
        .columns
        .iter()
        .find(|column| column.name == predicate.column)
    else {
        return Err(CodecError::MissingColumn {
            column: predicate.column.clone(),
        });
    };
    let data_type = promoted_arrow_type(column.data_type);
    let (min_scalar, max_scalar) = validate_predicate_bounds(predicate, &data_type)?;
    if min_scalar.is_none() && max_scalar.is_none() {
        return Ok((0..total).collect());
    }
    // A synthesized promoted column is all-null in this block, so no row group matches.
    Ok(Vec::new())
}

fn select_row_groups(
    predicate: Option<&BlockPredicate>,
    metadata: &BlockMetadata,
    schema: &Schema,
) -> Result<Vec<usize>, CodecError> {
    let total = metadata.stats.row_groups.len();
    let Some(predicate) = predicate else {
        return Ok((0..total).collect());
    };
    let field =
        schema
            .field_with_name(&predicate.column)
            .map_err(|_| CodecError::MissingColumn {
                column: predicate.column.clone(),
            })?;
    let (min_scalar, max_scalar) = validate_predicate_bounds(predicate, field.data_type())?;
    if min_scalar.is_none() && max_scalar.is_none() {
        return Ok((0..total).collect());
    }
    let mut selected = Vec::new();
    for (index, group) in metadata.stats.row_groups.iter().enumerate() {
        let Some(column) = group.columns.get(&predicate.column) else {
            return Err(CodecError::CorruptMetadata(
                "missing stats for predicate column",
            ));
        };
        let (Some(min_json), Some(max_json)) = (&column.min, &column.max) else {
            continue;
        };
        let group_min = parse_scalar(min_json, field.data_type())
            .ok_or(CodecError::CorruptMetadata("invalid column statistics"))?;
        let group_max = parse_scalar(max_json, field.data_type())
            .ok_or(CodecError::CorruptMetadata("invalid column statistics"))?;
        if let Some(lower) = &min_scalar {
            if matches!(group_max.partial_cmp(lower), Some(Ordering::Less)) {
                continue;
            }
        }
        if let Some(upper) = &max_scalar {
            if matches!(group_min.partial_cmp(upper), Some(Ordering::Greater)) {
                continue;
            }
        }
        selected.push(index);
    }
    Ok(selected)
}

fn parse_scalar(value: &Value, data_type: &DataType) -> Option<Scalar> {
    match data_type {
        DataType::FixedSizeBinary(_) => value
            .as_str()
            .map(|text| Scalar::Text(text.to_ascii_lowercase())),
        DataType::Utf8 | DataType::LargeUtf8 => {
            value.as_str().map(|text| Scalar::Text(text.to_string()))
        }
        DataType::Dictionary(_, value_type) => match value_type.as_ref() {
            DataType::Utf8 | DataType::LargeUtf8 => {
                value.as_str().map(|text| Scalar::Text(text.to_string()))
            }
            _ => None,
        },
        DataType::Boolean => value.as_bool().map(Scalar::Bool),
        DataType::Int64 | DataType::UInt16 | DataType::UInt64 | DataType::Timestamp(_, _) => {
            value.as_i64().map(Scalar::Int)
        }
        DataType::Float64 => value
            .as_f64()
            .filter(|number| number.is_finite())
            .map(Scalar::Float),
        _ => None,
    }
}

fn map_read_error(error: ArrowError) -> CodecError {
    let message = error.to_string().to_ascii_lowercase();
    if message.contains("checksum") || message.contains("crc") {
        CodecError::ChecksumMismatch
    } else {
        CodecError::CorruptBlock("failed to decode parquet pages")
    }
}

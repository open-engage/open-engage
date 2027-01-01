//! Canonical event encoding and format codecs (ADR-002, ADR-016).
//!
//! Pure byte-level formats layered on `open-engage-domain`; no I/O, database or
//! HTTP dependencies.

pub mod block_codec;
pub mod block_rows;
pub mod event_codec;
pub mod promoted;

pub use block_codec::{
    BlockCodec, BlockCodecV1, BlockMetadata, BlockPredicate, BlockReadOptions, BlockStats,
    BlockStream, BlockWriteOptions, BlockWriteResult, CancellationToken, ColumnProjection,
    ColumnStats, PromotedColumn, PromotedSchema, PromotedType, RowGroupStats,
    BLOCK_FORMAT_VERSION_V1, MAX_BLOCK_BYTES,
};
pub use block_rows::{
    decode_block_batch, DecodedBlockRow, ProjectedBlockKey, ProjectedBlockRows,
};
pub use event_codec::{
    CodecError, EncodedEvent, EventCodec, EventCodecV1, EventFormatVersion, EVENT_V1_HEADER_LEN,
    EVENT_V1_MAGIC, MAX_ENCODED_EVENT_BYTES,
};
pub use promoted::{
    resolve_promoted_schema, validate_promoted_column_name, validate_promoted_event_type,
    PromotedDefError, PromotedPropertyDef, MAX_PROMOTED_COLUMNS, MAX_PROMOTED_COLUMN_NAME_LEN,
    MAX_PROMOTED_EVENT_TYPE_LEN, MAX_PROMOTED_PATH_CHARS, MAX_PROMOTED_PATH_DEPTH,
    MAX_PROMOTED_PATH_SEGMENT_CHARS, MAX_PROMOTED_POSITION, MAX_PROMOTED_VERSION,
    PROMOTED_EVENT_TYPE_ANY,
};

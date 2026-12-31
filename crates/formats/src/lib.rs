//! Canonical event encoding and format codecs (ADR-002, ADR-016).
//!
//! Pure byte-level formats layered on `open-engage-domain`; no I/O, database or
//! HTTP dependencies.

pub mod block_codec;
pub mod event_codec;

pub use block_codec::{
    BlockCodec, BlockCodecV1, BlockMetadata, BlockPredicate, BlockReadOptions, BlockStats,
    BlockStream, BlockWriteOptions, BlockWriteResult, CancellationToken, ColumnProjection,
    ColumnStats, PromotedColumn, PromotedSchema, PromotedType, RowGroupStats,
    BLOCK_FORMAT_VERSION_V1, MAX_BLOCK_BYTES,
};
pub use event_codec::{
    CodecError, EncodedEvent, EventCodec, EventCodecV1, EventFormatVersion, EVENT_V1_HEADER_LEN,
    EVENT_V1_MAGIC, MAX_ENCODED_EVENT_BYTES,
};

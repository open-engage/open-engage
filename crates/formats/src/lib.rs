//! Canonical event encoding and format codecs (ADR-002, ADR-016).
//!
//! Pure byte-level formats layered on `open-engage-domain`; no I/O, database or
//! HTTP dependencies.

pub mod event_codec;

pub use event_codec::{
    CodecError, EncodedEvent, EventCodec, EventCodecV1, EventFormatVersion, EVENT_V1_HEADER_LEN,
    EVENT_V1_MAGIC, MAX_ENCODED_EVENT_BYTES,
};

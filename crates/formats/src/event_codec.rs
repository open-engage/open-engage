//! Canonical event envelope v1 encoding (FMT-001, ADR-002).
//!
//! Wire layout (big-endian):
//! `magic "OEEV"` (4) | `format_version` u16 (2) | `payload_len` u32 (4) |
//! `SHA-256(payload)` (32) | payload (canonical JSON envelope with raw
//! canonical `properties` bytes). Total encoded size is capped at 64 KiB.

use std::io::{self, Write};

use chrono::{DateTime, Utc};
use open_engage_domain::{
    parse_strict_json, CanonicalError, CanonicalJson, EventEnvelope, EventId, EventSource,
    EventType, IngestSeq, MessageId, SubjectRef,
};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub const EVENT_V1_MAGIC: [u8; 4] = *b"OEEV";
/// Magic (4) + version (2) + payload length (4) + checksum (32).
pub const EVENT_V1_HEADER_LEN: usize = 42;
/// Maximum encoded event size in bytes (spec §8 full-record memory bound).
pub const MAX_ENCODED_EVENT_BYTES: usize = 64 * 1024;
const MAX_EVENT_PAYLOAD_BYTES: usize = MAX_ENCODED_EVENT_BYTES - EVENT_V1_HEADER_LEN;

const KNOWN_FIELDS: [&str; 11] = [
    "event_id",
    "occurred_at",
    "received_at",
    "event_type",
    "subject",
    "message_id",
    "schema_version",
    "format_version",
    "properties",
    "source",
    "ingest_seq",
];

/// Version of the canonical event envelope encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u16)]
pub enum EventFormatVersion {
    #[default]
    V1 = 1,
}

impl EventFormatVersion {
    pub const CURRENT: Self = Self::V1;

    pub const fn as_u16(self) -> u16 {
        self as u16
    }

    /// Dispatch a wire format version, rejecting unknown future versions.
    pub fn from_wire(value: u16) -> Result<Self, CodecError> {
        match value {
            1 => Ok(Self::V1),
            other => Err(CodecError::UnsupportedFormatVersion { found: other }),
        }
    }
}

/// Typed codec error; details avoid payload content (PII-safe).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    #[error("unsupported event format version {found}")]
    UnsupportedFormatVersion { found: u16 },
    #[error("corrupt event encoding: {0}")]
    CorruptEncoding(&'static str),
    #[error("event checksum mismatch")]
    ChecksumMismatch,
    #[error("encoded event exceeds maximum of {max} bytes")]
    TooLarge { max: usize },
    #[error("invalid event envelope ({code}): {detail}")]
    InvalidEnvelope { code: &'static str, detail: String },
    #[error("corrupt block metadata: {0}")]
    CorruptMetadata(&'static str),
    #[error("invalid schema: {0}")]
    InvalidSchema(&'static str),
    #[error("corrupt block data: {0}")]
    CorruptBlock(&'static str),
    #[error("missing column `{column}`")]
    MissingColumn { column: String },
    #[error("invalid codec options: {0}")]
    InvalidOptions(&'static str),
    #[error("block exceeds memory limit of {limit} bytes")]
    MemoryLimitExceeded { limit: usize },
    #[error("block exceeds row limit of {max} rows")]
    RowLimitExceeded { max: usize },
    #[error("operation cancelled")]
    Cancelled,
    #[error("block contains no events")]
    EmptyBlock,
    #[error("invalid event ({code}): {detail}")]
    InvalidEvent { code: &'static str, detail: String },
    #[error("block encoding failed")]
    EncodeFailed,
}

impl CodecError {
    /// Stable problem-detail code for HTTP/error mapping.
    pub fn code(&self) -> &'static str {
        match self {
            CodecError::UnsupportedFormatVersion { .. } => "unsupported_format_version",
            CodecError::CorruptEncoding(_) => "validation_failed",
            CodecError::ChecksumMismatch => "checksum_mismatch",
            CodecError::TooLarge { .. } => "payload_too_large",
            CodecError::InvalidEnvelope { code, .. } | CodecError::InvalidEvent { code, .. } => {
                code
            }
            CodecError::CorruptMetadata(_) => "corrupt_metadata",
            CodecError::InvalidSchema(_) => "invalid_schema",
            CodecError::CorruptBlock(_) => "corrupt_block",
            CodecError::MissingColumn { .. } => "missing_column",
            CodecError::InvalidOptions(_) => "invalid_options",
            CodecError::MemoryLimitExceeded { .. } => "memory_limit_exceeded",
            CodecError::RowLimitExceeded { .. } => "row_limit_exceeded",
            CodecError::Cancelled => "cancelled",
            CodecError::EmptyBlock => "empty_block",
            CodecError::EncodeFailed => "encode_failed",
        }
    }
}

/// Validated encoded event bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EncodedEvent {
    format_version: EventFormatVersion,
    bytes: Vec<u8>,
}

impl EncodedEvent {
    pub fn format_version(&self) -> EventFormatVersion {
        self.format_version
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl AsRef<[u8]> for EncodedEvent {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Canonical event envelope codec boundary (ADR-016).
pub trait EventCodec {
    fn format_version(&self) -> EventFormatVersion;
    fn encode(&self, env: &EventEnvelope) -> Result<EncodedEvent, CodecError>;
    fn decode(&self, bytes: &[u8]) -> Result<EventEnvelope, CodecError>;
}

/// Canonical envelope v1 encoder/decoder.
#[derive(Debug, Clone, Copy, Default)]
pub struct EventCodecV1;

impl EventCodec for EventCodecV1 {
    fn format_version(&self) -> EventFormatVersion {
        EventFormatVersion::V1
    }

    fn encode(&self, env: &EventEnvelope) -> Result<EncodedEvent, CodecError> {
        let version = EventFormatVersion::from_wire(env.format_version)?;
        let properties =
            CanonicalJson::parse_json(env.properties.as_str()).map_err(invalid_properties_error)?;
        if properties != env.properties {
            return Err(CodecError::InvalidEnvelope {
                code: "validation_failed",
                detail: "non-canonical properties encoding".to_string(),
            });
        }
        let mut writer = LimitedPayloadWriter::new(MAX_EVENT_PAYLOAD_BYTES);
        if serde_json::to_writer(&mut writer, env).is_err() {
            if writer.exceeded {
                return Err(CodecError::TooLarge {
                    max: MAX_ENCODED_EVENT_BYTES,
                });
            }
            return Err(CodecError::InvalidEnvelope {
                code: "validation_failed",
                detail: "envelope cannot be encoded".to_string(),
            });
        }
        let payload = writer.into_bytes();
        let total = EVENT_V1_HEADER_LEN + payload.len();
        let mut bytes = Vec::with_capacity(total);
        bytes.extend_from_slice(&EVENT_V1_MAGIC);
        bytes.extend_from_slice(&version.as_u16().to_be_bytes());
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&Sha256::digest(&payload));
        bytes.extend_from_slice(&payload);
        Ok(EncodedEvent {
            format_version: version,
            bytes,
        })
    }

    fn decode(&self, bytes: &[u8]) -> Result<EventEnvelope, CodecError> {
        if bytes.len() > MAX_ENCODED_EVENT_BYTES {
            return Err(CodecError::TooLarge {
                max: MAX_ENCODED_EVENT_BYTES,
            });
        }
        if bytes.len() < EVENT_V1_HEADER_LEN {
            return Err(CodecError::CorruptEncoding("truncated event header"));
        }
        if bytes[..4] != EVENT_V1_MAGIC {
            return Err(CodecError::CorruptEncoding("invalid event magic"));
        }
        let version = EventFormatVersion::from_wire(u16::from_be_bytes([bytes[4], bytes[5]]))?;
        let payload_len = u32::from_be_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
        if payload_len > MAX_EVENT_PAYLOAD_BYTES {
            return Err(CodecError::TooLarge {
                max: MAX_ENCODED_EVENT_BYTES,
            });
        }
        let total = EVENT_V1_HEADER_LEN + payload_len;
        if total != bytes.len() {
            return Err(CodecError::CorruptEncoding(if total > bytes.len() {
                "truncated event payload"
            } else {
                "trailing bytes after event payload"
            }));
        }
        let payload = &bytes[EVENT_V1_HEADER_LEN..];
        if Sha256::digest(payload).as_slice() != &bytes[10..EVENT_V1_HEADER_LEN] {
            return Err(CodecError::ChecksumMismatch);
        }
        match version {
            EventFormatVersion::V1 => decode_v1_payload(payload),
        }
    }
}

struct LimitedPayloadWriter {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl LimitedPayloadWriter {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            exceeded: false,
        }
    }

    fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for LimitedPayloadWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.bytes.len().saturating_add(buf.len()) > self.limit {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "event payload exceeds size limit",
            ));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn invalid_properties_error(error: CanonicalError) -> CodecError {
    CodecError::InvalidEnvelope {
        code: error.code(),
        detail: error.to_string(),
    }
}

fn invalid_field(field: &str) -> CodecError {
    CodecError::InvalidEnvelope {
        code: "validation_failed",
        detail: format!("invalid field `{field}`"),
    }
}

fn missing_field(field: &str) -> CodecError {
    CodecError::InvalidEnvelope {
        code: "validation_failed",
        detail: format!("missing field `{field}`"),
    }
}

fn field_value<'a>(map: &'a Map<String, Value>, field: &str) -> Result<&'a Value, CodecError> {
    map.get(field).ok_or_else(|| missing_field(field))
}

fn decode_field<T: DeserializeOwned>(
    map: &Map<String, Value>,
    field: &str,
) -> Result<T, CodecError> {
    serde_json::from_value(field_value(map, field)?.clone()).map_err(|_| invalid_field(field))
}

fn decode_optional_field<T: DeserializeOwned>(
    map: &Map<String, Value>,
    field: &str,
) -> Result<Option<T>, CodecError> {
    match map.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|_| invalid_field(field)),
    }
}

fn decode_timestamp(map: &Map<String, Value>, field: &str) -> Result<DateTime<Utc>, CodecError> {
    serde_json::from_value(field_value(map, field)?.clone()).map_err(|_| {
        CodecError::InvalidEnvelope {
            code: "invalid_timestamp",
            detail: format!("invalid field `{field}`"),
        }
    })
}

fn decode_v1_payload(payload: &[u8]) -> Result<EventEnvelope, CodecError> {
    let value = parse_strict_json(payload).map_err(|error| match error {
        CanonicalError::DuplicateKey => CodecError::InvalidEnvelope {
            code: "duplicate_key",
            detail: "duplicate key in envelope JSON".to_string(),
        },
        other => CodecError::InvalidEnvelope {
            code: other.code(),
            detail: other.to_string(),
        },
    })?;
    let Some(map) = value.as_object() else {
        return Err(CodecError::InvalidEnvelope {
            code: "validation_failed",
            detail: "envelope must be a JSON object".to_string(),
        });
    };

    let raw_version: u16 = serde_json::from_value(field_value(map, "format_version")?.clone())
        .map_err(|_| invalid_field("format_version"))?;
    let format_version = EventFormatVersion::from_wire(raw_version)?;

    for key in map.keys() {
        if !KNOWN_FIELDS.contains(&key.as_str()) {
            return Err(CodecError::InvalidEnvelope {
                code: "validation_failed",
                detail: "unknown envelope field".to_string(),
            });
        }
    }

    let properties = CanonicalJson::from_properties(field_value(map, "properties")?)
        .map_err(invalid_properties_error)?;

    let env = EventEnvelope {
        event_id: decode_field::<EventId>(map, "event_id")?,
        occurred_at: decode_timestamp(map, "occurred_at")?,
        received_at: decode_timestamp(map, "received_at")?,
        event_type: decode_field::<EventType>(map, "event_type")?,
        subject: decode_field::<SubjectRef>(map, "subject")?,
        message_id: decode_optional_field::<MessageId>(map, "message_id")?,
        schema_version: decode_field::<u16>(map, "schema_version")?,
        format_version: format_version.as_u16(),
        properties,
        source: decode_field::<EventSource>(map, "source")?,
        ingest_seq: decode_optional_field::<IngestSeq>(map, "ingest_seq")?,
    };

    let canonical = serde_json::to_vec(&env).map_err(|_| CodecError::InvalidEnvelope {
        code: "validation_failed",
        detail: "envelope cannot be re-encoded".to_string(),
    })?;
    if canonical != payload {
        return Err(CodecError::InvalidEnvelope {
            code: "validation_failed",
            detail: "non-canonical envelope encoding".to_string(),
        });
    }
    Ok(env)
}

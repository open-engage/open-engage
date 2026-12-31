//! Canonical event envelope v1 contracts (ADR-002), pure domain types.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::canonical::CanonicalJson;
use crate::validated_str::validated_string_newtype;
use crate::DomainError;

/// Schema version of an event type's `properties` (0 = permissive).
pub type SchemaVersion = u16;

/// Envelope format version for v1.
pub const EVENT_FORMAT_VERSION_V1: u16 = 1;

fn is_event_type(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && value.chars().enumerate().all(|(index, ch)| {
            if index == 0 {
                ch.is_ascii_lowercase()
            } else {
                ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_'
            }
        })
}

fn is_customer_id(value: &str) -> bool {
    let count = value.chars().count();
    (1..=128).contains(&count) && !value.chars().any(char::is_whitespace)
}

fn is_message_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128
}

validated_string_newtype!(CustomerId, "customer id", is_customer_id);
validated_string_newtype!(EventType, "event type", is_event_type);
validated_string_newtype!(MessageId, "message id", is_message_id);

/// Server-assigned monotonic ingest sequence (lineage/ordering).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IngestSeq(pub i64);

/// Time-ordered event identifier (UUIDv7 generated; UUIDv4 accepted on parse).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EventId(Uuid);

impl EventId {
    /// Generate a new UUIDv7 event id.
    pub fn new_v7() -> Self {
        Self(Uuid::now_v7())
    }

    /// Parse a canonical hyphenated UUID (either case; normalized lowercase).
    pub fn try_new(value: &str) -> Result<Self, DomainError> {
        if !is_hyphenated_uuid_shape(value) {
            return Err(DomainError::Validation("invalid event id".to_string()));
        }
        let normalized = value.to_ascii_lowercase();
        let uuid = Uuid::parse_str(&normalized)
            .map_err(|_| DomainError::Validation("invalid event id".to_string()))?;
        Ok(Self(uuid))
    }

    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

fn is_hyphenated_uuid_shape(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if *byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.hyphenated().to_string())
    }
}

impl FromStr for EventId {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl From<EventId> for String {
    fn from(value: EventId) -> Self {
        value.0.hyphenated().to_string()
    }
}

impl TryFrom<String> for EventId {
    type Error = DomainError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(&value)
    }
}

impl Serialize for EventId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0.hyphenated().to_string())
    }
}

impl<'de> Deserialize<'de> for EventId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::try_new(&value).map_err(serde::de::Error::custom)
    }
}

/// Closed event source enum stored as lowercase text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EventSource {
    Http,
    Batch,
    Sdk,
    Import,
    Internal,
}

/// Canonical subject references. `customer_id` is internal and server-owned.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubjectRef {
    #[serde(default)]
    pub customer_id: Option<CustomerId>,
    #[serde(default)]
    pub external_id: Option<String>,
    #[serde(default)]
    pub anonymous_id: Option<String>,
}

/// Producer-supplied subject references (cannot set `customer_id`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSubject {
    #[serde(default)]
    pub external_id: Option<String>,
    #[serde(default)]
    pub anonymous_id: Option<String>,
}

/// Canonical event envelope v1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventEnvelope {
    pub event_id: EventId,
    pub occurred_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub event_type: EventType,
    pub subject: SubjectRef,
    #[serde(default)]
    pub message_id: Option<MessageId>,
    pub schema_version: SchemaVersion,
    #[serde(deserialize_with = "deserialize_format_version")]
    pub format_version: u16,
    pub properties: CanonicalJson,
    pub source: EventSource,
    #[serde(default)]
    pub ingest_seq: Option<IngestSeq>,
}

fn deserialize_format_version<'de, D>(deserializer: D) -> Result<u16, D::Error>
where
    D: Deserializer<'de>,
{
    let version = u16::deserialize(deserializer)?;
    if version != EVENT_FORMAT_VERSION_V1 {
        return Err(serde::de::Error::custom(format!(
            "unsupported format version: {version}"
        )));
    }
    Ok(version)
}

/// Producer-supplied event fields. Server-owned fields are rejected at decode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventDraft {
    #[serde(default)]
    pub event_id: Option<EventId>,
    pub occurred_at: DateTime<Utc>,
    pub event_type: EventType,
    pub subject: ProducerSubject,
    #[serde(default)]
    pub message_id: Option<MessageId>,
    #[serde(default)]
    pub schema_version: SchemaVersion,
    pub properties: CanonicalJson,
    pub source: EventSource,
}

/// Server-owned fields assigned at acceptance; never accepted from producers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerFields {
    pub received_at: DateTime<Utc>,
    pub ingest_seq: Option<IngestSeq>,
    pub customer_id: Option<CustomerId>,
}

impl EventDraft {
    /// Accept the draft, assigning server-owned fields into the canonical envelope v1.
    pub fn accept(self, server: ServerFields) -> EventEnvelope {
        EventEnvelope {
            event_id: self.event_id.unwrap_or_else(EventId::new_v7),
            occurred_at: self.occurred_at,
            received_at: server.received_at,
            event_type: self.event_type,
            subject: SubjectRef {
                customer_id: server.customer_id,
                external_id: self.subject.external_id,
                anonymous_id: self.subject.anonymous_id,
            },
            message_id: self.message_id,
            schema_version: self.schema_version,
            format_version: EVENT_FORMAT_VERSION_V1,
            properties: self.properties,
            source: self.source,
            ingest_seq: server.ingest_seq,
        }
    }
}

/// Canonical content hash v1: SHA-256 over `v1|` + canonical `properties` bytes.
pub fn content_hash(env: &EventEnvelope) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"v1|");
    hasher.update(env.properties.as_bytes());
    hasher.finalize().into()
}

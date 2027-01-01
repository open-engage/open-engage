//! SRCH-002/SRCH-003 embedded immutable full-text search segments.
//!
//! Segments are self-contained deterministic byte bundles (magic `OESR1`)
//! built from configured fields only and persisted in PostgreSQL BYTEA by
//! `open-engage-storage`. The segment container/builder/query boundary is
//! intentionally isolated so the Tantivy-backed builder selected by EXP-005
//! can replace the encoding without changing storage manifest or API types.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const SEGMENT_MAGIC: &[u8; 5] = b"OESR1";
pub const SEGMENT_FORMAT_VERSION: u32 = 1;
pub const MAX_QUERY_TERMS: usize = 32;
pub const MAX_QUERY_LIMIT: usize = 1_000;
pub const MAX_SEGMENT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SearchError {
    #[error("invalid search input ({code}): {detail}")]
    InvalidInput { code: &'static str, detail: String },
    #[error("unsupported field ({field})")]
    UnsupportedField { field: String },
    #[error("search segment corrupt ({code}): {detail}")]
    Corrupt { code: &'static str, detail: String },
    #[error("search resource exhausted: {detail}")]
    ResourceExhausted { detail: String },
    #[error("search conflict ({code}): {detail}")]
    Conflict { code: &'static str, detail: String },
    #[error("search not found: {detail}")]
    NotFound { detail: String },
}

impl SearchError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidInput { code, .. }
            | Self::Corrupt { code, .. }
            | Self::Conflict { code, .. } => code,
            Self::UnsupportedField { .. } => "search.unsupported_field",
            Self::ResourceExhausted { .. } => "search.resource_exhausted",
            Self::NotFound { .. } => "search.not_found",
        }
    }

    fn invalid(code: &'static str, detail: impl Into<String>) -> Self {
        Self::InvalidInput {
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Profile,
    Event,
}

impl EntityKind {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "profile" => Some(Self::Profile),
            "event" => Some(Self::Event),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Profile => "profile",
            Self::Event => "event",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldSource {
    Column,
    Attribute,
    Property,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    Text,
    Keyword,
    I64,
    F64,
    Bool,
    Datetime,
}

impl FieldType {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "text" => Some(Self::Text),
            "keyword" => Some(Self::Keyword),
            "i64" => Some(Self::I64),
            "f64" => Some(Self::F64),
            "bool" => Some(Self::Bool),
            "datetime" => Some(Self::Datetime),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Keyword => "keyword",
            Self::I64 => "i64",
            Self::F64 => "f64",
            Self::Bool => "bool",
            Self::Datetime => "datetime",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldConfig {
    pub field_name: String,
    pub field_source: FieldSource,
    pub field_type: FieldType,
    pub tokenizer: String,
    pub indexed: bool,
    pub stored: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchSchema {
    pub entity: EntityKind,
    pub config_version: i32,
    pub fields: Vec<FieldConfig>,
}

impl SearchSchema {
    /// Validate configured field names/limits; only explicitly configured
    /// fields are indexed.
    pub fn validate(&self) -> Result<(), SearchError> {
        if self.config_version < 1 {
            return Err(SearchError::invalid(
                "search.invalid_config",
                "config_version must be >= 1",
            ));
        }
        if self.fields.len() > 128 {
            return Err(SearchError::invalid(
                "search.invalid_config",
                "too many configured fields (max 128)",
            ));
        }
        let mut seen = BTreeSet::new();
        for field in &self.fields {
            if field.field_name.is_empty()
                || field.field_name.len() > 128
                || field.field_name.contains('\0')
            {
                return Err(SearchError::invalid(
                    "search.invalid_config",
                    "field_name must be 1..=128 nonblank characters",
                ));
            }
            if !seen.insert(field.field_name.as_str()) {
                return Err(SearchError::invalid(
                    "search.invalid_config",
                    format!("duplicate configured field {}", field.field_name),
                ));
            }
            if !matches!(
                field.tokenizer.as_str(),
                "default" | "raw" | "whitespace" | "en_stem"
            ) {
                return Err(SearchError::invalid(
                    "search.invalid_config",
                    "unknown tokenizer",
                ));
            }
        }
        Ok(())
    }

    pub fn field(&self, name: &str) -> Option<&FieldConfig> {
        self.fields
            .iter()
            .find(|field| field.indexed && field.field_name == name)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchDocument {
    pub doc_id: String,
    pub occurred_at: Option<DateTime<Utc>>,
    pub fields: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredDoc {
    pub doc_id: String,
    pub occurred_at: Option<DateTime<Utc>>,
    pub fields: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct SegmentFile {
    format_version: u32,
    schema: SearchSchema,
    docs: Vec<StoredDoc>,
    /// field -> term -> sorted document ordinals.
    postings: BTreeMap<String, BTreeMap<String, Vec<u32>>>,
    min_occurred_at: Option<DateTime<Utc>>,
    max_occurred_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BuiltSegment {
    pub bytes: Vec<u8>,
    pub checksum: Vec<u8>,
    pub doc_count: i64,
    pub schema_version: i32,
    pub min_occurred_at: Option<DateTime<Utc>>,
    pub max_occurred_at: Option<DateTime<Utc>>,
}

impl BuiltSegment {
    pub fn verify(&self) -> Result<(), SearchError> {
        let digest = Sha256::digest(&self.bytes);
        if digest.as_slice() != self.checksum.as_slice() {
            return Err(SearchError::corrupt(
                "search.checksum_mismatch",
                "segment bytes do not match checksum",
            ));
        }
        Ok(())
    }
}

fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(|token| token.to_lowercase())
        .collect()
}

fn value_text(value: &Value, field_type: FieldType) -> Option<String> {
    match value {
        Value::String(s) => {
            if field_type == FieldType::Text {
                Some(s.clone())
            } else {
                Some(s.trim().to_lowercase())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Array(items) => {
            let parts: Vec<String> = items
                .iter()
                .filter_map(|item| value_text(item, field_type))
                .collect();
            (!parts.is_empty()).then(|| parts.join(" "))
        }
        _ => None,
    }
}

pub struct SearchIndex;

impl SearchIndex {
    /// Build a deterministic immutable segment from documents using configured
    /// fields only. Documents are deduplicated by `doc_id` keeping the latest
    /// `occurred_at` (ties: last input wins) so rebuilds are idempotent.
    pub fn build(schema: &SearchSchema, docs: &[SearchDocument]) -> Result<BuiltSegment, SearchError> {
        schema.validate()?;
        let mut by_id: BTreeMap<String, &SearchDocument> = BTreeMap::new();
        for doc in docs {
            if doc.doc_id.trim().is_empty() || doc.doc_id.len() > 255 {
                return Err(SearchError::invalid(
                    "search.invalid_document",
                    "doc_id must be 1..=255 characters",
                ));
            }
            match by_id.get(&doc.doc_id) {
                Some(existing)
                    if existing.occurred_at.unwrap_or(DateTime::<Utc>::MIN_UTC)
                        > doc.occurred_at.unwrap_or(DateTime::<Utc>::MIN_UTC) => {}
                _ => {
                    by_id.insert(doc.doc_id.clone(), doc);
                }
            }
        }
        let mut stored_docs = Vec::with_capacity(by_id.len());
        let mut postings: BTreeMap<String, BTreeMap<String, Vec<u32>>> = BTreeMap::new();
        let mut min_ts: Option<DateTime<Utc>> = None;
        let mut max_ts: Option<DateTime<Utc>> = None;
        for (ordinal, (doc_id, doc)) in by_id.into_iter().enumerate() {
            let mut fields = BTreeMap::new();
            for config in schema.fields.iter().filter(|f| f.indexed) {
                let Some(value) = doc.fields.get(&config.field_name) else {
                    continue;
                };
                let Some(text) = value_text(value, config.field_type) else {
                    continue;
                };
                let terms: Vec<String> = if config.field_type == FieldType::Text {
                    tokenize(&text)
                } else {
                    vec![text.to_lowercase()]
                };
                if terms.is_empty() {
                    continue;
                }
                let field_postings = postings.entry(config.field_name.clone()).or_default();
                for term in terms {
                    let list = field_postings.entry(term).or_default();
                    let ordinal = ordinal as u32;
                    if list.last().copied() != Some(ordinal) {
                        list.push(ordinal);
                    }
                }
                fields.insert(config.field_name.clone(), text);
            }
            if let Some(ts) = doc.occurred_at {
                min_ts = Some(min_ts.map_or(ts, |current| current.min(ts)));
                max_ts = Some(max_ts.map_or(ts, |current| current.max(ts)));
            }
            stored_docs.push(StoredDoc {
                doc_id,
                occurred_at: doc.occurred_at,
                fields,
            });
        }
        let file = SegmentFile {
            format_version: SEGMENT_FORMAT_VERSION,
            schema: schema.clone(),
            docs: stored_docs,
            postings,
            min_occurred_at: min_ts,
            max_occurred_at: max_ts,
        };
        let payload = serde_json::to_vec(&file).map_err(|e| {
            SearchError::invalid("search.invalid_segment", format!("serialize failed: {e}"))
        })?;
        if payload.len() > MAX_SEGMENT_BYTES {
            return Err(SearchError::ResourceExhausted {
                detail: format!("segment size {} exceeds {MAX_SEGMENT_BYTES}", payload.len()),
            });
        }
        let mut bytes = Vec::with_capacity(SEGMENT_MAGIC.len() + payload.len());
        bytes.extend_from_slice(SEGMENT_MAGIC);
        bytes.extend_from_slice(&payload);
        let checksum = Sha256::digest(&bytes).to_vec();
        Ok(BuiltSegment {
            bytes,
            checksum,
            doc_count: file.docs.len() as i64,
            schema_version: schema.config_version,
            min_occurred_at: min_ts,
            max_occurred_at: max_ts,
        })
    }
    /// Merge documents from multiple visible segments into one deterministic
    /// segment (same doc_id keeps latest occurred_at). Pure function of inputs.
    pub fn merge_documents(
        schema: &SearchSchema,
        segments: &[&LoadedSegment],
    ) -> Result<BuiltSegment, SearchError> {
        let mut docs = Vec::new();
        for segment in segments {
            docs.extend(segment.documents());
        }
        Self::build(schema, &docs)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchFilter {
    pub field: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchQuery {
    pub text: Option<String>,
    pub fields: Option<Vec<String>>,
    pub filters: Vec<SearchFilter>,
    pub time_range: Option<(DateTime<Utc>, DateTime<Utc>)>,
    pub limit: usize,
    pub cursor: Option<String>,
}

impl Default for SearchQuery {
    fn default() -> Self {
        Self {
            text: None,
            fields: None,
            filters: Vec::new(),
            time_range: None,
            limit: 20,
            cursor: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchHit {
    pub doc_id: String,
    pub occurred_at: Option<DateTime<Utc>>,
    pub score: Option<f32>,
    pub matched_fields: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchResponse {
    pub hits: Vec<SearchHit>,
    pub next_cursor: Option<String>,
    pub total: Option<u64>,
    pub indexed_through: Option<DateTime<Utc>>,
    pub degraded: bool,
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct LoadedSegment {
    file: SegmentFile,
    schema: SearchSchema,
}

impl LoadedSegment {
    pub fn from_bytes(bytes: &[u8], expected_checksum: &[u8]) -> Result<Self, SearchError> {
        if bytes.len() > MAX_SEGMENT_BYTES {
            return Err(SearchError::ResourceExhausted {
                detail: "segment exceeds maximum bytes".to_string(),
            });
        }
        let digest = Sha256::digest(bytes);
        if digest.as_slice() != expected_checksum {
            return Err(SearchError::corrupt(
                "search.checksum_mismatch",
                "segment checksum verification failed",
            ));
        }
        if !bytes.starts_with(SEGMENT_MAGIC) {
            return Err(SearchError::corrupt(
                "search.invalid_segment",
                "segment magic/version unsupported",
            ));
        }
        let file: SegmentFile = serde_json::from_slice(&bytes[SEGMENT_MAGIC.len()..]).map_err(|e| {
            SearchError::corrupt("search.invalid_segment", format!("decode failed: {e}"))
        })?;
        if file.format_version != SEGMENT_FORMAT_VERSION {
            return Err(SearchError::corrupt(
                "search.invalid_segment",
                "unsupported segment format version",
            ));
        }
        file.schema.validate()?;
        Ok(Self {
            schema: file.schema.clone(),
            file,
        })
    }

    pub fn doc_count(&self) -> usize {
        self.file.docs.len()
    }

    pub fn schema(&self) -> &SearchSchema {
        &self.schema
    }

    /// Reconstruct canonical documents from a loaded segment for merge/rebuild.
    /// Stored values are strings (configured fields only); canonical values are
    /// re-read from source for rebuild when richer types are needed.
    pub fn documents(&self) -> Vec<SearchDocument> {
        self.file
            .docs
            .iter()
            .map(|doc| SearchDocument {
                doc_id: doc.doc_id.clone(),
                occurred_at: doc.occurred_at,
                fields: doc
                    .fields
                    .iter()
                    .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                    .collect(),
            })
            .collect()
    }

    pub fn query(&self, query: &SearchQuery) -> Result<Vec<SearchHit>, SearchError> {
        if query.limit == 0 || query.limit > MAX_QUERY_LIMIT {
            return Err(SearchError::invalid(
                "search.invalid_limit",
                format!("limit must be 1..={MAX_QUERY_LIMIT}"),
            ));
        }
        let named_fields = query.fields.clone().unwrap_or_else(|| {
            self.schema
                .fields
                .iter()
                .filter(|f| f.indexed)
                .map(|f| f.field_name.clone())
                .collect()
        });
        for field in &named_fields {
            if self.schema.field(field).is_none() {
                return Err(SearchError::UnsupportedField {
                    field: field.clone(),
                });
            }
        }
        for filter in &query.filters {
            if self.schema.field(&filter.field).is_none() {
                return Err(SearchError::UnsupportedField {
                    field: filter.field.clone(),
                });
            }
        }
        if query.filters.len() > MAX_QUERY_TERMS {
            return Err(SearchError::ResourceExhausted {
                detail: "too many filters".to_string(),
            });
        }
        let mut term_sets: Vec<BTreeSet<u32>> = Vec::new();
        let mut matched_fields_by_ordinal: BTreeMap<u32, BTreeSet<String>> = BTreeMap::new();
        let mut token_count = 0usize;
        if let Some(text) = &query.text {
            let tokens = tokenize(text);
            token_count += tokens.len();
            if token_count > MAX_QUERY_TERMS {
                return Err(SearchError::ResourceExhausted {
                    detail: format!("text exceeds {MAX_QUERY_TERMS} terms"),
                });
            }
            for token in tokens {
                let mut set = BTreeSet::new();
                for field in &named_fields {
                    if let Some(postings) = self.file.postings.get(field) {
                        if let Some(list) = postings.get(&token) {
                            for ordinal in list {
                                set.insert(*ordinal);
                            }
                        }
                    }
                }
                if set.is_empty() {
                    return Ok(Vec::new());
                }
                for ordinal in &set {
                    // Record which fields matched this term for the response.
                    for field in &named_fields {
                        if self
                            .file
                            .postings
                            .get(field)
                            .and_then(|p| p.get(&token))
                            .is_some_and(|list| list.contains(ordinal))
                        {
                            matched_fields_by_ordinal
                                .entry(*ordinal)
                                .or_default()
                                .insert(field.clone());
                        }
                    }
                }
                term_sets.push(set);
            }
        }
        let mut candidates: Option<BTreeSet<u32>> = None;
        for term_set in term_sets {
            candidates = Some(match candidates {
                None => term_set,
                Some(current) => current.intersection(&term_set).copied().collect(),
            });
        }
        let candidates: Vec<u32> = candidates.map(|set| set.into_iter().collect()).unwrap_or_else(|| {
            (0..self.file.docs.len() as u32).collect()
        });
        let cursor = match &query.cursor {
            Some(raw) => Some(parse_cursor(raw)?),
            None => None,
        };
        let mut hits: Vec<(SearchHit, f32)> = Vec::new();
        let mut skipped_cursor = false;
        for ordinal in candidates {
            let doc = &self.file.docs[ordinal as usize];
            if let Some((start, end)) = query.time_range {
                let Some(ts) = doc.occurred_at else { continue };
                if ts < start || ts >= end {
                    continue;
                }
            }
            if !query.filters.iter().all(|filter| {
                doc.fields
                    .get(&filter.field)
                    .is_some_and(|value| value.to_lowercase() == filter.value.to_lowercase())
            }) {
                continue;
            }
            let matched_fields: Vec<String> = matched_fields_by_ordinal
                .get(&ordinal)
                .map(|set| set.iter().cloned().collect())
                .unwrap_or_default();
            let score = if query.text.is_some() { matched_fields.len() as f32 } else { 0.0 };
            if let Some((last_score, last_doc_id)) = &cursor {
                if !skipped_cursor {
                    if (score < *last_score)
                        || (score == *last_score && doc.doc_id.as_str() <= last_doc_id.as_str())
                    {
                        continue;
                    }
                    skipped_cursor = true;
                }
            }
            hits.push((
                SearchHit {
                    doc_id: doc.doc_id.clone(),
                    occurred_at: doc.occurred_at,
                    score: query.text.as_ref().map(|_| score),
                    matched_fields,
                },
                score,
            ));
        }
        hits.sort_by(|a, b| {
            b.0.score
                .unwrap_or(0.0)
                .partial_cmp(&a.0.score.unwrap_or(0.0))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.0.doc_id.cmp(&b.0.doc_id))
                .then_with(|| b.0.occurred_at.cmp(&a.0.occurred_at))
        });
        let limit = query.limit;
        let truncated = hits.len() > limit;
        let hits: Vec<SearchHit> = hits.into_iter().take(limit).map(|(hit, _)| hit).collect();
        if let Some(last) = hits.last() {
            // Keyset marker appended in storage/engine layer via cursor when
            // more rows exist; query returns page only (see query_page).
            let _ = last;
        }
        let _ = truncated;
        Ok(hits)
    }
}

fn parse_cursor(raw: &str) -> Result<(f32, String), SearchError> {
    let bytes = hex::decode(raw).map_err(|_| {
        SearchError::invalid("search.invalid_cursor", "cursor is not valid hex")
    })?;
    let text = String::from_utf8(bytes).map_err(|_| {
        SearchError::invalid("search.invalid_cursor", "cursor is not valid utf-8")
    })?;
    let Some((score, doc_id)) = text.split_once(':') else {
        return Err(SearchError::invalid(
            "search.invalid_cursor",
            "cursor format invalid",
        ));
    };
    let score = score.parse::<f32>().map_err(|_| {
        SearchError::invalid("search.invalid_cursor", "cursor score invalid")
    })?;
    Ok((score, doc_id.to_string()))
}

pub fn encode_cursor(hit: &SearchHit) -> String {
    hex::encode(format!("{}:{}", hit.score.unwrap_or(0.0), hit.doc_id).as_bytes())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> SearchSchema {
        SearchSchema {
            entity: EntityKind::Event,
            config_version: 1,
            fields: vec![
                FieldConfig {
                    field_name: "event_type".into(),
                    field_source: FieldSource::Column,
                    field_type: FieldType::Keyword,
                    tokenizer: "raw".into(),
                    indexed: true,
                    stored: true,
                },
                FieldConfig {
                    field_name: "note".into(),
                    field_source: FieldSource::Property,
                    field_type: FieldType::Text,
                    tokenizer: "default".into(),
                    indexed: true,
                    stored: false,
                },
            ],
        }
    }

    fn docs() -> Vec<SearchDocument> {
        vec![
            SearchDocument {
                doc_id: "evt_1".into(),
                occurred_at: Some("2026-12-01T00:00:00Z".parse().unwrap()),
                fields: BTreeMap::from([
                    ("event_type".to_string(), json!("order_completed")),
                    ("note".to_string(), json!("shipped to north region")),
                    ("unconfigured_secret".to_string(), json!("must not index")),
                ]),
            },
            SearchDocument {
                doc_id: "evt_2".into(),
                occurred_at: Some("2026-12-01T01:00:00Z".parse().unwrap()),
                fields: BTreeMap::from([
                    ("event_type".to_string(), json!("page_view")),
                    ("note".to_string(), json!("viewed pricing page")),
                ]),
            },
        ]
    }

    #[test]
    fn build_query_only_configured_fields_and_isolate_field_errors() {
        let schema = schema();
        let built = SearchIndex::build(&schema, &docs()).unwrap();
        built.verify().unwrap();
        let loaded = LoadedSegment::from_bytes(&built.bytes, &built.checksum).unwrap();
        assert_eq!(loaded.doc_count(), 2);
        let hits = loaded
            .query(&SearchQuery {
                text: Some("shipped".into()),
                limit: 10,
                ..SearchQuery::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].doc_id, "evt_1");
        let filter_hits = loaded
            .query(&SearchQuery {
                filters: vec![SearchFilter {
                    field: "event_type".into(),
                    value: "page_view".into(),
                }],
                limit: 10,
                ..SearchQuery::default()
            })
            .unwrap();
        assert_eq!(filter_hits.len(), 1);
        assert_eq!(filter_hits[0].doc_id, "evt_2");
        let err = loaded
            .query(&SearchQuery {
                filters: vec![SearchFilter {
                    field: "unconfigured_secret".into(),
                    value: "x".into(),
                }],
                limit: 10,
                ..SearchQuery::default()
            })
            .unwrap_err();
        assert_eq!(err.code(), "search.unsupported_field");
        let err = loaded
            .query(&SearchQuery {
                limit: 0,
                ..SearchQuery::default()
            })
            .unwrap_err();
        assert_eq!(err.code(), "search.invalid_limit");
    }

    #[test]
    fn merge_deduplicates_docs_keeping_latest_and_is_order_independent() {
        let schema = schema();
        let mut early = docs();
        early[0].fields.insert("note".into(), json!("early note"));
        let late = SearchDocument {
            doc_id: "evt_1".into(),
            occurred_at: Some("2026-12-02T00:00:00Z".parse().unwrap()),
            fields: BTreeMap::from([("note".to_string(), json!("late shipped note"))]),
        };
        let a = SearchIndex::build(&schema, &early).unwrap();
        let b = SearchIndex::build(&schema, &[late]).unwrap();
        let la = LoadedSegment::from_bytes(&a.bytes, &a.checksum).unwrap();
        let lb = LoadedSegment::from_bytes(&b.bytes, &b.checksum).unwrap();
        let merged_ab = SearchIndex::merge_documents(&schema, &[&la, &lb]).unwrap();
        let merged_ba = SearchIndex::merge_documents(&schema, &[&lb, &la]).unwrap();
        assert_eq!(merged_ab.bytes, merged_ba.bytes);
        let loaded = LoadedSegment::from_bytes(&merged_ab.bytes, &merged_ab.checksum).unwrap();
        let hits = loaded
            .query(&SearchQuery {
                text: Some("shipped".into()),
                limit: 10,
                ..SearchQuery::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].doc_id, "evt_1");
        let late_only = loaded
            .query(&SearchQuery {
                text: Some("late".into()),
                limit: 10,
                ..SearchQuery::default()
            })
            .unwrap();
        assert_eq!(late_only.len(), 1);
        let early_only = loaded
            .query(&SearchQuery {
                text: Some("early".into()),
                limit: 10,
                ..SearchQuery::default()
            })
            .unwrap();
        assert!(early_only.is_empty());
    }

    #[test]
    fn rebuild_is_deterministic_and_checksum_detects_corruption() {
        let schema = schema();
        let first = SearchIndex::build(&schema, &docs()).unwrap();
        let second = SearchIndex::build(&schema, &docs()).unwrap();
        assert_eq!(first.bytes, second.bytes);
        assert_eq!(first.checksum, second.checksum);
        let mut tampered = first.bytes.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0xff;
        assert_eq!(
            LoadedSegment::from_bytes(&tampered, &first.checksum)
                .unwrap_err()
                .code(),
            "search.checksum_mismatch"
        );
    }
}

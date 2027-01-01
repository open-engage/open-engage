//! SRCH-002/SRCH-004 embedded search service: rebuild immutable segments from
//! canonical events (hybrid log+blocks) and query visible segments with
//! checksum verification, limits and explicit freshness. Feature-flagged:
//! callers fall back to SQL/columnar when disabled or no segments exist.

use std::collections::BTreeMap;

use chrono::Utc;
use open_engage_search::{
    encode_cursor, EntityKind, FieldSource, LoadedSegment, SearchDocument, SearchError,
    SearchIndex, SearchQuery, SearchResponse, SearchSchema, MAX_QUERY_LIMIT,
};
use open_engage_storage::hybrid::{ColumnProjection, EventQuery, HybridEventReader, ProjectedEvent};
use open_engage_storage::search_segments::{self as store, PersistSegment, SearchSegmentError};
use serde_json::Value;
use sqlx::PgPool;

use crate::{EngineError, Result};

pub const SEARCH_ENGINE_ENABLED_ENV: &str = "OPENENGAGE_SEARCH_ENGINE_ENABLED";
pub const DEFAULT_REBUILD_LIMIT: u64 = 10_000;
pub const MAX_REBUILD_LIMIT: u64 = 100_000;

/// Search feature switch. Defaults off; only exact trimmed `true` enables the
/// embedded segment path (SQL/columnar fallback remains authoritative).
pub fn search_engine_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get(SEARCH_ENGINE_ENABLED_ENV).is_some_and(|value| value.trim() == "true")
}

pub fn search_engine_enabled() -> bool {
    search_engine_enabled_from(|name| std::env::var(name).ok())
}

fn map_segment_error(error: SearchSegmentError) -> EngineError {
    match error {
        SearchSegmentError::Invalid { code, detail } => {
            EngineError::InvalidInput(format!("{code}: {detail}"))
        }
        SearchSegmentError::Conflict { code, detail } => {
            EngineError::Conflict(format!("{code}: {detail}"))
        }
        SearchSegmentError::Search(error) => map_search_error(error),
        SearchSegmentError::Corrupt { code, detail } => {
            EngineError::Internal(format!("{code}: {detail}"))
        }
        SearchSegmentError::NotFound => EngineError::NotFound("search.segment_not_found".into()),
        SearchSegmentError::Db => EngineError::Internal("search.db_error".into()),
    }
}

fn map_search_error(error: SearchError) -> EngineError {
    match error {
        SearchError::InvalidInput { code, detail } => {
            EngineError::InvalidInput(format!("{code}: {detail}"))
        }
        SearchError::UnsupportedField { field } => {
            EngineError::InvalidInput(format!("search.unsupported_field: {field}"))
        }
        SearchError::Conflict { code, detail } => EngineError::Conflict(format!("{code}: {detail}")),
        SearchError::NotFound { detail } => EngineError::NotFound(detail),
        SearchError::Corrupt { code, detail } => EngineError::Internal(format!("{code}: {detail}")),
        SearchError::ResourceExhausted { detail } => {
            EngineError::InvalidInput(format!("search.resource_exhausted: {detail}"))
        }
    }
}

/// Map a canonical projected event to configured search fields only.
fn search_document_from_event(
    event: &ProjectedEvent,
    schema: &SearchSchema,
) -> SearchDocument {
    let mut fields = BTreeMap::new();
    for config in schema.fields.iter().filter(|field| field.indexed) {
        let value: Option<Value> = match config.field_source {
            FieldSource::Column => match config.field_name.as_str() {
                "event_type" => event.event_type.clone().map(Value::String),
                "customer_id" => event.customer_id.clone().map(Value::String),
                "source" => event.source.clone().map(Value::String),
                "message_id" => event.message_id.clone().map(Value::String),
                "anonymous_id" => event.anonymous_id.clone().map(Value::String),
                "event_id" => Some(Value::String(event.event_id.to_string())),
                "occurred_at" => Some(Value::String(event.occurred_at.to_rfc3339())),
                _ => None,
            },
            FieldSource::Property => event
                .properties
                .as_ref()
                .and_then(|props| props.get(&config.field_name))
                .cloned(),
            FieldSource::Attribute => event.promoted.get(&config.field_name).cloned(),
        };
        if let Some(value) = value {
            if !value.is_null() {
                fields.insert(config.field_name.clone(), value);
            }
        }
    }
    SearchDocument {
        doc_id: event.event_id.to_string(),
        occurred_at: Some(event.occurred_at),
        fields,
    }
}

fn required_projection(schema: &SearchSchema) -> ColumnProjection {
    let mut columns: Vec<&'static str> = vec!["event_type", "customer_id", "source", "properties"];
    for field in &schema.fields {
        if field.field_source == FieldSource::Column {
            match field.field_name.as_str() {
                "message_id" => columns.push("message_id"),
                "anonymous_id" => columns.push("anonymous_id"),
                _ => {}
            }
        }
    }
    columns.sort();
    columns.dedup();
    ColumnProjection::columns(columns)
}

/// Rebuild the visible event search index from canonical log + blocks into a
/// new immutable segment (Tantivy-style deterministic bytes, checksummed) and
/// atomically replace the visible set. Bounded by `limit` events.
pub async fn rebuild_event_index(
    pool: &PgPool,
    limit: Option<u64>,
) -> Result<(uuid::Uuid, i64)> {
    let schema = store::load_search_schema(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?;
    let limit = limit.unwrap_or(DEFAULT_REBUILD_LIMIT).clamp(1, MAX_REBUILD_LIMIT);
    let reader = HybridEventReader::new(pool.clone());
    let query = EventQuery {
        projection: required_projection(&schema),
        limit: Some(limit),
        ..EventQuery::default()
    };
    let stream = reader
        .scan(query)
        .await
        .map_err(|error| EngineError::Internal(format!("search.source_scan_failed: {error}")))?;
    let docs: Vec<SearchDocument> = stream
        .events()
        .iter()
        .map(|event| search_document_from_event(event, &schema))
        .collect();
    if docs.is_empty() {
        return Err(EngineError::NotFound("search.no_source_events".into()));
    }
    let built = SearchIndex::build(&schema, &docs).map_err(map_search_error)?;
    let generation = store::visible_segments(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?
        .into_iter()
        .map(|meta| meta.generation)
        .max()
        .unwrap_or(0)
        + 1;
    let segment_id = store::persist_segment(
        pool,
        PersistSegment {
            entity: EntityKind::Event,
            level: 0,
            generation,
            built: &built,
            source_window_start: built.min_occurred_at,
            source_window_end: built.max_occurred_at,
            source_block_ids: Vec::new(),
            replace_visible: true,
        },
    )
    .await
    .map_err(map_segment_error)?;
    Ok((segment_id, built.doc_count))
}

/// Query visible event search segments with bounded limits, checksum-verified
/// loads and keyset pagination. No visible segment is an explicit NotFound so
/// callers fall back to SQL/columnar rather than returning silent empty hits.
pub async fn search_events(pool: &PgPool, query: SearchQuery) -> Result<SearchResponse> {
    if !search_engine_enabled() {
        return Err(EngineError::Conflict("search.disabled".into()));
    }
    if query.limit == 0 || query.limit > MAX_QUERY_LIMIT {
        return Err(EngineError::InvalidInput(format!(
            "search.invalid_limit: limit must be 1..={MAX_QUERY_LIMIT}"
        )));
    }
    let metas = store::visible_segments(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?;
    if metas.is_empty() {
        return Err(EngineError::NotFound("search.no_visible_segments".into()));
    }
    let state = store::index_state(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?;
    let mut merged: BTreeMap<String, open_engage_search::SearchHit> = BTreeMap::new();
    for meta in &metas {
        let (bytes, _) = store::load_segment_bytes(pool, meta.segment_id)
            .await
            .map_err(map_segment_error)?;
        let loaded =
            LoadedSegment::from_bytes(&bytes, &meta.checksum).map_err(map_search_error)?;
        let mut page_query = query.clone();
        page_query.limit = query.limit;
        page_query.cursor = None;
        let hits = loaded.query(&page_query).map_err(map_search_error)?;
        for hit in hits {
            match merged.get(&hit.doc_id) {
                Some(existing)
                    if existing.occurred_at.unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC)
                        >= hit.occurred_at.unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC) => {}
                _ => {
                    merged.insert(hit.doc_id.clone(), hit);
                }
            }
        }
    }
    let mut hits: Vec<open_engage_search::SearchHit> = merged.into_values().collect();
    hits.sort_by(|a, b| {
        b.score
            .unwrap_or(0.0)
            .partial_cmp(&a.score.unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.doc_id.cmp(&b.doc_id))
            .then_with(|| b.occurred_at.cmp(&a.occurred_at))
    });
    if let Some(cursor) = &query.cursor {
        let cursor_hit = open_engage_search::SearchHit {
            doc_id: cursor.clone(),
            occurred_at: None,
            score: None,
            matched_fields: Vec::new(),
        };
        let _ = cursor_hit;
        // Keyset cursor is encoded as hex(score:doc_id); decode via query only.
        let raw = hex::decode(cursor).ok().and_then(|bytes| {
            String::from_utf8(bytes).ok().and_then(|text| {
                text.split_once(':').map(|(score, doc)| {
                    (score.parse::<f32>().unwrap_or(0.0), doc.to_string())
                })
            })
        });
        if let Some((last_score, last_doc)) = raw {
            hits.retain(|hit| {
                let score = hit.score.unwrap_or(0.0);
                score < last_score || (score == last_score && hit.doc_id.as_str() > last_doc.as_str())
            });
        }
    }
    let limit = query.limit;
    let next_cursor = if hits.len() > limit {
        Some(encode_cursor(&hits[limit - 1]))
    } else {
        None
    };
    hits.truncate(limit);
    Ok(SearchResponse {
        hits,
        next_cursor,
        total: None,
        indexed_through: state.as_ref().and_then(|row| row.indexed_through),
        degraded: false,
        source: "segment".to_string(),
    })
}

pub async fn freshness(pool: &PgPool, entity: EntityKind) -> Result<Option<chrono::DateTime<Utc>>> {
    let state = store::index_state(pool, entity)
        .await
        .map_err(map_segment_error)?;
    Ok(state.and_then(|row| row.indexed_through))
}

pub fn lag_ms(indexed_through: Option<chrono::DateTime<Utc>>) -> Option<i64> {
    indexed_through.map(|ts| (Utc::now() - ts).num_milliseconds().max(0))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use open_engage_search::{FieldConfig, FieldType};

    #[test]
    fn projection_maps_only_configured_fields() {
        let schema = SearchSchema {
            entity: EntityKind::Event,
            config_version: 1,
            fields: vec![
                FieldConfig {
                    field_name: "event_type".into(),
                    field_source: FieldSource::Column,
                    field_type: FieldType::Keyword,
                    tokenizer: "raw".into(),
                    indexed: true,
                    stored: false,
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
        };
        let event = ProjectedEvent {
            event_id: uuid::Uuid::now_v7(),
            occurred_at: "2026-12-01T00:00:00Z".parse().unwrap(),
            received_at: None,
            event_type: Some("order_completed".into()),
            customer_id: Some("usr_1".into()),
            message_id: None,
            anonymous_id: None,
            source: Some("http".into()),
            properties: Some(serde_json::json!({"note": "shipped north", "secret": "x"})),
            promoted: BTreeMap::new(),
        };
        let doc = search_document_from_event(&event, &schema);
        assert_eq!(doc.fields.len(), 2);
        assert_eq!(doc.fields.get("event_type"), Some(&Value::String("order_completed".into())));
        assert!(doc.fields.get("secret").is_none());
        assert_eq!(doc.fields.get("note"), Some(&Value::String("shipped north".into())));
    }

    #[test]
    fn search_engine_flag_is_opt_in_exact_true() {
        assert!(!search_engine_enabled_from(|_| None));
        assert!(!search_engine_enabled_from(|key| {
            (key == SEARCH_ENGINE_ENABLED_ENV).then(|| "1".into())
        }));
        assert!(search_engine_enabled_from(|key| {
            (key == SEARCH_ENGINE_ENABLED_ENV).then(|| " true ".into())
        }));
    }
}

// ---------------------------------------------------------------------------
// SRCH-003 segment lifecycle: incremental updates, merge, erasure, rebuild
// ---------------------------------------------------------------------------

/// Incremental small-segment flush: index events in `[since, now)` into a new
/// level-0 segment without retiring existing visible segments (queries dedupe
/// by doc_id keeping latest occurred_at).
pub async fn index_event_increment(
    pool: &PgPool,
    since: Option<chrono::DateTime<Utc>>,
    limit: Option<u64>,
) -> Result<i64> {
    let schema = store::load_search_schema(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?;
    let limit = limit.unwrap_or(DEFAULT_REBUILD_LIMIT).clamp(1, MAX_REBUILD_LIMIT);
    let reader = HybridEventReader::new(pool.clone());
    let query = EventQuery {
        time_range: since.map(|start| (start, Utc::now())),
        projection: required_projection(&schema),
        limit: Some(limit),
        ..EventQuery::default()
    };
    let stream = reader
        .scan(query)
        .await
        .map_err(|error| EngineError::Internal(format!("search.source_scan_failed: {error}")))?;
    let docs: Vec<SearchDocument> = stream
        .events()
        .iter()
        .map(|event| search_document_from_event(event, &schema))
        .collect();
    if docs.is_empty() {
        return Ok(0);
    }
    let built = SearchIndex::build(&schema, &docs).map_err(map_search_error)?;
    let generation = store::visible_segments(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?
        .into_iter()
        .map(|meta| meta.generation)
        .max()
        .unwrap_or(0)
        + 1;
    store::persist_segment(
        pool,
        PersistSegment {
            entity: EntityKind::Event,
            level: 0,
            generation,
            built: &built,
            source_window_start: built.min_occurred_at,
            source_window_end: built.max_occurred_at,
            source_block_ids: Vec::new(),
            replace_visible: false,
        },
    )
    .await
    .map_err(map_segment_error)?;
    Ok(built.doc_count)
}

/// Merge up to `max_inputs` visible segments into one higher-level segment,
/// retiring the inputs. Pure merge of segment documents; retry-safe.
pub async fn merge_event_segments(pool: &PgPool, max_inputs: usize) -> Result<Option<(uuid::Uuid, i64)>> {
    let inputs = max_inputs.clamp(2, 16);
    let metas = store::visible_segments(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?;
    if metas.len() < 2 {
        return Ok(None);
    }
    let selected: Vec<_> = metas.into_iter().take(inputs).collect();
    let mut loaded = Vec::new();
    let mut max_level = 0i16;
    let mut max_generation = 0i64;
    let mut schema: Option<SearchSchema> = None;
    for meta in &selected {
        max_level = max_level.max(meta.level);
        max_generation = max_generation.max(meta.generation);
        let (bytes, _) = store::load_segment_bytes(pool, meta.segment_id)
            .await
            .map_err(map_segment_error)?;
        let segment =
            LoadedSegment::from_bytes(&bytes, &meta.checksum).map_err(map_search_error)?;
        if schema.is_none() {
            schema = Some(segment.schema().clone());
        }
        loaded.push(segment);
    }
    let schema = schema.ok_or_else(|| EngineError::NotFound("search.no_visible_segments".into()))?;
    let refs: Vec<&LoadedSegment> = loaded.iter().collect();
    let built = SearchIndex::merge_documents(&schema, &refs).map_err(map_search_error)?;
    let new_id = store::persist_segment(
        pool,
        PersistSegment {
            entity: EntityKind::Event,
            level: (max_level + 1).min(8),
            generation: max_generation + 1,
            built: &built,
            source_window_start: built.min_occurred_at,
            source_window_end: built.max_occurred_at,
            source_block_ids: Vec::new(),
            replace_visible: false,
        },
    )
    .await
    .map_err(map_segment_error)?;
    for meta in &selected {
        let _ = store::retire_segment(pool, meta.segment_id, Some(new_id)).await;
    }
    Ok(Some((new_id, built.doc_count)))
}

/// Erasure lifecycle hook: rewrite visible event segments excluding docs whose
/// configured `customer_id` matches any subject id. Returns removed docs.
/// Idempotent: a second call removes zero docs and does not rewrite.
pub async fn erase_subjects_from_index(pool: &PgPool, subjects: &[String]) -> Result<i64> {
    if subjects.is_empty() {
        return Ok(0);
    }
    let subject_set: std::collections::BTreeSet<&str> =
        subjects.iter().map(String::as_str).collect();
    let metas = match store::visible_segments(pool, EntityKind::Event).await {
        Ok(metas) => metas,
        Err(SearchSegmentError::Db) => return Ok(0),
        Err(error) => return Err(map_segment_error(error)),
    };
    if metas.is_empty() {
        return Ok(0);
    }
    let mut schema: Option<SearchSchema> = None;
    let mut kept: Vec<SearchDocument> = Vec::new();
    let mut removed: i64 = 0;
    for meta in &metas {
        let (bytes, _) = store::load_segment_bytes(pool, meta.segment_id)
            .await
            .map_err(map_segment_error)?;
        let segment =
            LoadedSegment::from_bytes(&bytes, &meta.checksum).map_err(map_search_error)?;
        if schema.is_none() {
            schema = Some(segment.schema().clone());
        }
        for doc in segment.documents() {
            let is_subject = doc
                .fields
                .get("customer_id")
                .and_then(|value| value.as_str())
                .is_some_and(|customer| subject_set.contains(customer))
                || subject_set.contains(doc.doc_id.as_str());
            if is_subject {
                removed += 1;
            } else {
                kept.push(doc);
            }
        }
    }
    if removed == 0 {
        return Ok(0);
    }
    let schema = schema.ok_or_else(|| EngineError::NotFound("search.no_visible_segments".into()))?;
    let generation = metas.iter().map(|meta| meta.generation).max().unwrap_or(0) + 1;
    let mut replacement: Option<uuid::Uuid> = None;
    if !kept.is_empty() {
        let built = SearchIndex::build(&schema, &kept).map_err(map_search_error)?;
        let id = store::persist_segment(
            pool,
            PersistSegment {
                entity: EntityKind::Event,
                level: 0,
                generation,
                built: &built,
                source_window_start: built.min_occurred_at,
                source_window_end: built.max_occurred_at,
                source_block_ids: Vec::new(),
                replace_visible: false,
            },
        )
        .await
        .map_err(map_segment_error)?;
        replacement = Some(id);
    }
    for meta in &metas {
        let _ = store::retire_segment(pool, meta.segment_id, replacement).await;
    }
    Ok(removed)
}

/// LIFE-003 verification: count subject docs remaining in visible event search
/// segments (checksum-verified, bounded). Used by the erasure canary scanner.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SearchVerification {
    pub segments_scanned: i64,
    pub docs_scanned: i64,
    pub matching_docs: i64,
}

pub async fn verify_subjects_absent(
    pool: &PgPool,
    subjects: &[String],
) -> Result<SearchVerification> {
    if subjects.is_empty() {
        return Ok(SearchVerification::default());
    }
    let subject_set: std::collections::BTreeSet<&str> =
        subjects.iter().map(String::as_str).collect();
    let metas = store::visible_segments(pool, EntityKind::Event)
        .await
        .map_err(map_segment_error)?;
    let mut report = SearchVerification::default();
    for meta in &metas {
        let (bytes, _) = store::load_segment_bytes(pool, meta.segment_id)
            .await
            .map_err(map_segment_error)?;
        let segment =
            LoadedSegment::from_bytes(&bytes, &meta.checksum).map_err(map_search_error)?;
        report.segments_scanned += 1;
        for doc in segment.documents() {
            report.docs_scanned += 1;
            let matches = doc
                .fields
                .get("customer_id")
                .and_then(|value| value.as_str())
                .is_some_and(|customer| subject_set.contains(customer))
                || subject_set.contains(doc.doc_id.as_str());
            if matches {
                report.matching_docs += 1;
            }
        }
    }
    Ok(report)
}

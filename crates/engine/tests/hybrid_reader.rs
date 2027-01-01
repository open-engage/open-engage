#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments,
    clippy::needless_range_loop,
    clippy::field_reassign_with_default
)]

//! STO-004 hybrid event reader integration tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test hybrid_reader -- --test-threads=1

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, CustomerId, EventEnvelope, EventId, EventSource, EventType, IngestSeq, MessageId,
    SubjectRef,
};
use open_engage_formats::{
    BlockCodec, BlockCodecV1, BlockWriteOptions, CancellationToken, ColumnProjection,
};
use open_engage_storage::blocks::{
    BlockMeta, BlockRepo, ManifestTransition, PgBlockRepo, ReadSnapshot, SupersedeBlock,
};
use open_engage_storage::hybrid::{
    CountEstimate, ErasureTombstoneFilter, EventQuery, FilterExpr, HybridError, HybridEventReader,
    HybridReaderOptions, ProjectedEvent, TombstoneSet,
};
use open_engage_storage::ingestion;
use open_engage_testkit::TestDb;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::sync::Barrier;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error>>;

async fn with_db<F, Fut>(test: F) -> TestResult
where
    F: FnOnce(PgPool) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let db = TestDb::fresh().await?;
    let result = test(db.pool.clone()).await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, 0)
        .single()
        .unwrap()
}

fn event_id_string(index: u64) -> String {
    format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}")
}

fn event_uuid(index: u64) -> Uuid {
    Uuid::parse_str(&event_id_string(index)).unwrap()
}

fn source_from_str(source: &str) -> EventSource {
    match source {
        "http" => EventSource::Http,
        "batch" => EventSource::Batch,
        "sdk" => EventSource::Sdk,
        "import" => EventSource::Import,
        "internal" => EventSource::Internal,
        other => panic!("unexpected source {other}"),
    }
}

fn source_str(source: EventSource) -> &'static str {
    match source {
        EventSource::Http => "http",
        EventSource::Batch => "batch",
        EventSource::Sdk => "sdk",
        EventSource::Import => "import",
        EventSource::Internal => "internal",
    }
}

#[derive(Clone)]
struct Seed {
    index: u64,
    occurred_at: DateTime<Utc>,
    event_type: String,
    customer_id: String,
    anonymous_id: Option<String>,
    message_id: Option<String>,
    source: String,
    properties: Value,
}

fn seed(
    index: u64,
    occurred_at: DateTime<Utc>,
    event_type: &str,
    customer_id: &str,
    source: &str,
    properties: Value,
) -> Seed {
    Seed {
        index,
        occurred_at,
        event_type: event_type.to_string(),
        customer_id: customer_id.to_string(),
        anonymous_id: Some(format!("anon-{index}")),
        message_id: Some(format!("msg-{index}")),
        source: source.to_string(),
        properties,
    }
}

fn envelope_for(seed: &Seed, received_at: DateTime<Utc>) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::try_new(&event_id_string(seed.index)).unwrap(),
        occurred_at: seed.occurred_at,
        received_at,
        event_type: EventType::try_new(seed.event_type.clone()).unwrap(),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new(seed.customer_id.clone()).unwrap()),
            external_id: None,
            anonymous_id: seed.anonymous_id.clone(),
        },
        message_id: seed
            .message_id
            .as_ref()
            .map(|id| MessageId::try_new(id.clone()).unwrap()),
        schema_version: 1,
        format_version: 1,
        properties: canonicalize(&seed.properties).unwrap(),
        source: source_from_str(&seed.source),
        ingest_seq: Some(IngestSeq(seed.index as i64)),
    }
}

async fn insert_seed(pool: &PgPool, seed: &Seed) -> Result<EventEnvelope, Box<dyn Error>> {
    let mut tx = pool.begin().await?;
    let received_at = ingestion::insert_event(
        &mut tx,
        seed.occurred_at,
        event_uuid(seed.index),
        &seed.customer_id,
        &seed.event_type,
        &seed.properties,
        seed.message_id.as_deref(),
        seed.anonymous_id.as_deref(),
        &seed.source,
    )
    .await?;
    tx.commit().await?;
    Ok(envelope_for(seed, received_at))
}

struct BuiltBlock {
    meta: BlockMeta,
    bytes: Vec<u8>,
}

fn encode_block(
    events: &[EventEnvelope],
    window: (DateTime<Utc>, DateTime<Utc>),
    row_group_rows: usize,
) -> BuiltBlock {
    let mut options = BlockWriteOptions::default();
    options.row_group_rows = row_group_rows;
    let written = BlockCodecV1
        .write(events.iter().cloned().map(Ok), &options)
        .expect("block encodes");
    let meta = BlockMeta {
        block_id: Uuid::now_v7(),
        format_version: 1,
        writer_version: "0.1.0".to_string(),
        schema_fingerprint: written.schema_fingerprint,
        promoted_version: 0,
        level: 0,
        window_start: window.0,
        window_end: window.1,
        row_count: written.row_count as i64,
        uncompressed_bytes: written.uncompressed_bytes as i64,
        compressed_bytes: written.bytes.len() as i64,
        codec: "parquet".to_string(),
        checksum_sha256: written.checksum,
        stats: serde_json::to_value(&written.stats).unwrap(),
        generation: 1,
    };
    BuiltBlock {
        meta,
        bytes: written.bytes,
    }
}

async fn stage_block(
    repo: &PgBlockRepo,
    pool: &PgPool,
    built: &BuiltBlock,
) -> Result<(), Box<dyn Error>> {
    let mut tx = pool.begin().await?;
    repo.stage_block(&mut tx, &built.meta, &built.bytes).await?;
    tx.commit().await?;
    Ok(())
}

async fn publish_blocks(
    repo: &PgBlockRepo,
    pool: &PgPool,
    scope: &str,
    window: (DateTime<Utc>, DateTime<Utc>),
    cutoff: DateTime<Utc>,
    visible: &[Uuid],
) -> Result<i64, Box<dyn Error>> {
    publish_generation(repo, pool, scope, window, cutoff, visible, Vec::new()).await
}

async fn publish_generation(
    repo: &PgBlockRepo,
    pool: &PgPool,
    scope: &str,
    window: (DateTime<Utc>, DateTime<Utc>),
    cutoff: DateTime<Utc>,
    visible: &[Uuid],
    supersede: Vec<SupersedeBlock>,
) -> Result<i64, Box<dyn Error>> {
    let mut tx = pool.begin().await?;
    let mut transition =
        ManifestTransition::new(scope, window.0, window.1, visible.to_vec(), cutoff);
    transition.supersede = supersede;
    let epoch = repo.commit_generation(&mut tx, transition).await?;
    tx.commit().await?;
    Ok(epoch.epoch)
}

async fn replace_block_bytes(
    pool: &PgPool,
    block_id: Uuid,
    bytes: &[u8],
) -> Result<(), Box<dyn Error>> {
    let checksum: [u8; 32] = Sha256::digest(bytes).into();
    sqlx::query(
        "UPDATE events.event_blocks \
            SET data = $1, compressed_bytes = $2, checksum_sha256 = $3 \
          WHERE block_id = $4",
    )
    .bind(bytes)
    .bind(bytes.len() as i64)
    .bind(checksum.as_slice())
    .bind(block_id)
    .execute(pool)
    .await?;
    Ok(())
}

fn tamper_footer_value(
    bytes: &[u8],
    key: &str,
    expected: &[u8],
    replacement: &[u8],
) -> Vec<u8> {
    assert_eq!(expected.len(), replacement.len());
    let key_start = bytes
        .windows(key.len())
        .position(|window| window == key.as_bytes())
        .unwrap_or_else(|| panic!("missing footer key {key}"));
    let search_start = key_start + key.len();
    let search_end = (search_start + 256).min(bytes.len());
    let relative = bytes[search_start..search_end]
        .windows(expected.len())
        .position(|window| window == expected)
        .unwrap_or_else(|| panic!("missing footer value for {key}"));
    let start = search_start + relative;
    let mut out = bytes.to_vec();
    out[start..start + replacement.len()].copy_from_slice(replacement);
    out
}

fn envelope_without_customer(index: u64, occurred_at: DateTime<Utc>) -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::try_new(&event_id_string(index)).unwrap(),
        occurred_at,
        received_at: occurred_at + Duration::seconds(1),
        event_type: EventType::try_new("page_view").unwrap(),
        subject: SubjectRef {
            customer_id: None,
            external_id: None,
            anonymous_id: Some(format!("anon-{index}")),
        },
        message_id: None,
        schema_version: 1,
        format_version: 1,
        properties: canonicalize(&json!({})).unwrap(),
        source: EventSource::Http,
        ingest_seq: Some(IngestSeq(index as i64)),
    }
}

async fn delete_log_rows(pool: &PgPool, indices: &[u64]) -> Result<(), Box<dyn Error>> {
    let ids: Vec<Uuid> = indices.iter().map(|index| event_uuid(*index)).collect();
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM events.events WHERE event_id = ANY($1::uuid[])")
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

fn ordered_ids(events: &[EventEnvelope]) -> Vec<Uuid> {
    let mut ordered = events.to_vec();
    ordered.sort_by_key(|event| (event.occurred_at, event.event_id.as_uuid()));
    ordered
        .into_iter()
        .map(|event| event.event_id.as_uuid())
        .collect()
}

fn event_properties(event: &EventEnvelope) -> Value {
    serde_json::from_str(event.properties.as_str()).unwrap()
}

fn assert_projected_event(
    event: &ProjectedEvent,
    env: &EventEnvelope,
    requested: Option<&[String]>,
) {
    assert_eq!(event.event_id, env.event_id.as_uuid());
    assert_eq!(event.occurred_at, env.occurred_at);
    assert!(event.promoted.is_empty());
    let expected_visible =
        |name: &str| requested.is_none_or(|columns| columns.iter().any(|column| column == name));
    assert_eq!(
        event.received_at,
        expected_visible("received_at").then_some(env.received_at)
    );
    assert_eq!(
        event.event_type,
        expected_visible("event_type").then(|| env.event_type.as_str().to_string())
    );
    assert_eq!(
        event.customer_id,
        expected_visible("customer_id").then(|| {
            env.subject
                .customer_id
                .as_ref()
                .map(|id| id.as_str().to_string())
                .unwrap()
        })
    );
    assert_eq!(
        event.message_id,
        if expected_visible("message_id") {
            env.message_id.as_ref().map(|id| id.as_str().to_string())
        } else {
            None
        }
    );
    assert_eq!(
        event.anonymous_id,
        if expected_visible("anonymous_id") {
            env.subject.anonymous_id.clone()
        } else {
            None
        }
    );
    assert_eq!(
        event.source,
        expected_visible("source").then(|| source_str(env.source).to_string())
    );
    assert_eq!(
        event.properties,
        expected_visible("properties").then(|| event_properties(env))
    );
}

fn projection_columns(projection: &ColumnProjection) -> Option<Vec<String>> {
    match projection {
        ColumnProjection::All => None,
        ColumnProjection::Columns(columns) => Some(columns.clone()),
    }
}

fn envelope_value_for_column(env: &EventEnvelope, column: &str) -> Value {
    match column {
        "event_id" => json!(env.event_id.to_string()),
        "occurred_at" => json!(env.occurred_at.to_rfc3339()),
        "received_at" => json!(env.received_at.to_rfc3339()),
        "event_type" => json!(env.event_type.as_str()),
        "customer_id" => json!(env.subject.customer_id.as_ref().map(|id| id.as_str())),
        "message_id" => json!(env.message_id.as_ref().map(|id| id.as_str())),
        "anonymous_id" => json!(env.subject.anonymous_id),
        "source" => json!(source_str(env.source)),
        "properties" => event_properties(env),
        other => panic!("unsupported column {other}"),
    }
}

fn envelope_matches_filter(env: &EventEnvelope, filter: &FilterExpr) -> bool {
    match filter {
        FilterExpr::Eq { column, value } => {
            if column == "properties" {
                event_properties(env) == *value
            } else {
                envelope_value_for_column(env, column) == *value
            }
        }
        FilterExpr::Range { column, min, max } => match column.as_str() {
            "event_id" => {
                let left = env.event_id.as_uuid();
                let check = |value: &Value| Uuid::parse_str(value.as_str().unwrap()).unwrap();
                if min.as_ref().is_some_and(|bound| left < check(bound)) {
                    return false;
                }
                if max.as_ref().is_some_and(|bound| left > check(bound)) {
                    return false;
                }
                true
            }
            "occurred_at" | "received_at" => {
                let actual = if column == "occurred_at" {
                    env.occurred_at
                } else {
                    env.received_at
                };
                let check = |value: &Value| {
                    DateTime::parse_from_rfc3339(value.as_str().unwrap())
                        .unwrap()
                        .with_timezone(&Utc)
                };
                if min.as_ref().is_some_and(|bound| actual < check(bound)) {
                    return false;
                }
                if max.as_ref().is_some_and(|bound| actual > check(bound)) {
                    return false;
                }
                true
            }
            _ => {
                let Some(actual) = envelope_value_for_column(env, column)
                    .as_str()
                    .map(str::to_string)
                else {
                    return false;
                };
                if min
                    .as_ref()
                    .is_some_and(|bound| actual.as_str() < bound.as_str().unwrap())
                {
                    return false;
                }
                if max
                    .as_ref()
                    .is_some_and(|bound| actual.as_str() > bound.as_str().unwrap())
                {
                    return false;
                }
                true
            }
        },
        FilterExpr::And(terms) => terms.iter().all(|term| envelope_matches_filter(env, term)),
    }
}

fn envelope_matches_query(env: &EventEnvelope, query: &EventQuery) -> bool {
    if let Some((start, end)) = query.time_range {
        if env.occurred_at < start || env.occurred_at >= end {
            return false;
        }
    }
    if let Some(customer_id) = &query.customer_id {
        if env.subject.customer_id.as_ref().map(|id| id.as_str()) != Some(customer_id.as_str()) {
            return false;
        }
    }
    if !query.event_types.is_empty()
        && !query
            .event_types
            .iter()
            .any(|event_type| event_type == env.event_type.as_str())
    {
        return false;
    }
    if let Some(filter) = &query.filter {
        if !envelope_matches_filter(env, filter) {
            return false;
        }
    }
    true
}

fn expected_events_for_query(events: &[EventEnvelope], query: &EventQuery) -> Vec<EventEnvelope> {
    let mut expected: Vec<EventEnvelope> = events
        .iter()
        .filter(|event| envelope_matches_query(event, query))
        .cloned()
        .collect();
    expected.sort_by_key(|event| (event.occurred_at, event.event_id.as_uuid()));
    expected
}

#[tokio::test]
async fn log_only_scan_orders_filters_projects_limits_and_counts() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let seeds = vec![
            seed(
                20,
                base + Duration::seconds(5),
                "page_view",
                "cust-a",
                "http",
                json!({"path": "/1", "n": 1}),
            ),
            seed(
                21,
                base + Duration::seconds(5),
                "order_completed",
                "cust-b",
                "batch",
                json!({"path": "/x", "n": 9}),
            ),
            seed(
                22,
                base + Duration::seconds(10),
                "page_view",
                "cust-a",
                "sdk",
                json!({"path": "/2", "n": 2}),
            ),
            seed(
                23,
                base + Duration::seconds(15),
                "page_view",
                "cust-c",
                "import",
                json!({"path": "/3", "n": 3}),
            ),
            seed(
                24,
                base + Duration::seconds(20),
                "order_completed",
                "cust-a",
                "http",
                json!({"path": "/4", "n": 4}),
            ),
        ];
        let mut envelopes = Vec::new();
        for item in &seeds {
            envelopes.push(insert_seed(&pool, item).await?);
        }
        let reader = HybridEventReader::new(pool.clone()).with_log_only(true);

        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            ordered_ids(&envelopes)
        );
        for event in stream.events() {
            let env = envelopes
                .iter()
                .find(|env| env.event_id.as_uuid() == event.event_id)
                .unwrap();
            assert_projected_event(event, env, None);
        }
        let trace = stream.trace();
        assert!(trace.log_only);
        assert_eq!(trace.manifest_epoch, None);
        assert_eq!(trace.visible_blocks, 0);
        assert_eq!(trace.scanned_blocks, 0);
        assert_eq!(trace.pruned_blocks, 0);
        assert_eq!(trace.block_row_groups_total, 0);
        assert_eq!(trace.block_row_groups_selected, 0);
        assert_eq!(trace.block_row_groups_pruned, 0);
        assert!(trace.block_projected_columns.is_empty());
        assert_eq!(trace.block_predicate_column, None);
        assert_eq!(trace.block_rows_scanned, 0);
        assert_eq!(trace.log_rows_scanned, 5);
        assert_eq!(trace.duplicates_deduped, 0);
        assert_eq!(trace.tombstones_filtered, 0);
        assert_eq!(trace.results_returned, 5);
        assert!(!trace.limit_applied);

        let mut filtered = EventQuery::default();
        filtered.customer_id = Some("cust-a".to_string());
        filtered.event_types = vec!["page_view".to_string()];
        filtered.limit = Some(1);
        let stream = reader.scan(filtered).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(20));
        let trace = stream.trace();
        assert_eq!(trace.results_returned, 1);
        assert!(trace.limit_applied);
        assert_eq!(trace.log_rows_scanned, 2);

        let mut property_filter = EventQuery::default();
        property_filter.filter = Some(FilterExpr::Eq {
            column: "properties".to_string(),
            value: json!({"path": "/2", "n": 2}),
        });
        property_filter.projection = ColumnProjection::columns(["event_type"]);
        let stream = reader.scan(property_filter).await?;
        assert_eq!(stream.events().len(), 1);
        let event = &stream.events()[0];
        assert_eq!(event.event_id, event_uuid(22));
        assert_eq!(event.event_type.as_deref(), Some("page_view"));
        assert_eq!(event.properties, None);
        assert_eq!(event.customer_id, None);
        assert_eq!(event.received_at, None);

        let mut window = EventQuery::default();
        window.time_range = Some((base + Duration::seconds(5), base + Duration::seconds(20)));
        let stream = reader.scan(window).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![
                event_uuid(20),
                event_uuid(21),
                event_uuid(22),
                event_uuid(23)
            ]
        );

        let mut range_filter = EventQuery::default();
        range_filter.filter = Some(FilterExpr::Range {
            column: "occurred_at".to_string(),
            min: Some(json!((base + Duration::seconds(5)).to_rfc3339())),
            max: Some(json!((base + Duration::seconds(10)).to_rfc3339())),
        });
        let stream = reader.scan(range_filter).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(20), event_uuid(21), event_uuid(22)]
        );

        let mut count_query = EventQuery::default();
        count_query.event_types = vec!["page_view".to_string()];
        count_query.limit = Some(2);
        let estimate = reader.count_estimate(&count_query).await?;
        assert_eq!(estimate.estimated_rows, 2);
        assert!(estimate.capped);
        assert!(!estimate.exact);
        assert_eq!(estimate.log_rows_counted, 2);
        assert_eq!(estimate.block_rows_counted, 0);
        assert_eq!(estimate.overlap_rows_counted, 0);
        assert!(estimate.trace.log_only);
        assert_eq!(estimate.trace.log_rows_scanned, 3);
        assert_eq!(estimate.trace.results_returned, 2);
        assert!(estimate.trace.limit_applied);

        let mut exact_count = EventQuery::default();
        exact_count.event_types = vec!["order_completed".to_string()];
        exact_count.limit = Some(5);
        let estimate = reader.count_estimate(&exact_count).await?;
        assert_eq!(estimate.estimated_rows, 2);
        assert!(!estimate.capped);
        assert!(estimate.exact);
        assert_eq!(estimate.log_rows_counted, 2);
        assert_eq!(estimate.block_rows_counted, 0);
        assert_eq!(estimate.overlap_rows_counted, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn hybrid_scan_unions_log_and_blocks_dedupes_and_prefers_block() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let seeds = vec![
            seed(
                31,
                base + Duration::seconds(10),
                "page_view",
                "cust-31",
                "http",
                json!({"v": 31}),
            ),
            seed(
                32,
                base + Duration::seconds(20),
                "page_view",
                "cust-32",
                "batch",
                json!({"v": 32}),
            ),
            seed(
                33,
                base + Duration::seconds(30),
                "order_completed",
                "cust-33",
                "sdk",
                json!({"v": 33}),
            ),
            seed(
                34,
                base + Duration::seconds(40),
                "page_view",
                "cust-34",
                "import",
                json!({"v": 34}),
            ),
            seed(
                35,
                base + Duration::seconds(50),
                "order_completed",
                "cust-35",
                "http",
                json!({"v": 35}),
            ),
        ];
        let mut envelopes = Vec::new();
        for item in &seeds {
            envelopes.push(insert_seed(&pool, item).await?);
        }
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes[..3], (base, base + Duration::seconds(120)), 2);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            (base, base + Duration::seconds(120)),
            base,
            &[block_id],
        )
        .await?;
        delete_log_rows(&pool, &[31, 32]).await?;

        let reader = HybridEventReader::new(pool.clone());
        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            ordered_ids(&envelopes)
        );
        for event in stream.events() {
            let env = envelopes
                .iter()
                .find(|env| env.event_id.as_uuid() == event.event_id)
                .unwrap();
            assert_projected_event(event, env, None);
        }
        let trace = stream.trace();
        assert!(!trace.log_only);
        assert_eq!(trace.manifest_epoch, Some(1));
        assert_eq!(trace.visible_blocks, 1);
        assert_eq!(trace.pruned_blocks, 0);
        assert_eq!(trace.scanned_blocks, 1);
        assert_eq!(trace.block_row_groups_total, 2);
        assert_eq!(trace.block_row_groups_selected, 2);
        assert_eq!(trace.block_row_groups_pruned, 0);
        assert_eq!(trace.block_rows_scanned, 3);
        assert_eq!(trace.log_rows_scanned, 3);
        assert_eq!(trace.duplicates_deduped, 1);
        assert_eq!(trace.results_returned, 5);
        assert!(!trace.limit_applied);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn random_append_seal_scan_matches_oracle_multiset() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state
        };
        let event_types = ["page_view", "order_completed", "purchase"];
        let customers = ["cust-a", "cust-b", "cust-c", "cust-d"];
        let sources = ["http", "batch", "sdk", "import"];

        let mut seeds = Vec::new();
        for offset in 0..48_u64 {
            let index = 100 + offset;
            let occurred = base + Duration::seconds((next() % 300) as i64);
            let event_type = event_types[(next() % event_types.len() as u64) as usize];
            let customer = customers[(next() % customers.len() as u64) as usize];
            let source = sources[(next() % sources.len() as u64) as usize];
            let properties = json!({
                "path": format!("/p/{index}"),
                "n": (next() % 1000) as i64,
                "flag": next() % 2 == 0,
                "nested": {"k": format!("v{}", next() % 7)},
            });
            seeds.push(seed(
                index, occurred, event_type, customer, source, properties,
            ));
        }

        let mut order: Vec<usize> = (0..seeds.len()).collect();
        for position in (1..order.len()).rev() {
            let swap = (next() % (position as u64 + 1)) as usize;
            order.swap(position, swap);
        }
        let mut by_index: BTreeMap<u64, EventEnvelope> = BTreeMap::new();
        for position in order {
            let env = insert_seed(&pool, &seeds[position]).await?;
            by_index.insert(seeds[position].index, env);
        }
        let all_events: Vec<EventEnvelope> = by_index.values().cloned().collect();

        let sealed: Vec<EventEnvelope> = all_events
            .iter()
            .enumerate()
            .filter(|(position, _)| position % 3 != 0)
            .map(|(_, env)| env.clone())
            .collect();
        let repo = PgBlockRepo::new(pool.clone());
        let window = (base, base + Duration::seconds(3_600));
        let mut visible = Vec::new();
        for chunk in sealed.chunks(11) {
            let built = encode_block(chunk, window, 4);
            visible.push(built.meta.block_id);
            stage_block(&repo, &pool, &built).await?;
        }
        publish_blocks(&repo, &pool, "dataset", window, window.0, &visible).await?;

        let deleted: Vec<u64> = sealed
            .iter()
            .filter_map(|env| {
                let index = seeds
                    .iter()
                    .find(|seed| event_uuid(seed.index) == env.event_id.as_uuid())
                    .unwrap()
                    .index;
                ((index - 100) % 2 == 0).then_some(index)
            })
            .collect();
        delete_log_rows(&pool, &deleted).await?;

        let reader = HybridEventReader::new(pool.clone());
        let variants = vec![
            EventQuery::default(),
            EventQuery {
                time_range: Some((base + Duration::seconds(50), base + Duration::seconds(200))),
                ..Default::default()
            },
            EventQuery {
                customer_id: Some("cust-b".to_string()),
                ..Default::default()
            },
            EventQuery {
                event_types: vec!["order_completed".to_string(), "purchase".to_string()],
                ..Default::default()
            },
            EventQuery {
                filter: Some(FilterExpr::And(vec![
                    FilterExpr::Eq {
                        column: "event_type".to_string(),
                        value: json!("page_view"),
                    },
                    FilterExpr::Eq {
                        column: "customer_id".to_string(),
                        value: json!("cust-c"),
                    },
                    FilterExpr::Range {
                        column: "occurred_at".to_string(),
                        min: Some(json!((base + Duration::seconds(30)).to_rfc3339())),
                        max: Some(json!((base + Duration::seconds(250)).to_rfc3339())),
                    },
                ])),
                ..Default::default()
            },
            EventQuery {
                time_range: Some((base, base + Duration::seconds(3_600))),
                projection: ColumnProjection::columns(["event_type", "customer_id", "properties"]),
                limit: Some(7),
                ..Default::default()
            },
        ];

        for query in variants {
            let expected = expected_events_for_query(&all_events, &query);
            let effective_limit = query.limit.unwrap_or(1_000) as usize;
            let returned_count = expected.len().min(effective_limit);
            let requested = projection_columns(&query.projection);
            let stream = reader.scan(query.clone()).await?;
            assert_eq!(stream.events().len(), returned_count);
            for (event, env) in stream
                .events()
                .iter()
                .zip(expected.iter().take(returned_count))
            {
                assert_projected_event(event, env, requested.as_deref());
            }
            let trace = stream.trace();
            assert_eq!(trace.results_returned, returned_count as u64);
            assert_eq!(trace.limit_applied, expected.len() > effective_limit);

            let estimate = reader.count_estimate(&query).await?;
            assert_eq!(
                estimate.estimated_rows,
                expected.len().min(effective_limit) as u64
            );
            assert_eq!(estimate.capped, expected.len() > effective_limit);
            assert_eq!(estimate.exact, expected.len() <= effective_limit);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_seal_snapshot_consistency_and_epoch_pinning() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let window = (base, base + Duration::seconds(120));
        let mut envelopes = Vec::new();
        for offset in 0..20_u64 {
            let index = 200 + offset;
            let seed = seed(
                index,
                base + Duration::seconds(offset as i64 + 1),
                if offset % 2 == 0 {
                    "page_view"
                } else {
                    "order_completed"
                },
                &format!("cust-{}", offset % 5),
                "http",
                json!({"offset": offset}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let expected_all = ordered_ids(&envelopes);

        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes, window, 5);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;

        let reader = HybridEventReader::new(pool.clone());
        let pre_manifest = reader.scan(EventQuery::default()).await?;
        assert_eq!(pre_manifest.len(), 20);
        assert_eq!(pre_manifest.trace().manifest_epoch, None);
        assert_eq!(pre_manifest.trace().visible_blocks, 0);
        let mut missing_pin = EventQuery::default();
        missing_pin.snapshot = Some(ReadSnapshot::pinned("dataset", 1));
        let error = reader
            .scan(missing_pin)
            .await
            .expect_err("pinned epoch must exist");
        assert_eq!(error.code(), "hybrid.snapshot_not_found");

        let barrier = Arc::new(Barrier::new(5));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let task_pool = pool.clone();
            let task_barrier = barrier.clone();
            let task_expected = expected_all.clone();
            readers.push(tokio::spawn(async move {
                task_barrier.wait().await;
                let reader = HybridEventReader::new(task_pool);
                for _ in 0..15 {
                    let stream = reader.scan(EventQuery::default()).await.expect("scan");
                    assert_eq!(
                        stream
                            .events()
                            .iter()
                            .map(|event| event.event_id)
                            .collect::<Vec<_>>(),
                        task_expected
                    );
                    let trace = stream.trace();
                    match trace.manifest_epoch {
                        None => {
                            assert_eq!(trace.visible_blocks, 0);
                            assert_eq!(trace.scanned_blocks, 0);
                        }
                        Some(1) => {
                            assert_eq!(trace.visible_blocks, 1);
                            assert_eq!(trace.scanned_blocks, 1);
                        }
                        other => panic!("unexpected manifest epoch {other:?}"),
                    }
                    tokio::task::yield_now().await;
                }
            }));
        }
        let writer_pool = pool.clone();
        let writer_repo = PgBlockRepo::new(pool.clone());
        let writer_barrier = barrier.clone();
        let event_ids: Vec<Uuid> = envelopes
            .iter()
            .map(|event| event.event_id.as_uuid())
            .collect();
        let writer = tokio::spawn(async move {
            writer_barrier.wait().await;
            let mut tx = writer_pool.begin().await.unwrap();
            let transition =
                ManifestTransition::new("dataset", window.0, window.1, vec![block_id], window.1);
            let epoch = writer_repo
                .commit_generation(&mut tx, transition)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            let mut tx = writer_pool.begin().await.unwrap();
            sqlx::query("DELETE FROM events.events WHERE event_id = ANY($1::uuid[])")
                .bind(&event_ids)
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            epoch.epoch
        });
        for handle in readers {
            handle.await?;
        }
        assert_eq!(writer.await?, 1);

        let latest = reader.scan(EventQuery::default()).await?;
        assert_eq!(latest.len(), 20);
        assert_eq!(latest.trace().manifest_epoch, Some(1));
        assert_eq!(latest.trace().visible_blocks, 1);
        assert_eq!(latest.trace().scanned_blocks, 1);
        assert_eq!(latest.trace().block_rows_scanned, 20);
        assert_eq!(latest.trace().log_rows_scanned, 0);

        let mut pinned = EventQuery::default();
        pinned.snapshot = Some(ReadSnapshot::pinned("dataset", 1));
        let pinned_stream = reader.scan(pinned).await?;
        assert_eq!(pinned_stream.len(), 20);
        assert_eq!(pinned_stream.trace().manifest_epoch, Some(1));
        assert_eq!(pinned_stream.trace().visible_blocks, 1);

        let mut missing_after = EventQuery::default();
        missing_after.snapshot = Some(ReadSnapshot::pinned("dataset", 2));
        let error = reader
            .scan(missing_after)
            .await
            .expect_err("epoch 2 does not exist yet");
        assert_eq!(error.code(), "hybrid.snapshot_not_found");

        let mut new_events = Vec::new();
        for offset in 0..3_u64 {
            let index = 220 + offset;
            let seed = seed(
                index,
                base + Duration::seconds(70 + offset as i64),
                "page_view",
                "cust-220",
                "batch",
                json!({"new": true}),
            );
            new_events.push(insert_seed(&pool, &seed).await?);
        }
        let built2 = encode_block(&new_events, window, 2);
        let block2_id = built2.meta.block_id;
        stage_block(&repo, &pool, &built2).await?;
        let epoch2 = publish_blocks(
            &repo,
            &pool,
            "dataset",
            window,
            window.1,
            &[block_id, block2_id],
        )
        .await?;
        assert_eq!(epoch2, 2);
        delete_log_rows(&pool, &[220, 221, 222]).await?;

        let mut combined = Vec::new();
        combined.extend(envelopes.clone());
        combined.extend(new_events);
        let latest = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            latest
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            ordered_ids(&combined)
        );
        assert_eq!(latest.trace().manifest_epoch, Some(2));
        assert_eq!(latest.trace().visible_blocks, 2);
        assert_eq!(latest.trace().scanned_blocks, 2);

        let mut pinned_one = EventQuery::default();
        pinned_one.snapshot = Some(ReadSnapshot::pinned("dataset", 1));
        let pinned_stream = reader.scan(pinned_one).await?;
        assert_eq!(
            pinned_stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            expected_all
        );
        assert_eq!(pinned_stream.trace().manifest_epoch, Some(1));
        assert_eq!(pinned_stream.trace().visible_blocks, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn projection_and_predicate_pushdown_are_visible_in_trace() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let seeds = vec![
            seed(
                300,
                base,
                "page_view",
                "cust-300",
                "http",
                json!({"tag": "hay"}),
            ),
            seed(
                301,
                base + Duration::seconds(10),
                "page_view",
                "cust-301",
                "http",
                json!({"tag": "hay"}),
            ),
            seed(
                302,
                base + Duration::seconds(20),
                "purchase",
                "cust-302",
                "batch",
                json!({"tag": "hay"}),
            ),
            seed(
                303,
                base + Duration::seconds(30),
                "purchase",
                "cust-303",
                "batch",
                json!({"tag": "hay"}),
            ),
            seed(
                304,
                base + Duration::seconds(40),
                "page_view",
                "cust-304",
                "sdk",
                json!({"tag": "needle"}),
            ),
            seed(
                305,
                base + Duration::seconds(50),
                "order_completed",
                "cust-305",
                "import",
                json!({"tag": "hay"}),
            ),
        ];
        let mut envelopes = Vec::new();
        for item in &seeds {
            envelopes.push(insert_seed(&pool, item).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes, window, 2);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.1, &[block_id]).await?;
        delete_log_rows(&pool, &[300, 301, 302, 303, 304, 305]).await?;

        let reader = HybridEventReader::new(pool.clone());

        let mut query = EventQuery::default();
        query.time_range = Some((base + Duration::seconds(40), base + Duration::seconds(60)));
        query.projection = ColumnProjection::columns(["event_type"]);
        let stream = reader.scan(query).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(304), event_uuid(305)]
        );
        for event in stream.events() {
            assert!(event.event_type.is_some());
            assert_eq!(event.customer_id, None);
            assert_eq!(event.properties, None);
            assert_eq!(event.received_at, None);
        }
        let trace = stream.trace();
        assert_eq!(trace.manifest_epoch, Some(1));
        assert_eq!(trace.visible_blocks, 1);
        assert_eq!(trace.pruned_blocks, 0);
        assert_eq!(trace.scanned_blocks, 1);
        assert_eq!(trace.block_row_groups_total, 3);
        assert_eq!(trace.block_row_groups_selected, 1);
        assert_eq!(trace.block_row_groups_pruned, 2);
        assert_eq!(trace.block_predicate_column.as_deref(), Some("occurred_at"));
        assert_eq!(
            trace.block_projected_columns,
            vec!["event_id", "occurred_at", "event_type"]
        );
        assert_eq!(trace.block_rows_scanned, 2);
        assert_eq!(trace.log_rows_scanned, 0);
        assert_eq!(trace.results_returned, 2);

        let mut property_query = EventQuery::default();
        property_query.filter = Some(FilterExpr::Eq {
            column: "properties".to_string(),
            value: json!({"tag": "needle"}),
        });
        property_query.projection = ColumnProjection::columns(["event_type"]);
        let stream = reader.scan(property_query).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(304));
        assert_eq!(stream.events()[0].event_type.as_deref(), Some("page_view"));
        assert_eq!(stream.events()[0].properties, None);
        let trace = stream.trace();
        assert_eq!(trace.block_predicate_column, None);
        assert_eq!(trace.block_row_groups_total, 3);
        assert_eq!(trace.block_row_groups_selected, 3);
        assert_eq!(trace.block_row_groups_pruned, 0);
        assert_eq!(
            trace.block_projected_columns,
            vec!["event_id", "occurred_at", "event_type", "properties"]
        );
        assert_eq!(trace.block_rows_scanned, 6);
        assert_eq!(trace.results_returned, 1);

        let mut type_query = EventQuery::default();
        type_query.filter = Some(FilterExpr::Eq {
            column: "event_type".to_string(),
            value: json!("purchase"),
        });
        type_query.projection = ColumnProjection::columns(["event_id"]);
        let stream = reader.scan(type_query).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(302), event_uuid(303)]
        );
        for event in stream.events() {
            assert_eq!(event.event_type, None);
            let expected_occurred_at = if event.event_id == event_uuid(302) {
                base + Duration::seconds(20)
            } else {
                base + Duration::seconds(30)
            };
            assert_eq!(event.occurred_at, expected_occurred_at);
        }
        let trace = stream.trace();
        assert_eq!(trace.block_predicate_column.as_deref(), Some("event_type"));
        assert_eq!(trace.block_row_groups_total, 3);
        assert_eq!(trace.block_row_groups_selected, 1);
        assert_eq!(trace.block_row_groups_pruned, 2);
        assert_eq!(
            trace.block_projected_columns,
            vec!["event_id", "occurred_at", "event_type"]
        );
        assert_eq!(trace.block_rows_scanned, 2);
        assert_eq!(trace.results_returned, 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn blocks_are_pruned_by_window_and_stats_metadata() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let seeds = vec![
            seed(
                320,
                base + Duration::seconds(0),
                "page_view",
                "cust-320",
                "http",
                json!({"v": 320}),
            ),
            seed(
                321,
                base + Duration::seconds(10),
                "page_view",
                "cust-321",
                "http",
                json!({"v": 321}),
            ),
            seed(
                322,
                base + Duration::seconds(200),
                "page_view",
                "cust-322",
                "http",
                json!({"v": 322}),
            ),
            seed(
                323,
                base + Duration::seconds(210),
                "page_view",
                "cust-323",
                "http",
                json!({"v": 323}),
            ),
        ];
        let mut envelopes = Vec::new();
        for item in &seeds {
            envelopes.push(insert_seed(&pool, item).await?);
        }
        let repo = PgBlockRepo::new(pool.clone());
        let block_a = encode_block(&envelopes[..2], (base, base + Duration::seconds(100)), 1000);
        let block_b = encode_block(
            &envelopes[2..],
            (base + Duration::seconds(200), base + Duration::seconds(300)),
            1000,
        );
        let a_id = block_a.meta.block_id;
        let b_id = block_b.meta.block_id;
        stage_block(&repo, &pool, &block_a).await?;
        stage_block(&repo, &pool, &block_b).await?;
        let manifest_window = (base, base + Duration::seconds(400));
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            manifest_window,
            manifest_window.1,
            &[a_id, b_id],
        )
        .await?;
        delete_log_rows(&pool, &[320, 321, 322, 323]).await?;

        let reader = HybridEventReader::new(pool.clone());
        let mut query = EventQuery::default();
        query.time_range = Some((base + Duration::seconds(190), base + Duration::seconds(310)));
        let stream = reader.scan(query).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(322), event_uuid(323)]
        );
        let trace = stream.trace();
        assert_eq!(trace.visible_blocks, 2);
        assert_eq!(trace.pruned_blocks, 1);
        assert_eq!(trace.scanned_blocks, 1);
        assert_eq!(trace.block_predicate_column.as_deref(), Some("occurred_at"));
        assert_eq!(trace.block_row_groups_total, 1);
        assert_eq!(trace.block_row_groups_selected, 1);
        assert_eq!(trace.results_returned, 2);

        let mut customer_query = EventQuery::default();
        customer_query.customer_id = Some("cust-321".to_string());
        let stream = reader.scan(customer_query).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(321));
        let trace = stream.trace();
        assert_eq!(trace.visible_blocks, 2);
        assert_eq!(trace.pruned_blocks, 1);
        assert_eq!(trace.scanned_blocks, 1);
        assert_eq!(trace.block_predicate_column.as_deref(), Some("customer_id"));
        assert_eq!(trace.results_returned, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn scan_fails_loudly_on_corruption_and_reconciliation() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let repo = PgBlockRepo::new(pool.clone());
        let mut blocks = Vec::new();
        let mut visible = Vec::new();
        for k in 0..5_u64 {
            let index = 400 + k;
            let window_start = base + Duration::seconds((k * 100) as i64);
            let window = (window_start, window_start + Duration::seconds(100));
            let seed = seed(
                index,
                window_start + Duration::seconds(10),
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"k": k}),
            );
            let env = insert_seed(&pool, &seed).await?;
            let built = encode_block(&[env], window, 1000);
            stage_block(&repo, &pool, &built).await?;
            visible.push(built.meta.block_id);
            blocks.push(built);
        }
        let manifest_window = (base, base + Duration::seconds(600));
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            manifest_window,
            base + Duration::seconds(410),
            &visible,
        )
        .await?;
        delete_log_rows(&pool, &[400, 401, 402, 403]).await?;

        let checksum_id = blocks[0].meta.block_id;
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = set_byte(data, 8, (get_byte(data, 8) + 1) % 256) \
              WHERE block_id = $1",
        )
        .bind(checksum_id)
        .execute(&pool)
        .await?;

        let garbage = b"not a parquet block payload at all".to_vec();
        let garbage_checksum: [u8; 32] = Sha256::digest(&garbage).into();
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = $1, compressed_bytes = $2, checksum_sha256 = $3 \
              WHERE block_id = $4",
        )
        .bind(&garbage)
        .bind(garbage.len() as i64)
        .bind(garbage_checksum.as_slice())
        .bind(blocks[1].meta.block_id)
        .execute(&pool)
        .await?;

        let mut stats_two = blocks[2].meta.stats.clone();
        stats_two["row_count"] = json!(2);
        sqlx::query("UPDATE events.event_blocks SET row_count = 2, stats = $1 WHERE block_id = $2")
            .bind(&stats_two)
            .bind(blocks[2].meta.block_id)
            .execute(&pool)
            .await?;

        sqlx::query("UPDATE events.event_blocks SET stats = $1 WHERE block_id = $2")
            .bind(json!({"row_count": 1}))
            .bind(blocks[3].meta.block_id)
            .execute(&pool)
            .await?;

        sqlx::query("UPDATE events.events SET type = $1 WHERE event_id = $2")
            .bind("order_completed")
            .bind(event_uuid(404))
            .execute(&pool)
            .await?;

        let reader = HybridEventReader::new(pool.clone());
        let window_query = |k: i64| {
            let mut query = EventQuery::default();
            query.time_range = Some((
                base + Duration::seconds(k * 100),
                base + Duration::seconds((k + 1) * 100),
            ));
            query
        };

        let error = reader
            .scan(window_query(0))
            .await
            .expect_err("checksum mismatch must fail");
        assert_eq!(error.code(), "block.checksum_mismatch");
        assert!(matches!(error, HybridError::Corrupt { .. }));
        assert!(!error.is_retryable());

        let error = reader
            .scan(window_query(1))
            .await
            .expect_err("invalid parquet must fail");
        assert_eq!(error.code(), "hybrid.corrupt_block");
        assert!(matches!(error, HybridError::Corrupt { .. }));

        let error = reader
            .scan(window_query(2))
            .await
            .expect_err("row-count mismatch must fail");
        assert_eq!(error.code(), "hybrid.row_count_mismatch");
        assert!(matches!(error, HybridError::Corrupt { .. }));

        let error = reader
            .scan(window_query(3))
            .await
            .expect_err("corrupt metadata must fail");
        assert_eq!(error.code(), "hybrid.corrupt_metadata");
        assert!(matches!(error, HybridError::Corrupt { .. }));

        let mut narrow = window_query(4);
        narrow.projection = ColumnProjection::columns(["event_type"]);
        let error = reader
            .scan(narrow)
            .await
            .expect_err("projected-field mismatch must fail reconciliation");
        assert_eq!(error.code(), "hybrid.reconciliation_mismatch");
        assert!(matches!(error, HybridError::Reconciliation { .. }));
        assert!(!error.is_retryable());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn tombstone_hook_filters_log_and_block_and_keeps_limits_correct() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let indices = [500_u64, 501, 502, 503, 504, 505];
        let mut envelopes = Vec::new();
        for (offset, index) in indices.iter().enumerate() {
            let seed = seed(
                *index,
                base + Duration::seconds((offset as i64 + 1) * 10),
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"index": index}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes[..3], window, 2);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.0, &[block_id]).await?;
        delete_log_rows(&pool, &[500, 501]).await?;

        let mut tombstones = TombstoneSet::new();
        tombstones.erase_event(event_uuid(500));
        tombstones.erase_subject("cust-501");
        tombstones.erase_event(event_uuid(503));
        tombstones.erase_subject("cust-505");
        let filter: Arc<dyn ErasureTombstoneFilter> = Arc::new(tombstones);
        let reader = HybridEventReader::new(pool.clone()).with_tombstone_filter(filter);

        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(502), event_uuid(504)]
        );
        let trace = stream.trace();
        assert_eq!(trace.tombstones_filtered, 4);
        assert_eq!(trace.duplicates_deduped, 1);
        assert_eq!(trace.block_rows_scanned, 3);
        assert_eq!(trace.log_rows_scanned, 4);
        assert_eq!(trace.results_returned, 2);
        assert!(!trace.limit_applied);

        let mut limited = EventQuery::default();
        limited.limit = Some(1);
        let stream = reader.scan(limited).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(502));
        let trace = stream.trace();
        assert_eq!(trace.tombstones_filtered, 4);
        assert_eq!(trace.duplicates_deduped, 1);
        assert_eq!(trace.block_rows_scanned, 3);
        assert_eq!(trace.log_rows_scanned, 4);
        assert_eq!(trace.results_returned, 1);
        assert!(trace.limit_applied);

        let mut projected = EventQuery::default();
        projected.projection = ColumnProjection::columns(["event_type"]);
        let stream = reader.scan(projected).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(502), event_uuid(504)]
        );
        for event in stream.events() {
            assert_eq!(event.event_type.as_deref(), Some("page_view"));
            assert_eq!(event.customer_id, None);
        }
        assert_eq!(
            stream.trace().block_projected_columns,
            vec!["event_id", "occurred_at", "event_type", "customer_id"]
        );

        let mut count_query = EventQuery::default();
        count_query.limit = Some(10);
        let estimate = reader.count_estimate(&count_query).await?;
        assert_eq!(estimate.estimated_rows, 2);
        assert!(!estimate.capped);
        assert!(estimate.exact);
        assert_eq!(estimate.log_rows_counted, 2);
        assert_eq!(estimate.block_rows_counted, 1);
        assert_eq!(estimate.overlap_rows_counted, 1);
        assert_eq!(estimate.trace.tombstones_filtered, 4);
        assert_eq!(
            estimate.log_rows_counted + estimate.block_rows_counted
                - estimate.overlap_rows_counted,
            estimate.estimated_rows
        );

        let mut capped_query = EventQuery::default();
        capped_query.limit = Some(1);
        let estimate = reader.count_estimate(&capped_query).await?;
        assert_eq!(estimate.estimated_rows, 1);
        assert!(estimate.capped);
        assert!(!estimate.exact);
        assert_eq!(estimate.log_rows_counted, 1);
        assert_eq!(estimate.block_rows_counted, 1);
        assert_eq!(estimate.overlap_rows_counted, 1);
        assert_eq!(
            estimate.log_rows_counted + estimate.block_rows_counted
                - estimate.overlap_rows_counted,
            estimate.estimated_rows
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn log_only_rollback_ignores_visible_corrupt_block_and_reports_log_metrics() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let mut envelopes = Vec::new();
        for (offset, index) in [600_u64, 601, 602, 603].into_iter().enumerate() {
            let occurred_at = base
                + Duration::seconds(if offset == 3 {
                    110
                } else {
                    (offset as i64 + 1) * 10
                });
            let seed = seed(
                index,
                occurred_at,
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"index": index}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let block_window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes[..2], block_window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        let manifest_window = (base + Duration::seconds(50), base + Duration::seconds(120));
        let cutoff = base + Duration::seconds(100);
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            manifest_window,
            cutoff,
            &[block_id],
        )
        .await?;
        sqlx::query(
            "UPDATE events.event_blocks \
                SET data = set_byte(data, 8, (get_byte(data, 8) + 1) % 256) \
              WHERE block_id = $1",
        )
        .bind(block_id)
        .execute(&pool)
        .await?;

        let normal = HybridEventReader::new(pool.clone());
        let error = normal
            .scan(EventQuery::default())
            .await
            .expect_err("corrupt visible block must fail normal hybrid scan");
        assert_eq!(error.code(), "block.checksum_mismatch");

        let log_only = HybridEventReader::new(pool.clone()).with_log_only(true);
        let mut missing_pin = EventQuery::default();
        missing_pin.snapshot = Some(ReadSnapshot::pinned("dataset", 99));
        let error = log_only
            .scan(missing_pin)
            .await
            .expect_err("missing pinned epoch must fail in log-only mode");
        assert_eq!(error.code(), "hybrid.snapshot_not_found");

        let error = log_only
            .scan(EventQuery::default())
            .await
            .expect_err("unbounded log-only scan must not bypass sealed coverage");
        assert_eq!(error.code(), "hybrid.log_only_sealed_coverage");

        let mut overlapping = EventQuery::default();
        overlapping.time_range = Some((base, base + Duration::seconds(60)));
        let error = log_only
            .scan(overlapping)
            .await
            .expect_err("overlapping log-only scan must fail loudly");
        assert_eq!(error.code(), "hybrid.log_only_sealed_coverage");

        let mut inside_sealed = EventQuery::default();
        inside_sealed.time_range = Some((base + Duration::seconds(60), base + Duration::seconds(80)));
        let error = log_only
            .scan(inside_sealed)
            .await
            .expect_err("scan inside sealed coverage must fail loudly");
        assert_eq!(error.code(), "hybrid.log_only_sealed_coverage");

        let mut before = EventQuery::default();
        before.time_range = Some((base, base + Duration::seconds(50)));
        let stream = log_only.scan(before.clone()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(600), event_uuid(601), event_uuid(602)]
        );
        let trace = stream.trace();
        assert!(trace.log_only);
        assert_eq!(trace.manifest_epoch, Some(1));
        assert_eq!(trace.visible_blocks, 0);
        assert_eq!(trace.scanned_blocks, 0);
        assert_eq!(trace.pruned_blocks, 0);
        assert_eq!(trace.block_row_groups_total, 0);
        assert_eq!(trace.block_row_groups_selected, 0);
        assert_eq!(trace.block_row_groups_pruned, 0);
        assert!(trace.block_projected_columns.is_empty());
        assert_eq!(trace.block_predicate_column, None);
        assert_eq!(trace.block_rows_scanned, 0);
        assert_eq!(trace.log_rows_scanned, 3);
        assert_eq!(trace.results_returned, 3);
        assert!(!trace.limit_applied);

        let mut tail = EventQuery::default();
        tail.time_range = Some((base + Duration::seconds(100), base + Duration::seconds(120)));
        tail.snapshot = Some(ReadSnapshot::pinned("dataset", 1));
        let stream = log_only.scan(tail).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(603)]
        );
        let trace = stream.trace();
        assert!(trace.log_only);
        assert_eq!(trace.manifest_epoch, Some(1));
        assert_eq!(trace.visible_blocks, 0);
        assert_eq!(trace.log_rows_scanned, 1);
        assert_eq!(trace.results_returned, 1);

        let mut tombstones = TombstoneSet::new();
        tombstones.erase_event(event_uuid(601));
        let filtered = HybridEventReader::new(pool.clone())
            .with_log_only(true)
            .with_tombstone_filter(Arc::new(tombstones));
        let stream = filtered.scan(before.clone()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(600), event_uuid(602)]
        );
        assert_eq!(stream.trace().tombstones_filtered, 1);
        assert_eq!(stream.trace().log_rows_scanned, 3);
        assert_eq!(stream.trace().results_returned, 2);

        let estimate = log_only.count_estimate(&before).await?;
        assert_eq!(estimate.estimated_rows, 3);
        assert!(!estimate.capped);
        assert!(estimate.exact);
        assert_eq!(estimate.log_rows_counted, 3);
        assert_eq!(estimate.block_rows_counted, 0);
        assert_eq!(estimate.overlap_rows_counted, 0);
        assert!(estimate.trace.log_only);
        assert_eq!(estimate.trace.manifest_epoch, Some(1));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cutoff_hides_sealed_log_rows_and_pinned_epoch_uses_its_cutoff() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let mut envelopes = Vec::new();
        for (index, offset) in [(800_u64, 10_i64), (801, 20), (802, 30), (803, 45), (804, 60)] {
            let seed = seed(
                index,
                base + Duration::seconds(offset),
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"index": index}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes[1..3], window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            window,
            base + Duration::seconds(30),
            &[block_id],
        )
        .await?;

        let reader = HybridEventReader::new(pool.clone());
        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![
                event_uuid(801),
                event_uuid(802),
                event_uuid(803),
                event_uuid(804)
            ]
        );
        let trace = stream.trace();
        assert_eq!(trace.manifest_epoch, Some(1));
        assert_eq!(trace.visible_blocks, 1);
        assert_eq!(trace.scanned_blocks, 1);
        assert_eq!(trace.block_rows_scanned, 2);
        assert_eq!(trace.log_rows_scanned, 3);
        assert_eq!(trace.duplicates_deduped, 1);
        assert_eq!(trace.results_returned, 4);

        publish_blocks(
            &repo,
            &pool,
            "dataset",
            window,
            base + Duration::seconds(50),
            &[block_id],
        )
        .await?;
        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(801), event_uuid(802), event_uuid(804)]
        );
        let trace = stream.trace();
        assert_eq!(trace.manifest_epoch, Some(2));
        assert_eq!(trace.block_rows_scanned, 2);
        assert_eq!(trace.log_rows_scanned, 1);
        assert_eq!(trace.duplicates_deduped, 0);

        let mut pinned = EventQuery::default();
        pinned.snapshot = Some(ReadSnapshot::pinned("dataset", 1));
        let stream = reader.scan(pinned).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![
                event_uuid(801),
                event_uuid(802),
                event_uuid(803),
                event_uuid(804)
            ]
        );
        let trace = stream.trace();
        assert_eq!(trace.manifest_epoch, Some(1));
        assert_eq!(trace.log_rows_scanned, 3);
        assert_eq!(trace.duplicates_deduped, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn manifest_blocks_are_validated_strictly_and_rejected_when_unavailable() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let mut envelopes = Vec::new();
        for (index, offset) in [(820_u64, 10_i64), (821, 20)] {
            let seed = seed(
                index,
                base + Duration::seconds(offset),
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"index": index}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes[..1], window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        let replacement = encode_block(&envelopes[1..], window, 1000);
        let replacement_id = replacement.meta.block_id;
        stage_block(&repo, &pool, &replacement).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.0, &[block_id]).await?;

        let reader = HybridEventReader::new(pool.clone());
        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(820), event_uuid(821)]
        );

        let missing = Uuid::now_v7();
        sqlx::query(
            "UPDATE events.block_manifest SET visible_blocks = $2 \
              WHERE scope = $1 AND epoch = 1",
        )
        .bind("dataset")
        .bind(vec![missing])
        .execute(&pool)
        .await?;
        let error = reader
            .scan(EventQuery::default())
            .await
            .expect_err("missing visible block must fail");
        assert_eq!(error.code(), "hybrid.manifest_block_missing");
        assert!(matches!(error, HybridError::Corrupt { .. }));
        assert!(!error.is_retryable());

        sqlx::query(
            "UPDATE events.block_manifest SET visible_blocks = $2 \
              WHERE scope = $1 AND epoch = 1",
        )
        .bind("dataset")
        .bind(vec![block_id, block_id])
        .execute(&pool)
        .await?;
        let error = reader
            .scan(EventQuery::default())
            .await
            .expect_err("duplicate visible block must fail");
        assert_eq!(error.code(), "hybrid.manifest_block_duplicate");

        sqlx::query(
            "UPDATE events.block_manifest SET visible_blocks = $2 \
              WHERE scope = $1 AND epoch = 1",
        )
        .bind("dataset")
        .bind(vec![Uuid::nil()])
        .execute(&pool)
        .await?;
        let error = reader
            .scan(EventQuery::default())
            .await
            .expect_err("nil visible block must fail");
        assert_eq!(error.code(), "hybrid.manifest_block_duplicate");

        sqlx::query(
            "UPDATE events.block_manifest SET visible_blocks = $2 \
              WHERE scope = $1 AND epoch = 1",
        )
        .bind("dataset")
        .bind(vec![block_id, missing])
        .execute(&pool)
        .await?;
        let mut limited = EventQuery::default();
        limited.snapshot = Some(ReadSnapshot::latest("dataset").with_max_blocks(1));
        let error = reader
            .scan(limited)
            .await
            .expect_err("manifest block limit must be checked before rows");
        assert_eq!(error.code(), "manifest.visible_blocks_limit_exceeded");

        sqlx::query(
            "UPDATE events.block_manifest SET visible_blocks = $2 \
              WHERE scope = $1 AND epoch = 1",
        )
        .bind("dataset")
        .bind(vec![block_id])
        .execute(&pool)
        .await?;

        for state in ["building", "retiring", "deleted"] {
            sqlx::query("UPDATE events.event_blocks SET state = $2 WHERE block_id = $1")
                .bind(block_id)
                .bind(state)
                .execute(&pool)
                .await?;
            let error = reader
                .scan(EventQuery::default())
                .await
                .expect_err("non-ready visible block must fail");
            assert_eq!(error.code(), "hybrid.manifest_block_unavailable");
            sqlx::query("UPDATE events.event_blocks SET state = 'ready' WHERE block_id = $1")
                .bind(block_id)
                .execute(&pool)
                .await?;
        }

        sqlx::query("UPDATE events.event_blocks SET superseded_by = $2 WHERE block_id = $1")
            .bind(block_id)
            .bind(replacement_id)
            .execute(&pool)
            .await?;
        let error = reader
            .scan(EventQuery::default())
            .await
            .expect_err("superseded visible block must fail");
        assert_eq!(error.code(), "hybrid.manifest_block_unavailable");
        sqlx::query("UPDATE events.event_blocks SET superseded_by = NULL WHERE block_id = $1")
            .bind(block_id)
            .execute(&pool)
            .await?;

        let mut tx = pool.begin().await?;
        let mut transition = ManifestTransition::new("dataset", window.0, window.1, Vec::new(), window.0);
        transition.supersede = vec![open_engage_storage::blocks::SupersedeBlock {
            block_id: block_id,
            superseded_by: None,
        }];
        let epoch = repo.commit_generation(&mut tx, transition).await?;
        assert_eq!(epoch.epoch, 2);
        tx.commit().await?;

        let latest = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            latest
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(820), event_uuid(821)]
        );
        assert_eq!(latest.trace().manifest_epoch, Some(2));
        assert_eq!(latest.trace().visible_blocks, 0);

        let mut pinned_one = EventQuery::default();
        pinned_one.snapshot = Some(ReadSnapshot::pinned("dataset", 1));
        let error = reader
            .scan(pinned_one.clone())
            .await
            .expect_err("pinned epoch with retiring block must fail");
        assert_eq!(error.code(), "hybrid.manifest_block_unavailable");

        let mut tx = pool.begin().await?;
        assert_eq!(repo.mark_deleted(&mut tx, &[block_id]).await?, 1);
        tx.commit().await?;
        let error = reader
            .scan(pinned_one)
            .await
            .expect_err("pinned epoch with deleted block must fail");
        assert_eq!(error.code(), "hybrid.manifest_block_unavailable");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn text_filters_use_bytewise_c_collation() -> TestResult {
    with_db(async move |pool| {
        let collate: String = sqlx::query_scalar(
            "SELECT datcollate::text FROM pg_database WHERE datname = current_database()",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            !matches!(collate.as_str(), "C" | "POSIX"),
            "test database must use a non-C collation, got {collate}"
        );

        let base = base_time();
        let mut envelopes = Vec::new();
        for (index, offset, customer) in [
            (850_u64, 10_i64, "cust-a"),
            (851, 20, "cust-A"),
            (852, 30, "cust-B"),
        ] {
            let seed = seed(
                index,
                base + Duration::seconds(offset),
                "page_view",
                customer,
                "http",
                json!({"index": index}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes, window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.0, &[block_id]).await?;
        let reader = HybridEventReader::new(pool.clone());

        let mut range = EventQuery::default();
        range.filter = Some(FilterExpr::Range {
            column: "customer_id".to_string(),
            min: Some(json!("cust-A")),
            max: Some(json!("cust-a")),
        });
        let stream = reader.scan(range).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(850), event_uuid(851), event_uuid(852)]
        );
        let trace = stream.trace();
        assert_eq!(trace.block_rows_scanned, 3);
        assert_eq!(trace.log_rows_scanned, 3);
        assert_eq!(trace.duplicates_deduped, 3);

        let mut exact = EventQuery::default();
        exact.customer_id = Some("cust-a".to_string());
        let stream = reader.scan(exact).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(850)]
        );
        let trace = stream.trace();
        assert_eq!(trace.block_rows_scanned, 3);
        assert_eq!(trace.log_rows_scanned, 1);
        assert_eq!(trace.duplicates_deduped, 1);
        Ok(())
    })
    .await
}

struct SlowTombstoneFilter;

impl ErasureTombstoneFilter for SlowTombstoneFilter {
    fn is_erased(&self, _event_id: Uuid, _customer_id: Option<&str>) -> bool {
        std::thread::sleep(StdDuration::from_millis(25));
        false
    }
}

struct CancellingTombstoneFilter(CancellationToken);

impl ErasureTombstoneFilter for CancellingTombstoneFilter {
    fn is_erased(&self, _event_id: Uuid, _customer_id: Option<&str>) -> bool {
        self.0.cancel();
        false
    }
}

#[tokio::test]
async fn early_stop_and_reader_budgets_are_enforced() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let mut envelopes = Vec::new();
        for (index, offset) in [(880_u64, 10_i64), (881, 20), (882, 30)] {
            let seed = seed(
                index,
                base + Duration::seconds(offset),
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"index": index}),
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes, window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            window,
            window.1,
            &[block_id],
        )
        .await?;

        let mut query = EventQuery::default();
        query.limit = Some(1);
        let reader = HybridEventReader::new(pool.clone());
        let stream = reader.scan(query.clone()).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(880));
        assert_eq!(stream.trace().block_rows_scanned, 3);
        assert!(stream.trace().limit_applied);

        let early = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                early_stop: true,
                ..HybridReaderOptions::default()
            },
        );
        let stream = early.scan(query).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(880));
        assert_eq!(stream.trace().block_rows_scanned, 2);
        assert!(stream.trace().limit_applied);

        let too_small_block = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                max_block_bytes: 16,
                ..HybridReaderOptions::default()
            },
        );
        let error = too_small_block
            .scan(EventQuery::default())
            .await
            .expect_err("block bytes budget must reject");
        assert_eq!(error.code(), "hybrid.block_limit_exceeded");

        let too_small_uncompressed = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                max_uncompressed_block_bytes: 1,
                ..HybridReaderOptions::default()
            },
        );
        let error = too_small_uncompressed
            .scan(EventQuery::default())
            .await
            .expect_err("uncompressed block budget must reject");
        assert_eq!(error.code(), "hybrid.block_limit_exceeded");

        let too_small_result = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                max_result_bytes: 1,
                ..HybridReaderOptions::default()
            },
        );
        let error = too_small_result
            .scan(EventQuery::default())
            .await
            .expect_err("result bytes budget must reject");
        assert_eq!(error.code(), "hybrid.result_too_large");

        let tiny_rows = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                max_scanned_rows_per_source: 1,
                ..HybridReaderOptions::default()
            },
        );
        let error = tiny_rows
            .scan(EventQuery::default())
            .await
            .expect_err("block row budget must reject");
        assert_eq!(error.code(), "hybrid.scan_limit_exceeded");

        let batched = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                block_batch_rows: 1,
                ..HybridReaderOptions::default()
            },
        );
        let stream = batched.scan(EventQuery::default()).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(880), event_uuid(881), event_uuid(882)]
        );

        let expected = hex::encode(built.meta.schema_fingerprint);
        let mut replacement = expected.clone().into_bytes();
        replacement[0] = if replacement[0] == b'0' { b'1' } else { b'0' };
        let tampered = tamper_footer_value(
            &built.bytes,
            "open_engage.schema_fingerprint",
            expected.as_bytes(),
            &replacement,
        );
        replace_block_bytes(&pool, block_id, &tampered).await?;
        let error = reader
            .scan(EventQuery::default())
            .await
            .expect_err("tampered schema fingerprint must fail");
        assert_eq!(error.code(), "hybrid.invalid_block_schema");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn log_budgets_duplicate_rows_and_control_are_enforced() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        for (index, offset) in [(890_u64, 10_i64), (891, 20)] {
            let seed = seed(
                index,
                base + Duration::seconds(offset),
                "page_view",
                &format!("cust-{index}"),
                "http",
                json!({"index": index}),
            );
            insert_seed(&pool, &seed).await?;
        }
        let reader = HybridEventReader::new(pool.clone());

        let row_budget = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                max_scanned_rows_per_source: 1,
                ..HybridReaderOptions::default()
            },
        );
        let error = row_budget
            .scan(EventQuery::default())
            .await
            .expect_err("log row budget must reject");
        assert_eq!(error.code(), "hybrid.scan_limit_exceeded");

        let result_budget = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                max_result_bytes: 1,
                ..HybridReaderOptions::default()
            },
        );
        let error = result_budget
            .scan(EventQuery::default())
            .await
            .expect_err("log result budget must reject");
        assert_eq!(error.code(), "hybrid.result_too_large");

        let token = CancellationToken::new();
        let cancelling = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                tombstone_filter: Some(Arc::new(CancellingTombstoneFilter(token.clone()))),
                cancellation: token,
                ..HybridReaderOptions::default()
            },
        );
        let error = cancelling
            .scan(EventQuery::default())
            .await
            .expect_err("cancelled token must abort the scan");
        assert_eq!(error.code(), "hybrid.cancelled");

        let slow = HybridEventReader::with_options(
            pool.clone(),
            HybridReaderOptions {
                tombstone_filter: Some(Arc::new(SlowTombstoneFilter)),
                timeout: Some(StdDuration::from_millis(5)),
                ..HybridReaderOptions::default()
            },
        );
        let error = slow
            .scan(EventQuery::default())
            .await
            .expect_err("slow hook must hit the timeout");
        assert_eq!(error.code(), "hybrid.timeout");

        for offset in [10_i64, 20] {
            let mut tx = pool.begin().await?;
            ingestion::insert_event(
                &mut tx,
                base + Duration::seconds(offset),
                event_uuid(960),
                "cust-960",
                "page_view",
                &json!({"offset": offset}),
                Some("msg-960"),
                Some("anon-960"),
                "http",
            )
            .await?;
            tx.commit().await?;
        }
        let error = reader
            .scan(EventQuery::default())
            .await
            .expect_err("duplicate event_id in the log must fail");
        assert_eq!(error.code(), "hybrid.duplicate_source_row");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn nullable_all_null_stats_and_meta_stats_tamper_are_checked() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let reader = HybridEventReader::new(pool.clone());

        let no_customer = envelope_without_customer(870, base + Duration::seconds(10));
        let built = encode_block(&[no_customer], window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.1, &[block_id]).await?;
        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].customer_id, None);
        let mut customer = EventQuery::default();
        customer.customer_id = Some("cust-missing".to_string());
        let stream = reader.scan(customer).await?;
        assert!(stream.events().is_empty());
        assert_eq!(stream.trace().pruned_blocks, 1);
        assert_eq!(stream.trace().scanned_blocks, 0);
        Ok(())
    })
    .await?;

    with_db(async move |pool| {
        let base = base_time();
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let seed = seed(
            871,
            base + Duration::seconds(10),
            "page_view",
            "cust-871",
            "http",
            json!({"index": 871}),
        );
        let envelope = insert_seed(&pool, &seed).await?;
        let built = encode_block(&[envelope], window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.1, &[block_id]).await?;
        let mut stats = built.meta.stats.clone();
        stats["columns"]["customer_id"]["min"] = json!("zzz");
        stats["columns"]["customer_id"]["max"] = json!("zzz");
        sqlx::query("UPDATE events.event_blocks SET stats = $1 WHERE block_id = $2")
            .bind(&stats)
            .bind(block_id)
            .execute(&pool)
            .await?;
        let reader = HybridEventReader::new(pool.clone());
        let mut query = EventQuery::default();
        query.customer_id = Some("cust-871".to_string());
        let error = reader
            .scan(query)
            .await
            .expect_err("meta stats disagreeing with the footer must fail");
        assert_eq!(error.code(), "hybrid.stats_mismatch");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn properties_use_canonical_equality_across_log_and_block() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let mut envelopes = Vec::new();
        for (index, offset, properties) in [
            (853_u64, 10_i64, json!({"n": 1.0})),
            (854, 20, json!({"n": 2})),
        ] {
            let seed = seed(
                index,
                base + Duration::seconds(offset),
                "page_view",
                &format!("cust-{index}"),
                "http",
                properties,
            );
            envelopes.push(insert_seed(&pool, &seed).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&envelopes, window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(&repo, &pool, "dataset", window, window.0, &[block_id]).await?;

        let reader = HybridEventReader::new(pool.clone());
        let mut query = EventQuery::default();
        query.filter = Some(FilterExpr::Eq {
            column: "properties".to_string(),
            value: json!({"n": 1}),
        });
        let stream = reader.scan(query).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(853)]
        );
        assert_eq!(stream.events()[0].properties, Some(json!({"n": 1})));
        let trace = stream.trace();
        assert_eq!(trace.block_rows_scanned, 2);
        assert_eq!(trace.log_rows_scanned, 2);
        assert_eq!(trace.duplicates_deduped, 1);
        Ok(())
    })
    .await
}

#[derive(Default)]
struct CapturedSpan {
    name: String,
    fields: BTreeMap<String, String>,
}

#[derive(Default)]
struct CaptureState {
    next_id: u64,
    spans: BTreeMap<u64, CapturedSpan>,
    events: Vec<(Level, String, BTreeMap<String, String>)>,
}

#[derive(Clone, Default)]
struct CaptureSubscriber {
    state: Arc<Mutex<CaptureState>>,
}

struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

impl Visit for FieldVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl CaptureSubscriber {
    fn spans(&self) -> Vec<(String, BTreeMap<String, String>)> {
        self.state
            .lock()
            .unwrap()
            .spans
            .values()
            .map(|span| (span.name.clone(), span.fields.clone()))
            .collect()
    }

    fn events(&self) -> Vec<(Level, String, BTreeMap<String, String>)> {
        self.state.lock().unwrap().events.clone()
    }

    fn clear(&self) {
        let mut state = self.state.lock().unwrap();
        state.spans.clear();
        state.events.clear();
    }
}

impl Subscriber for CaptureSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.name() == "hybrid.scan" || metadata.target() == "open_engage_storage::hybrid"
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let mut state = self.state.lock().unwrap();
        state.next_id += 1;
        let id = state.next_id;
        let mut fields = BTreeMap::new();
        attrs.values().record(&mut FieldVisitor(&mut fields));
        state.spans.insert(
            id,
            CapturedSpan {
                name: attrs.metadata().name().to_string(),
                fields,
            },
        );
        Id::from_u64(id)
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        let mut state = self.state.lock().unwrap();
        if let Some(captured) = state.spans.get_mut(&span.into_u64()) {
            values.record(&mut FieldVisitor(&mut captured.fields));
        }
    }

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = BTreeMap::new();
        event.record(&mut FieldVisitor(&mut fields));
        let level = *event.metadata().level();
        self.state.lock().unwrap().events.push((
            level,
            event.metadata().target().to_string(),
            fields,
        ));
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[tokio::test(flavor = "current_thread")]
async fn scan_emits_sanitized_span_and_error_events() -> TestResult {
    with_db(async move |pool| {
        let capture = CaptureSubscriber::default();
        let _guard = tracing::subscriber::set_default(capture.clone());
        let base = base_time();
        let seed = seed(
            890,
            base + Duration::seconds(10),
            "page_view",
            "cust-secret",
            "http",
            json!({"secret": "top-secret"}),
        );
        insert_seed(&pool, &seed).await?;
        let reader = HybridEventReader::new(pool.clone());
        let stream = reader.scan(EventQuery::default()).await?;
        assert_eq!(stream.events().len(), 1);
        let spans = capture.spans();
        let (name, fields) = spans.last().expect("scan span captured");
        assert_eq!(name, "hybrid.scan");
        assert_eq!(fields.get("operation").map(String::as_str), Some("scan"));
        assert_eq!(fields.get("log_only").map(String::as_str), Some("false"));
        assert_eq!(fields.get("log_rows_scanned").map(String::as_str), Some("1"));
        assert_eq!(fields.get("results_returned").map(String::as_str), Some("1"));
        assert_eq!(fields.get("limit_applied").map(String::as_str), Some("false"));
        assert!(!fields.contains_key("error_code"));

        capture.clear();
        let error = reader
            .scan(EventQuery {
                limit: Some(0),
                ..EventQuery::default()
            })
            .await
            .expect_err("invalid limit must fail");
        assert_eq!(error.code(), "hybrid.invalid_limit");
        let spans = capture.spans();
        let (_, fields) = spans.last().expect("error span captured");
        assert_eq!(
            fields.get("error_code").map(String::as_str),
            Some("hybrid.invalid_limit")
        );
        assert_eq!(fields.get("retryable").map(String::as_str), Some("false"));
        assert_eq!(fields.get("operation").map(String::as_str), Some("scan"));
        let events = capture.events();
        let (level, target, event_fields) = events
            .iter()
            .find(|(_, _, fields)| {
                fields.get("error_code").map(String::as_str) == Some("hybrid.invalid_limit")
            })
            .expect("warn event captured");
        assert_eq!(*level, Level::WARN);
        assert_eq!(target, "open_engage_storage::hybrid");
        assert_eq!(
            event_fields.get("operation").map(String::as_str),
            Some("scan")
        );

        let captured = format!("{:?} {:?}", capture.spans(), capture.events());
        let uuid_text = event_uuid(890).to_string();
        let uuid_hex = hex::encode(event_uuid(890).as_bytes());
        for secret in [
            "cust-secret",
            "top-secret",
            uuid_text.as_str(),
            uuid_hex.as_str(),
        ] {
            assert!(!captured.contains(secret), "trace leaked {secret}");
        }
        Ok(())
    })
    .await
}

#[derive(Deserialize)]
struct OracleFixture {
    base_time: String,
    sealed_indices: Vec<u64>,
    deleted_log_indices: Vec<u64>,
    cutoff_offset_seconds: i64,
    row_group_rows: usize,
    events: Vec<OracleEvent>,
    point: Vec<OraclePoint>,
    timeline: Vec<OracleTimeline>,
    analytical: Vec<OracleQuery>,
    count_estimates: Vec<OracleCount>,
}

#[derive(Deserialize)]
struct OracleEvent {
    index: u64,
    offset_seconds: i64,
    event_type: String,
    customer_id: String,
    anonymous_id: String,
    message_id: String,
    source: String,
    properties: Value,
}

#[derive(Deserialize)]
struct OraclePoint {
    event_id_index: u64,
    expected_index: Option<u64>,
}

#[derive(Deserialize)]
struct OracleTimeline {
    name: String,
    customer_id: String,
    time_range_offsets: [i64; 2],
    limit: Option<u64>,
    expected_indices: Vec<u64>,
}

#[derive(Deserialize)]
struct OracleQuery {
    name: String,
    time_range_offsets: Option<[i64; 2]>,
    customer_id: Option<String>,
    event_types: Vec<String>,
    filter: Option<Value>,
    projection: Option<Vec<String>>,
    limit: Option<u64>,
    expected_indices: Vec<u64>,
    expected_limit_applied: Option<bool>,
}

#[derive(Deserialize)]
struct OracleCount {
    name: String,
    time_range_offsets: Option<[i64; 2]>,
    customer_id: Option<String>,
    event_types: Vec<String>,
    filter: Option<Value>,
    limit: Option<u64>,
    expected_estimated_rows: u64,
    expected_capped: bool,
    expected_exact: bool,
    expected_log_rows_counted: Option<u64>,
    expected_block_rows_counted: Option<u64>,
    expected_overlap_rows_counted: Option<u64>,
}

fn parse_filter(value: &Value) -> FilterExpr {
    if let Some(terms) = value.get("and").and_then(Value::as_array) {
        return FilterExpr::And(terms.iter().map(parse_filter).collect());
    }
    let column = value
        .get("column")
        .and_then(Value::as_str)
        .expect("filter column")
        .to_string();
    if let Some(eq) = value.get("eq") {
        return FilterExpr::Eq {
            column,
            value: eq.clone(),
        };
    }
    if let Some(range) = value.get("range") {
        return FilterExpr::Range {
            column,
            min: range.get("min").cloned(),
            max: range.get("max").cloned(),
        };
    }
    panic!("unsupported oracle filter {value}");
}

fn fixture_query(
    base: DateTime<Utc>,
    time_range_offsets: Option<[i64; 2]>,
    customer_id: Option<String>,
    event_types: Vec<String>,
    filter: Option<Value>,
    projection: Option<Vec<String>>,
    limit: Option<u64>,
) -> EventQuery {
    EventQuery {
        time_range: time_range_offsets.map(|[start, end]| {
            (
                base + Duration::seconds(start),
                base + Duration::seconds(end),
            )
        }),
        customer_id,
        event_types,
        filter: filter.as_ref().map(parse_filter),
        projection: projection
            .map(ColumnProjection::Columns)
            .unwrap_or(ColumnProjection::All),
        limit,
        snapshot: None,
    }
}

#[tokio::test]
async fn oracle_fixture_point_timeline_and_analytical_accuracy() -> TestResult {
    with_db(async move |pool| {
        let fixture: OracleFixture = serde_json::from_str(include_str!(
            "../../testkit/fixtures/hybrid/reader_oracle.json"
        ))?;
        let base = DateTime::parse_from_rfc3339(&fixture.base_time)?.with_timezone(&Utc);
        let mut envelopes: BTreeMap<u64, EventEnvelope> = BTreeMap::new();
        for item in &fixture.events {
            let seed = Seed {
                index: item.index,
                occurred_at: base + Duration::seconds(item.offset_seconds),
                event_type: item.event_type.clone(),
                customer_id: item.customer_id.clone(),
                anonymous_id: Some(item.anonymous_id.clone()),
                message_id: Some(item.message_id.clone()),
                source: item.source.clone(),
                properties: item.properties.clone(),
            };
            let env = insert_seed(&pool, &seed).await?;
            envelopes.insert(item.index, env);
        }
        let sealed: Vec<EventEnvelope> = fixture
            .sealed_indices
            .iter()
            .map(|index| envelopes[index].clone())
            .collect();
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&sealed, window, fixture.row_group_rows);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        let cutoff = base + Duration::seconds(fixture.cutoff_offset_seconds);
        publish_blocks(&repo, &pool, "dataset", window, cutoff, &[block_id]).await?;
        delete_log_rows(&pool, &fixture.deleted_log_indices).await?;

        let reader = HybridEventReader::new(pool.clone());
        for point in &fixture.point {
            let event = reader.point(event_uuid(point.event_id_index)).await?;
            match point.expected_index {
                Some(index) => {
                    let event = event.expect("point event found");
                    assert_projected_event(&event, &envelopes[&index], None);
                }
                None => assert!(event.is_none()),
            }
        }

        for timeline in &fixture.timeline {
            let stream = reader
                .timeline(
                    timeline.customer_id.clone(),
                    (
                        base + Duration::seconds(timeline.time_range_offsets[0]),
                        base + Duration::seconds(timeline.time_range_offsets[1]),
                    ),
                    timeline.limit,
                )
                .await?;
            let expected: Vec<Uuid> = timeline
                .expected_indices
                .iter()
                .map(|index| event_uuid(*index))
                .collect();
            assert_eq!(
                stream
                    .events()
                    .iter()
                    .map(|event| event.event_id)
                    .collect::<Vec<_>>(),
                expected,
                "timeline {}",
                timeline.name
            );
            for (event, index) in stream.events().iter().zip(&timeline.expected_indices) {
                assert_projected_event(event, &envelopes[index], None);
            }
        }

        for oracle in &fixture.analytical {
            let query = fixture_query(
                base,
                oracle.time_range_offsets,
                oracle.customer_id.clone(),
                oracle.event_types.clone(),
                oracle.filter.clone(),
                oracle.projection.clone(),
                oracle.limit,
            );
            let requested = oracle.projection.clone();
            let stream = reader.scan(query).await?;
            let expected: Vec<Uuid> = oracle
                .expected_indices
                .iter()
                .map(|index| event_uuid(*index))
                .collect();
            assert_eq!(
                stream
                    .events()
                    .iter()
                    .map(|event| event.event_id)
                    .collect::<Vec<_>>(),
                expected,
                "analytical {}",
                oracle.name
            );
            for (event, index) in stream.events().iter().zip(&oracle.expected_indices) {
                assert_projected_event(event, &envelopes[index], requested.as_deref());
            }
            assert_eq!(
                stream.trace().results_returned,
                oracle.expected_indices.len() as u64,
                "analytical {} returned count",
                oracle.name
            );
            assert_eq!(
                stream.trace().limit_applied,
                oracle.expected_limit_applied.unwrap_or(false),
                "analytical {} limit_applied",
                oracle.name
            );
        }

        for oracle in &fixture.count_estimates {
            let query = fixture_query(
                base,
                oracle.time_range_offsets,
                oracle.customer_id.clone(),
                oracle.event_types.clone(),
                oracle.filter.clone(),
                None,
                oracle.limit,
            );
            let estimate: CountEstimate = reader.count_estimate(&query).await?;
            assert_eq!(
                estimate.estimated_rows, oracle.expected_estimated_rows,
                "count {} estimated",
                oracle.name
            );
            assert_eq!(
                estimate.capped, oracle.expected_capped,
                "count {}",
                oracle.name
            );
            assert_eq!(
                estimate.exact, oracle.expected_exact,
                "count {}",
                oracle.name
            );
            if let Some(expected) = oracle.expected_log_rows_counted {
                assert_eq!(
                    estimate.log_rows_counted, expected,
                    "count {} log_rows_counted",
                    oracle.name
                );
            }
            if let Some(expected) = oracle.expected_block_rows_counted {
                assert_eq!(
                    estimate.block_rows_counted, expected,
                    "count {} block_rows_counted",
                    oracle.name
                );
            }
            if let Some(expected) = oracle.expected_overlap_rows_counted {
                assert_eq!(
                    estimate.overlap_rows_counted, expected,
                    "count {} overlap_rows_counted",
                    oracle.name
                );
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reader_preserves_identity_and_consent_semantics() -> TestResult {
    with_db(async move |pool| {
        let base = base_time();
        let seeds = vec![
            Seed {
                index: 700,
                occurred_at: base + Duration::seconds(10),
                event_type: "page_view".to_string(),
                customer_id: "cust-a".to_string(),
                anonymous_id: Some("shared-anon".to_string()),
                message_id: Some("msg-700".to_string()),
                source: "http".to_string(),
                properties: json!({"consent": {"marketing": true}}),
            },
            Seed {
                index: 701,
                occurred_at: base + Duration::seconds(20),
                event_type: "page_view".to_string(),
                customer_id: "cust-b".to_string(),
                anonymous_id: Some("shared-anon".to_string()),
                message_id: Some("msg-701".to_string()),
                source: "sdk".to_string(),
                properties: json!({"consent": {"marketing": false}}),
            },
            Seed {
                index: 702,
                occurred_at: base + Duration::seconds(30),
                event_type: "order_completed".to_string(),
                customer_id: "cust-a".to_string(),
                anonymous_id: None,
                message_id: None,
                source: "batch".to_string(),
                properties: json!({}),
            },
            Seed {
                index: 703,
                occurred_at: base + Duration::seconds(40),
                event_type: "page_view".to_string(),
                customer_id: "cust-a".to_string(),
                anonymous_id: Some("anon-703".to_string()),
                message_id: Some("msg-703".to_string()),
                source: "http".to_string(),
                properties: json!({"consent": {"marketing": true}}),
            },
        ];
        let mut envelopes = Vec::new();
        for item in &seeds {
            envelopes.push(insert_seed(&pool, item).await?);
        }
        let window = (base, base + Duration::seconds(120));
        let repo = PgBlockRepo::new(pool.clone());
        let built = encode_block(&[envelopes[0].clone(), envelopes[2].clone()], window, 1000);
        let block_id = built.meta.block_id;
        stage_block(&repo, &pool, &built).await?;
        publish_blocks(
            &repo,
            &pool,
            "dataset",
            window,
            base + Duration::seconds(15),
            &[block_id],
        )
        .await?;
        delete_log_rows(&pool, &[700, 702]).await?;

        let reader = HybridEventReader::new(pool.clone());
        let mut customer_a = EventQuery::default();
        customer_a.customer_id = Some("cust-a".to_string());
        let stream = reader.scan(customer_a).await?;
        assert_eq!(
            stream
                .events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![event_uuid(700), event_uuid(702), event_uuid(703)]
        );
        for event in stream.events() {
            let env = envelopes
                .iter()
                .find(|env| env.event_id.as_uuid() == event.event_id)
                .unwrap();
            assert_projected_event(event, env, None);
        }
        assert_eq!(
            stream.events()[0].anonymous_id.as_deref(),
            Some("shared-anon")
        );
        assert_eq!(stream.events()[0].customer_id.as_deref(), Some("cust-a"));
        assert_eq!(stream.events()[1].anonymous_id, None);
        assert_eq!(stream.events()[1].message_id, None);
        assert_eq!(
            stream.events()[0].properties,
            Some(json!({"consent": {"marketing": true}}))
        );
        assert_eq!(stream.events()[1].properties, Some(json!({})));

        let mut customer_b = EventQuery::default();
        customer_b.customer_id = Some("cust-b".to_string());
        let stream = reader.scan(customer_b).await?;
        assert_eq!(stream.events().len(), 1);
        assert_eq!(stream.events()[0].event_id, event_uuid(701));
        assert_eq!(stream.events()[0].customer_id.as_deref(), Some("cust-b"));
        assert_eq!(
            stream.events()[0].anonymous_id.as_deref(),
            Some("shared-anon")
        );
        assert_eq!(
            stream.events()[0].properties,
            Some(json!({"consent": {"marketing": false}}))
        );

        let all = reader.scan(EventQuery::default()).await?;
        assert_eq!(
            all.events()
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![
                event_uuid(700),
                event_uuid(701),
                event_uuid(702),
                event_uuid(703)
            ]
        );
        Ok(())
    })
    .await
}

//! ID-001 incremental and rebuildable customer projections.
//!
//! Feature values are deterministic functions of a canonical merge group's
//! events (log + visible manifest blocks via the STO-004 hybrid reader), so
//! incremental ingest updates and full rebuilds produce identical values.
//! Projections are additive and are never consulted for eligibility.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, SecondsFormat, Utc};
use open_engage_formats::ColumnProjection;
use serde_json::{json, Value};
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

use crate::hybrid::{EventQuery, HybridEventReader, ProjectedEvent, MAX_SCAN_LIMIT};
use crate::identity;
use crate::{Result, StorageError};

pub const FEATURE_EVENT_COUNT: &str = "event_count";
pub const FEATURE_FIRST_SEEN_AT: &str = "first_seen_at";
pub const FEATURE_LAST_SEEN_AT: &str = "last_seen_at";
pub const FEATURE_EVENT_TYPES: &str = "event_types";

pub const FEATURE_KEYS: [&str; 4] = [
    FEATURE_EVENT_COUNT,
    FEATURE_FIRST_SEEN_AT,
    FEATURE_LAST_SEEN_AT,
    FEATURE_EVENT_TYPES,
];

#[derive(Debug, Clone, PartialEq)]
pub struct CustomerFeatures {
    pub customer_id: String,
    pub event_count: i64,
    pub first_seen_at: Option<DateTime<Utc>>,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub event_types: BTreeMap<String, i64>,
    pub source_watermark: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CustomerFeatureRow {
    pub customer_id: String,
    pub feature_key: String,
    pub value: Value,
    pub computed_at: DateTime<Utc>,
    pub source_watermark: Option<DateTime<Utc>>,
}

fn format_ts(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn parse_ts(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

fn advisory_lock_sql() -> &'static str {
    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
}

fn feature_lock_key(customer_id: &str) -> String {
    format!("identity:customer_features:{customer_id}")
}

fn compute_features(customer_id: &str, events: &[ProjectedEvent]) -> CustomerFeatures {
    let mut first: Option<DateTime<Utc>> = None;
    let mut last: Option<DateTime<Utc>> = None;
    let mut types: BTreeMap<String, i64> = BTreeMap::new();
    for event in events {
        first = Some(match first {
            Some(current) => current.min(event.occurred_at),
            None => event.occurred_at,
        });
        last = Some(match last {
            Some(current) => current.max(event.occurred_at),
            None => event.occurred_at,
        });
        let key = event.event_type.clone().unwrap_or_default();
        *types.entry(key).or_insert(0) += 1;
    }
    CustomerFeatures {
        customer_id: customer_id.to_string(),
        event_count: events.len() as i64,
        first_seen_at: first,
        last_seen_at: last,
        event_types: types,
        source_watermark: last,
    }
}

async fn insert_feature_row(
    conn: &mut PgConnection,
    customer_id: &str,
    feature_key: &str,
    value: &Value,
    watermark: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO identity.customer_features \
         (customer_id, feature_key, value, computed_at, source_watermark) \
         VALUES ($1, $2, $3, clock_timestamp(), $4)",
    )
    .bind(customer_id)
    .bind(feature_key)
    .bind(value)
    .bind(watermark)
    .execute(conn)
    .await?;
    Ok(())
}

async fn write_features(conn: &mut PgConnection, features: &CustomerFeatures) -> Result<()> {
    if features.event_count == 0 && features.event_types.is_empty() {
        return Ok(());
    }
    let first = features.first_seen_at.map(format_ts);
    let last = features.last_seen_at.map(format_ts);
    let types: serde_json::Map<String, Value> = features
        .event_types
        .iter()
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
    insert_feature_row(
        conn,
        &features.customer_id,
        FEATURE_EVENT_COUNT,
        &json!(features.event_count),
        features.source_watermark,
    )
    .await?;
    if let Some(first) = first {
        insert_feature_row(
            conn,
            &features.customer_id,
            FEATURE_FIRST_SEEN_AT,
            &Value::String(first),
            features.source_watermark,
        )
        .await?;
    }
    if let Some(last) = last {
        insert_feature_row(
            conn,
            &features.customer_id,
            FEATURE_LAST_SEEN_AT,
            &Value::String(last),
            features.source_watermark,
        )
        .await?;
    }
    insert_feature_row(
        conn,
        &features.customer_id,
        FEATURE_EVENT_TYPES,
        &Value::Object(types),
        features.source_watermark,
    )
    .await?;
    Ok(())
}

/// Incremental hook: update canonical customer features from one accepted
/// event inside the caller's transaction. Idempotent per event insert.
pub async fn record_customer_event(
    conn: &mut PgConnection,
    user_id: &str,
    event_type: &str,
    occurred_at: DateTime<Utc>,
) -> Result<()> {
    let lock_key = feature_lock_key(user_id);
    sqlx::query(advisory_lock_sql())
        .bind(&lock_key)
        .execute(&mut *conn)
        .await?;
    let stamp = format_ts(occurred_at);

    sqlx::query(
        "INSERT INTO identity.customer_features \
         (customer_id, feature_key, value, computed_at, source_watermark) \
         VALUES ($1, 'event_count', '1'::jsonb, clock_timestamp(), $2) \
         ON CONFLICT (customer_id, feature_key) DO UPDATE SET \
           value = to_jsonb(COALESCE((identity.customer_features.value #>> '{}')::bigint, 0) + 1), \
           computed_at = clock_timestamp(), \
           source_watermark = GREATEST( \
             COALESCE(identity.customer_features.source_watermark, EXCLUDED.source_watermark), \
             EXCLUDED.source_watermark)",
    )
    .bind(user_id)
    .bind(occurred_at)
    .execute(&mut *conn)
    .await?;

    sqlx::query(
        "INSERT INTO identity.customer_features \
         (customer_id, feature_key, value, computed_at, source_watermark) \
         VALUES ($1, 'first_seen_at', to_jsonb($2::text), clock_timestamp(), $3) \
         ON CONFLICT (customer_id, feature_key) DO UPDATE SET \
           value = to_jsonb(LEAST(identity.customer_features.value #>> '{}', EXCLUDED.value #>> '{}')), \
           computed_at = clock_timestamp(), \
           source_watermark = GREATEST( \
             COALESCE(identity.customer_features.source_watermark, EXCLUDED.source_watermark), \
             EXCLUDED.source_watermark)",
    )
    .bind(user_id)
    .bind(&stamp)
    .bind(occurred_at)
    .execute(&mut *conn)
    .await?;

    sqlx::query(
        "INSERT INTO identity.customer_features \
         (customer_id, feature_key, value, computed_at, source_watermark) \
         VALUES ($1, 'last_seen_at', to_jsonb($2::text), clock_timestamp(), $3) \
         ON CONFLICT (customer_id, feature_key) DO UPDATE SET \
           value = to_jsonb(GREATEST(identity.customer_features.value #>> '{}', EXCLUDED.value #>> '{}')), \
           computed_at = clock_timestamp(), \
           source_watermark = GREATEST( \
             COALESCE(identity.customer_features.source_watermark, EXCLUDED.source_watermark), \
             EXCLUDED.source_watermark)",
    )
    .bind(user_id)
    .bind(&stamp)
    .bind(occurred_at)
    .execute(&mut *conn)
    .await?;

    sqlx::query(
        "INSERT INTO identity.customer_features \
         (customer_id, feature_key, value, computed_at, source_watermark) \
         VALUES ($1, 'event_types', jsonb_build_object($2::text, 1), clock_timestamp(), $3) \
         ON CONFLICT (customer_id, feature_key) DO UPDATE SET \
           value = identity.customer_features.value || jsonb_build_object( \
             $2::text, \
             COALESCE((identity.customer_features.value ->> $2::text)::bigint, 0) + 1), \
           computed_at = clock_timestamp(), \
           source_watermark = GREATEST( \
             COALESCE(identity.customer_features.source_watermark, EXCLUDED.source_watermark), \
             EXCLUDED.source_watermark)",
    )
    .bind(user_id)
    .bind(event_type)
    .bind(occurred_at)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Combine feature rows for merged profiles inside the merge transaction so
/// the canonical customer immediately reflects the whole merge group.
pub async fn merge_customer_features(
    conn: &mut PgConnection,
    from_ids: &[String],
    to_id: &str,
) -> Result<()> {
    let mut ids: Vec<String> = from_ids
        .iter()
        .filter(|id| id.as_str() != to_id)
        .cloned()
        .collect();
    ids.push(to_id.to_string());
    ids.sort();
    ids.dedup();
    for id in &ids {
        let lock_key = feature_lock_key(id);
        sqlx::query(advisory_lock_sql())
            .bind(&lock_key)
            .execute(&mut *conn)
            .await?;
    }

    let rows: Vec<(String, Value, Option<DateTime<Utc>>)> = sqlx::query_as(
        "SELECT feature_key, value, source_watermark \
         FROM identity.customer_features WHERE customer_id = ANY($1::text[])",
    )
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }

    let mut event_count: Option<i64> = None;
    let mut first: Option<String> = None;
    let mut last: Option<String> = None;
    let mut event_types: BTreeMap<String, i64> = BTreeMap::new();
    let mut watermark: Option<DateTime<Utc>> = None;
    for (key, value, row_watermark) in &rows {
        watermark = match (watermark, row_watermark) {
            (Some(current), Some(incoming)) => Some(current.max(*incoming)),
            (None, Some(incoming)) => Some(*incoming),
            (Some(current), None) => Some(current),
            (None, None) => None,
        };
        match key.as_str() {
            FEATURE_EVENT_COUNT => {
                let count = value
                    .as_i64()
                    .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
                    .unwrap_or(0);
                event_count = Some(event_count.unwrap_or(0) + count);
            }
            FEATURE_FIRST_SEEN_AT => {
                if let Some(ts) = value.as_str() {
                    first = Some(match first {
                        Some(current) if current.as_str() <= ts => current,
                        _ => ts.to_string(),
                    });
                }
            }
            FEATURE_LAST_SEEN_AT => {
                if let Some(ts) = value.as_str() {
                    last = Some(match last {
                        Some(current) if current.as_str() >= ts => current,
                        _ => ts.to_string(),
                    });
                }
            }
            FEATURE_EVENT_TYPES => {
                if let Some(map) = value.as_object() {
                    for (event_type, count) in map {
                        let count = count.as_i64().unwrap_or(0);
                        *event_types.entry(event_type.clone()).or_insert(0) += count;
                    }
                }
            }
            _ => {}
        }
    }

    sqlx::query("DELETE FROM identity.customer_features WHERE customer_id = ANY($1::text[])")
        .bind(&ids)
        .execute(&mut *conn)
        .await?;

    let features = CustomerFeatures {
        customer_id: to_id.to_string(),
        event_count: event_count.unwrap_or(0),
        first_seen_at: first.as_deref().and_then(parse_ts),
        last_seen_at: last.as_deref().and_then(parse_ts),
        event_types,
        source_watermark: watermark,
    };
    write_features(conn, &features).await?;
    Ok(())
}

pub async fn delete_customer_features(
    conn: &mut PgConnection,
    customer_ids: &[String],
) -> Result<i64> {
    if customer_ids.is_empty() {
        return Ok(0);
    }
    let res =
        sqlx::query("DELETE FROM identity.customer_features WHERE customer_id = ANY($1::text[])")
            .bind(customer_ids)
            .execute(conn)
            .await?;
    Ok(res.rows_affected() as i64)
}

type CustomerFeatureTuple = (String, String, Value, DateTime<Utc>, Option<DateTime<Utc>>);

pub async fn read_customer_features(
    conn: &mut PgConnection,
    customer_id: &str,
) -> Result<Vec<CustomerFeatureRow>> {
    let rows: Vec<CustomerFeatureTuple> = sqlx::query_as(
        "SELECT customer_id, feature_key, value, computed_at, source_watermark \
             FROM identity.customer_features WHERE customer_id = $1 \
             ORDER BY feature_key",
    )
    .bind(customer_id)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| CustomerFeatureRow {
            customer_id: r.0,
            feature_key: r.1,
            value: r.2,
            computed_at: r.3,
            source_watermark: r.4,
        })
        .collect())
}

fn map_features(customer_id: &str, rows: &[CustomerFeatureRow]) -> CustomerFeatures {
    let mut features = CustomerFeatures {
        customer_id: customer_id.to_string(),
        event_count: 0,
        first_seen_at: None,
        last_seen_at: None,
        event_types: BTreeMap::new(),
        source_watermark: None,
    };
    for row in rows {
        features.source_watermark = match (features.source_watermark, row.source_watermark) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (None, Some(b)) => Some(b),
            (Some(a), None) => Some(a),
            (None, None) => None,
        };
        match row.feature_key.as_str() {
            FEATURE_EVENT_COUNT => {
                features.event_count = row.value.as_i64().unwrap_or(0);
            }
            FEATURE_FIRST_SEEN_AT => {
                features.first_seen_at = row.value.as_str().and_then(parse_ts);
            }
            FEATURE_LAST_SEEN_AT => {
                features.last_seen_at = row.value.as_str().and_then(parse_ts);
            }
            FEATURE_EVENT_TYPES => {
                if let Some(map) = row.value.as_object() {
                    features.event_types = map
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_i64().unwrap_or(0)))
                        .collect();
                }
            }
            _ => {}
        }
    }
    features
}

/// Rebuild one canonical merge group's features from log + visible blocks.
/// Idempotent; obsolete rows for merged source ids are removed.
pub async fn rebuild_customer_features(
    pool: &PgPool,
    customer_id: &str,
) -> Result<CustomerFeatures> {
    let mut tx = pool.begin().await?;
    let canonical = identity::canonical_user_id(&mut tx, customer_id).await?;
    let lock_key = feature_lock_key(&canonical);
    sqlx::query(advisory_lock_sql())
        .bind(&lock_key)
        .execute(&mut *tx)
        .await?;

    let mut group = identity::merge_group_canonical(&mut tx, &canonical).await?;
    for id in [customer_id, canonical.as_str()] {
        if !group.iter().any(|existing| existing == id) {
            group.push(id.to_string());
        }
    }
    group.sort();
    group.dedup();

    let reader = HybridEventReader::new(pool.clone());
    let projection = ColumnProjection::columns(["event_id", "occurred_at", "event_type"]);
    let mut events: Vec<ProjectedEvent> = Vec::new();
    let mut seen: HashSet<Uuid> = HashSet::new();
    for uid in &group {
        let query = EventQuery {
            customer_id: Some(uid.clone()),
            projection: projection.clone(),
            limit: Some(MAX_SCAN_LIMIT),
            ..Default::default()
        };
        let stream = reader
            .scan(query)
            .await
            .map_err(|error| StorageError::Invalid(format!("projection scan failed: {error}")))?;
        if stream.len() as u64 >= MAX_SCAN_LIMIT {
            // shortcut: single-scan bound is 100k events/customer; upgrade to
            // time-range pagination when a customer exceeds it.
            return Err(StorageError::Invalid(
                "projection scan exceeded event bound".to_string(),
            ));
        }
        for event in stream.into_events() {
            if seen.insert(event.event_id) {
                events.push(event);
            }
        }
    }
    let features = compute_features(&canonical, &events);
    sqlx::query("DELETE FROM identity.customer_features WHERE customer_id = ANY($1::text[])")
        .bind(&group)
        .execute(&mut *tx)
        .await?;
    write_features(&mut tx, &features).await?;
    tx.commit().await?;
    Ok(features)
}

/// Idempotent backfill/rebuild across active canonical profiles (bounded
/// chunks). Returns the number of rebuilt customers.
pub async fn rebuild_all_customer_features(pool: &PgPool) -> Result<usize> {
    const CHUNK: i64 = 500;
    let mut last = String::new();
    let mut rebuilt = 0usize;
    loop {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT user_id FROM identity.profiles \
             WHERE status = 'active' AND user_id > $1 \
             ORDER BY user_id LIMIT $2",
        )
        .bind(&last)
        .bind(CHUNK)
        .fetch_all(pool)
        .await?;
        if ids.is_empty() {
            break;
        }
        for id in &ids {
            rebuild_customer_features(pool, id).await?;
            rebuilt += 1;
        }
        last = ids.last().cloned().unwrap_or_default();
        if (ids.len() as i64) < CHUNK {
            break;
        }
    }
    Ok(rebuilt)
}

pub async fn features_for_customer(
    conn: &mut PgConnection,
    customer_id: &str,
) -> Result<CustomerFeatures> {
    let rows = read_customer_features(&mut *conn, customer_id).await?;
    Ok(map_features(customer_id, &rows))
}

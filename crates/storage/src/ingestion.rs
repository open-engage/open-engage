//! Ingestion storage queries (CARD-003): dedupe ledger, event inserts,
//! strict-schema registry reads, quarantine sink, journey signals and the
//! sharded usage counters.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgConnection;
use sqlx::Row;
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone)]
pub struct EventRow {
    pub occurred_at: DateTime<Utc>,
    pub event_id: Uuid,
    pub user_id: String,
    pub type_: String,
    pub received_at: DateTime<Utc>,
    pub properties: Value,
    pub message_id: Option<String>,
    pub anonymous_id: Option<String>,
    pub source: String,
}

pub async fn now(conn: &mut PgConnection) -> Result<DateTime<Utc>> {
    let row: (DateTime<Utc>,) = sqlx::query_as("SELECT clock_timestamp()")
        .fetch_one(conn)
        .await?;
    Ok(row.0)
}

/// Insert into the dedupe ledger. `ON CONFLICT DO NOTHING` catches both the
/// `event_id` PK and the partial unique index on non-UUID `message_id`.
/// Returns true when the row was inserted (not a duplicate).
pub async fn insert_dedupe(
    conn: &mut PgConnection,
    event_id: Uuid,
    message_id: Option<&str>,
) -> Result<bool> {
    let row = sqlx::query(
        "INSERT INTO events.ingest_dedupe (event_id, message_id) VALUES ($1, $2) \
         ON CONFLICT DO NOTHING RETURNING event_id",
    )
    .bind(event_id)
    .bind(message_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.is_some())
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_event(
    conn: &mut PgConnection,
    occurred_at: DateTime<Utc>,
    event_id: Uuid,
    user_id: &str,
    event_type: &str,
    properties: &Value,
    message_id: Option<&str>,
    anonymous_id: Option<&str>,
    source: &str,
) -> Result<DateTime<Utc>> {
    let row: (DateTime<Utc>,) = sqlx::query_as(
        "INSERT INTO events.events \
         (occurred_at, event_id, user_id, type, properties, message_id, anonymous_id, source) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING received_at",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user_id)
    .bind(event_type)
    .bind(properties)
    .bind(message_id)
    .bind(anonymous_id)
    .bind(source)
    .fetch_one(conn)
    .await?;
    Ok(row.0)
}

/// Active strict schema for an event type: (version, json_schema).
pub async fn active_strict_schema(
    conn: &mut PgConnection,
    event_type: &str,
) -> Result<Option<(i32, Value)>> {
    let row: Option<(i32, Value)> = sqlx::query_as(
        "SELECT version, json_schema FROM events.event_schemas \
         WHERE event_type = $1 AND status = 'active' AND mode = 'strict'",
    )
    .bind(event_type)
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_quarantine(
    conn: &mut PgConnection,
    event_id: Option<Uuid>,
    message_id: Option<&str>,
    event_type: &str,
    schema_version: Option<i32>,
    errors: &Value,
    payload_redacted: &Value,
    payload_sha256: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO events.event_quarantine \
         (event_id, message_id, event_type, schema_version, errors, \
          payload_redacted, payload_sha256) \
         VALUES ($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(event_id)
    .bind(message_id)
    .bind(event_type)
    .bind(schema_version)
    .bind(errors)
    .bind(payload_redacted)
    .bind(payload_sha256)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn insert_journey_signal(
    conn: &mut PgConnection,
    event_id: Uuid,
    user_id: &str,
    event_type: &str,
    occurred_at: DateTime<Utc>,
    payload: &Value,
) -> Result<()> {
    let dedupe_key = format!("event:{event_id}");
    let res = sqlx::query(
        "INSERT INTO journeys.journey_signals \
         (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at, payload) \
         VALUES ('event', $1, $2, $3, $4, $5, $6) \
         ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(&dedupe_key)
    .bind(event_id)
    .bind(event_type)
    .bind(user_id)
    .bind(occurred_at)
    .bind(payload)
    .execute(&mut *conn)
    .await?;
    if res.rows_affected() > 0 {
        crate::delivery::connectors::fan_out_tracked_event(
            &mut *conn,
            user_id,
            event_id,
            event_type,
            occurred_at,
            payload,
        )
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------- usage counters

/// Every configured limit override for `keys` in one round-trip (missing
/// keys simply stay absent).
pub async fn get_limits(keys: &[&str], conn: &mut PgConnection) -> Result<HashMap<String, i64>> {
    let keys: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT limit_key, limit_value FROM app.limits WHERE limit_key = ANY($1)")
            .bind(&keys)
            .fetch_all(conn)
            .await?;
    Ok(rows.into_iter().collect())
}

/// Sums every requested `(counter_key, bucket_kind, bucket_start)` tuple in
/// one round-trip. Absent tuples are reported as 0.
pub async fn usage_totals(
    keys: &[(String, String, DateTime<Utc>)],
    conn: &mut PgConnection,
) -> Result<HashMap<(String, String), i64>> {
    let counter_keys: Vec<String> = keys.iter().map(|(c, _, _)| c.clone()).collect();
    let kinds: Vec<String> = keys.iter().map(|(_, k, _)| k.clone()).collect();
    let starts: Vec<DateTime<Utc>> = keys.iter().map(|(_, _, s)| *s).collect();
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT b.counter_key, b.bucket_kind, COALESCE(SUM(u.value), 0)::bigint \
           FROM unnest($1::text[], $2::text[], $3::timestamptz[]) \
                AS b(counter_key, bucket_kind, bucket_start) \
           LEFT JOIN app.usage_counters u \
             ON u.counter_key = b.counter_key \
            AND u.bucket_kind = b.bucket_kind \
            AND u.bucket_start = b.bucket_start \
          GROUP BY b.counter_key, b.bucket_kind",
    )
    .bind(&counter_keys)
    .bind(&kinds)
    .bind(&starts)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(counter_key, bucket_kind, total)| ((counter_key, bucket_kind), total))
        .collect())
}

/// Atomic sharded increment (schema-notes §8 upsert).
pub async fn usage_increment(
    conn: &mut PgConnection,
    counter_key: &str,
    bucket_kind: &str,
    bucket_start: DateTime<Utc>,
    delta: i64,
    shards: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO app.usage_counters \
         (counter_key, bucket_kind, bucket_start, shard, value, expires_at, updated_at) \
         VALUES ($1, $2, $3, (floor(random() * $4::int))::smallint, $5, \
           $3 + CASE $2 WHEN '1s' THEN interval '1 second' \
                        WHEN '1m' THEN interval '1 minute' \
                        ELSE interval '1 hour' END + interval '10 minutes', \
           clock_timestamp()) \
         ON CONFLICT (counter_key, bucket_kind, bucket_start, shard) \
         DO UPDATE SET value = app.usage_counters.value + EXCLUDED.value, \
                       updated_at = clock_timestamp()",
    )
    .bind(counter_key)
    .bind(bucket_kind)
    .bind(bucket_start)
    .bind(shards)
    .bind(delta)
    .execute(conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------- profile events

#[allow(clippy::too_many_arguments)]
pub async fn list_profile_events(
    conn: &mut PgConnection,
    user_ids: &[String],
    type_filter: Option<&str>,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    cursor: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<Vec<EventRow>> {
    let rows = sqlx::query(
        "SELECT occurred_at, event_id, user_id, type, received_at, properties, \
                message_id, anonymous_id, source \
         FROM events.events \
         WHERE user_id = ANY($1::text[]) \
           AND ($2::text IS NULL OR type = $2) \
           AND ($3::timestamptz IS NULL OR occurred_at >= $3) \
           AND ($4::timestamptz IS NULL OR occurred_at < $4) \
           AND ($5::timestamptz IS NULL \
                OR (occurred_at, event_id) < ($5::timestamptz, $6::uuid)) \
         ORDER BY occurred_at DESC, event_id DESC \
         LIMIT $7",
    )
    .bind(user_ids)
    .bind(type_filter)
    .bind(from)
    .bind(to)
    .bind(cursor.map(|c| c.0))
    .bind(cursor.map(|c| c.1))
    .bind(limit)
    .fetch_all(conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        out.push(EventRow {
            occurred_at: r.try_get(0)?,
            event_id: r.try_get(1)?,
            user_id: r.try_get(2)?,
            type_: r.try_get(3)?,
            received_at: r.try_get(4)?,
            properties: r.try_get(5)?,
            message_id: r.try_get(6)?,
            anonymous_id: r.try_get(7)?,
            source: r.try_get(8)?,
        });
    }
    Ok(out)
}

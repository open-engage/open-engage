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

/// Result of reserving or checking a dedupe key. `Duplicate` means the key
/// was already accepted with matching content (or legacy/unversioned
/// evidence); `Conflict` means a fingerprinted row exists for different
/// content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupeDecision {
    Inserted,
    Duplicate,
    Conflict,
}

fn compare_fingerprint(
    stored_version: Option<i16>,
    stored_hash: Option<Vec<u8>>,
    content_version: i16,
    content_hash: &[u8],
) -> DedupeDecision {
    match (stored_version, stored_hash) {
        // Legacy/pre-migration rows carry no fingerprint: keep their original
        // duplicate behavior instead of guessing a conflict.
        (None, None) => DedupeDecision::Duplicate,
        (Some(version), Some(hash)) if version == content_version => {
            if hash.as_slice() == content_hash {
                DedupeDecision::Duplicate
            } else {
                DedupeDecision::Conflict
            }
        }
        // Unknown future fingerprint version or inconsistent row: retain the
        // conservative duplicate behavior and never create a second effect.
        _ => DedupeDecision::Duplicate,
    }
}

async fn stored_fingerprint(
    conn: &mut PgConnection,
    event_id: Uuid,
    message_id: Option<&str>,
) -> Result<Option<(Uuid, Option<i16>, Option<Vec<u8>>)>> {
    let row: Option<(Uuid, Option<i16>, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT event_id, content_version, content_hash FROM events.ingest_dedupe \
         WHERE event_id = $1 OR ($2::text IS NOT NULL AND message_id = $2) \
         LIMIT 1",
    )
    .bind(event_id)
    .bind(message_id)
    .fetch_optional(conn)
    .await?;
    Ok(row)
}

/// Dedupe reservation with the committed event id that owns the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupeReservation {
    pub decision: DedupeDecision,
    /// Winning committed event id, or the supplied id when the reservation was
    /// inserted or no conflicting row is visible in a stale snapshot.
    pub event_id: Uuid,
}

/// Insert into the dedupe ledger. `ON CONFLICT DO NOTHING` catches both the
/// `event_id` PK and the partial unique index on non-UUID `message_id`.
/// Existing rows are never updated or extended, including past `expires_at`:
/// evidence remains until retention cleanup removes it.
pub async fn reserve_dedupe(
    conn: &mut PgConnection,
    event_id: Uuid,
    message_id: Option<&str>,
    content_version: i16,
    content_hash: &[u8],
) -> Result<DedupeDecision> {
    Ok(
        reserve_dedupe_with_winner(conn, event_id, message_id, content_version, content_hash)
            .await?
            .decision,
    )
}

/// Reserve a dedupe key and return the committed winning event id for
/// duplicate/conflict decisions, including `message_id` collisions with a
/// fresh input event id.
pub async fn reserve_dedupe_with_winner(
    conn: &mut PgConnection,
    event_id: Uuid,
    message_id: Option<&str>,
    content_version: i16,
    content_hash: &[u8],
) -> Result<DedupeReservation> {
    let row = sqlx::query(
        "INSERT INTO events.ingest_dedupe \
         (event_id, message_id, content_version, content_hash) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT DO NOTHING RETURNING event_id",
    )
    .bind(event_id)
    .bind(message_id)
    .bind(content_version)
    .bind(content_hash)
    .fetch_optional(&mut *conn)
    .await?;
    if row.is_some() {
        return Ok(DedupeReservation {
            decision: DedupeDecision::Inserted,
            event_id,
        });
    }
    // A concurrent transaction may have committed the conflicting row while
    // this statement waited; a fresh statement snapshot sees it. If nothing
    // is visible, stay conservative and treat it as a duplicate.
    match stored_fingerprint(&mut *conn, event_id, message_id).await? {
        Some((winner_event_id, version, hash)) => Ok(DedupeReservation {
            decision: compare_fingerprint(version, hash, content_version, content_hash),
            event_id: winner_event_id,
        }),
        None => Ok(DedupeReservation {
            decision: DedupeDecision::Duplicate,
            event_id,
        }),
    }
}

/// Read-only duplicate check matching `reserve_dedupe` conflict keys.
pub async fn dedupe_status(
    conn: &mut PgConnection,
    event_id: Uuid,
    message_id: Option<&str>,
    content_version: i16,
    content_hash: &[u8],
) -> Result<Option<DedupeDecision>> {
    Ok(
        dedupe_status_with_winner(conn, event_id, message_id, content_version, content_hash)
            .await?
            .map(|reservation| reservation.decision),
    )
}

/// Read-only duplicate check returning the committed winner event id.
pub async fn dedupe_status_with_winner(
    conn: &mut PgConnection,
    event_id: Uuid,
    message_id: Option<&str>,
    content_version: i16,
    content_hash: &[u8],
) -> Result<Option<DedupeReservation>> {
    Ok(stored_fingerprint(conn, event_id, message_id).await?.map(
        |(winner_event_id, version, hash)| DedupeReservation {
            decision: compare_fingerprint(version, hash, content_version, content_hash),
            event_id: winner_event_id,
        },
    ))
}

/// `pg_column_size` for each JSON value, in input order, using the same jsonb
/// representation as the table CHECK constraints.
pub async fn jsonb_column_size_batch(
    conn: &mut PgConnection,
    values: &[Value],
) -> Result<Vec<i32>> {
    if values.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<i32> = sqlx::query_scalar(
        "SELECT pg_column_size(t.value)::int \
         FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS t(value, ord) \
         ORDER BY t.ord",
    )
    .bind(Value::Array(values.to_vec()))
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows)
}

/// Transactional outbox topic for accepted event facts.
pub const EVENT_INGESTED_TOPIC: &str = "event.ingested";

#[derive(Debug, Clone, Copy)]
pub struct EventOutboxIntent<'a> {
    pub event_id: Uuid,
    pub user_id: &'a str,
    pub event_type: &'a str,
    pub occurred_at: DateTime<Utc>,
    pub source: &'a str,
}

/// Insert accepted-event outbox intents in the caller's transaction. Payload
/// carries identifiers/metadata only, never properties or PII.
pub async fn insert_event_outbox_batch(
    conn: &mut PgConnection,
    intents: &[EventOutboxIntent<'_>],
) -> Result<()> {
    if intents.is_empty() {
        return Ok(());
    }
    let event_ids: Vec<Uuid> = intents.iter().map(|i| i.event_id).collect();
    let user_ids: Vec<String> = intents.iter().map(|i| i.user_id.to_string()).collect();
    let event_types: Vec<String> = intents.iter().map(|i| i.event_type.to_string()).collect();
    let occurred_ats: Vec<DateTime<Utc>> = intents.iter().map(|i| i.occurred_at).collect();
    let sources: Vec<String> = intents.iter().map(|i| i.source.to_string()).collect();
    sqlx::query(
        "INSERT INTO ops.outbox (topic, payload, dedupe_key) \
         SELECT $1, \
                jsonb_build_object( \
                  'event_id', e.event_id::text, \
                  'user_id', e.user_id, \
                  'event_type', e.event_type, \
                  'occurred_at', e.occurred_at, \
                  'source', e.source), \
                'event:' || e.event_id::text \
         FROM unnest($2::uuid[], $3::text[], $4::text[], $5::timestamptz[], $6::text[]) \
           WITH ORDINALITY AS e(event_id, user_id, event_type, occurred_at, source, ord) \
         ORDER BY e.ord \
         ON CONFLICT (topic, dedupe_key) DO NOTHING",
    )
    .bind(EVENT_INGESTED_TOPIC)
    .bind(&event_ids)
    .bind(&user_ids)
    .bind(&event_types)
    .bind(&occurred_ats)
    .bind(&sources)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------- fast track batches

/// One recurring track row ready for the set-based path.
#[derive(Debug, Clone)]
pub struct TrackEventInsert {
    pub event_id: Uuid,
    pub message_id: Option<String>,
    pub user_id: String,
    pub event_type: String,
    pub occurred_at: Option<DateTime<Utc>>,
    pub properties: Value,
}

/// True when the whole chunk must use the full per-record path: any active
/// strict schema for its event types, or any active/connected tracked-event
/// connector flow (which requires fan-out).
pub async fn fast_track_blocked(conn: &mut PgConnection, event_types: &[String]) -> Result<bool> {
    let blocked: bool = sqlx::query_scalar(
        "SELECT EXISTS ( \
           SELECT 1 FROM events.event_schemas \
           WHERE event_type = ANY($1::text[]) AND status = 'active' AND mode = 'strict' \
         ) OR EXISTS ( \
           SELECT 1 FROM delivery.connector_flows f \
           JOIN delivery.connector_connections c ON c.connection_id = f.connection_id \
           WHERE f.status = 'active' AND c.status = 'connected' \
             AND f.kind IN ('event_forward', 'notification') \
         )",
    )
    .bind(event_types.to_vec())
    .fetch_one(conn)
    .await?;
    Ok(blocked)
}

/// Lock external identifiers then their profiles in stable order, returning
/// `value -> user_id` only when every identifier exists and its owner profile
/// is active and unmerged. Any missing, moved, or inactive owner returns None.
pub async fn lock_active_external_owners(
    conn: &mut PgConnection,
    external_ids: &[String],
) -> Result<Option<HashMap<String, String>>> {
    let mut values = external_ids.to_vec();
    values.sort();
    values.dedup();
    if values.is_empty() {
        return Ok(Some(HashMap::new()));
    }

    let identifiers: Vec<(String, String)> = sqlx::query_as(
        "SELECT value, user_id FROM identity.identifiers \
         WHERE identifier_type = 'external_id' AND value = ANY($1::text[]) \
         ORDER BY value FOR UPDATE",
    )
    .bind(&values)
    .fetch_all(&mut *conn)
    .await?;
    if identifiers.len() != values.len() {
        return Ok(None);
    }

    let mut owners: Vec<String> = identifiers.iter().map(|(_, user)| user.clone()).collect();
    owners.sort();
    owners.dedup();
    let profiles = sqlx::query(
        "SELECT user_id, status, merged_into, erased_at FROM identity.profiles \
         WHERE user_id = ANY($1::text[]) ORDER BY user_id FOR UPDATE",
    )
    .bind(&owners)
    .fetch_all(&mut *conn)
    .await?;
    if profiles.len() != owners.len() {
        return Ok(None);
    }
    for row in &profiles {
        let status: String = row.try_get(1)?;
        let merged_into: Option<String> = row.try_get(2)?;
        let erased_at: Option<DateTime<Utc>> = row.try_get(3)?;
        if status != "active" || merged_into.is_some() || erased_at.is_some() {
            return Ok(None);
        }
    }

    Ok(Some(identifiers.into_iter().collect()))
}

/// Insert all candidate dedupe keys in one statement. Returns inserted rows.
pub async fn insert_dedupe_batch(
    conn: &mut PgConnection,
    event_ids: &[Uuid],
    message_ids: &[Option<String>],
    content_versions: &[i16],
    content_hashes: &[Vec<u8>],
) -> Result<u64> {
    let res = sqlx::query(
        "INSERT INTO events.ingest_dedupe \
           (event_id, message_id, content_version, content_hash) \
         SELECT event_id, message_id, content_version, content_hash \
         FROM unnest($1::uuid[], $2::text[], $3::smallint[], $4::bytea[]) \
           WITH ORDINALITY AS d(event_id, message_id, content_version, \
                                content_hash, ord) \
         ORDER BY ord \
         ON CONFLICT DO NOTHING",
    )
    .bind(event_ids.to_vec())
    .bind(message_ids.to_vec())
    .bind(content_versions.to_vec())
    .bind(content_hashes.to_vec())
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected())
}

/// Refresh locked external identifiers with one set-based update.
pub async fn refresh_external_identifiers_batch(
    conn: &mut PgConnection,
    values: &[String],
    user_ids: &[String],
) -> Result<u64> {
    if values.is_empty() {
        return Ok(0);
    }
    let res = sqlx::query(
        "UPDATE identity.identifiers i \
         SET last_seen_at = clock_timestamp(), expires_at = NULL, \
             updated_at = clock_timestamp() \
         FROM unnest($1::text[], $2::text[]) AS k(value, user_id) \
         WHERE i.identifier_type = 'external_id' \
           AND i.value = k.value AND i.user_id = k.user_id",
    )
    .bind(values.to_vec())
    .bind(user_ids.to_vec())
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected())
}

/// Touch locked profiles with one set-based update.
pub async fn touch_profiles_batch(conn: &mut PgConnection, user_ids: &[String]) -> Result<u64> {
    if user_ids.is_empty() {
        return Ok(0);
    }
    let res = sqlx::query(
        "UPDATE identity.profiles p \
         SET last_seen_at = clock_timestamp(), updated_at = clock_timestamp() \
         FROM unnest($1::text[]) AS u(user_id) \
         WHERE p.user_id = u.user_id",
    )
    .bind(user_ids.to_vec())
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected())
}

/// Insert events and their journey signals from one materialized timestamp so
/// both rows carry the exact same occurred_at and payload. Returns counts.
pub async fn insert_track_events_and_signals(
    conn: &mut PgConnection,
    rows: &[TrackEventInsert],
) -> Result<(u64, u64)> {
    let event_ids: Vec<Uuid> = rows.iter().map(|row| row.event_id).collect();
    let message_ids: Vec<Option<String>> = rows.iter().map(|row| row.message_id.clone()).collect();
    let user_ids: Vec<String> = rows.iter().map(|row| row.user_id.clone()).collect();
    let event_types: Vec<String> = rows.iter().map(|row| row.event_type.clone()).collect();
    let occurred_ats: Vec<Option<DateTime<Utc>>> = rows.iter().map(|row| row.occurred_at).collect();
    let properties = Value::Array(rows.iter().map(|row| row.properties.clone()).collect());

    let (events, signals): (i64, i64) = sqlx::query_as(
        "WITH input AS ( \
           SELECT t.ord, t.event_id, t.message_id, t.user_id, t.event_type, t.occurred_at \
           FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::timestamptz[]) \
             WITH ORDINALITY AS t(event_id, message_id, user_id, event_type, occurred_at, ord) \
         ), props AS ( \
           SELECT p.ord, p.value AS properties \
           FROM jsonb_array_elements($6::jsonb) WITH ORDINALITY AS p(value, ord) \
         ), ready AS MATERIALIZED ( \
           SELECT i.ord, i.event_id, i.message_id, i.user_id, i.event_type, i.occurred_at, \
                  p.properties \
           FROM input i JOIN props p USING (ord) \
           ORDER BY i.ord \
         ), stamped AS MATERIALIZED ( \
           SELECT ord, event_id, message_id, user_id, event_type, \
                  COALESCE(occurred_at, clock_timestamp()) AS occurred_at, \
                  properties, \
                  jsonb_build_object('event_type', event_type, \
                                     'properties', properties) AS signal_payload \
           FROM ready \
         ), ev AS ( \
           INSERT INTO events.events \
             (occurred_at, event_id, user_id, type, properties, message_id, anonymous_id, source) \
           SELECT occurred_at, event_id, user_id, event_type, properties, message_id, NULL, 'batch' \
           FROM stamped \
           ORDER BY ord \
           RETURNING event_id \
         ), sig AS ( \
           INSERT INTO journeys.journey_signals \
             (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at, payload) \
           SELECT 'event', 'event:' || event_id::text, event_id, event_type, user_id, \
                  occurred_at, signal_payload \
           FROM stamped \
           ORDER BY ord \
           ON CONFLICT (dedupe_key) DO NOTHING \
           RETURNING signal_id \
         ) \
         SELECT (SELECT count(*) FROM ev)::bigint, (SELECT count(*) FROM sig)::bigint",
    )
    .bind(&event_ids)
    .bind(&message_ids)
    .bind(&user_ids)
    .bind(&event_types)
    .bind(&occurred_ats)
    .bind(&properties)
    .fetch_one(&mut *conn)
    .await?;
    Ok((events.max(0) as u64, signals.max(0) as u64))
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

fn valid_savepoint(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Best-effort ingestion transaction timeouts (errors intentionally ignored).
pub async fn set_tx_timeouts(conn: &mut PgConnection) {
    let _ = sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut *conn)
        .await;
    let _ = sqlx::query("SET LOCAL lock_timeout = '2s'")
        .execute(&mut *conn)
        .await;
    let _ = sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '30s'")
        .execute(&mut *conn)
        .await;
}

pub async fn savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    if !valid_savepoint(name) {
        return Err(crate::StorageError::Invalid(format!(
            "invalid savepoint name: {name}"
        )));
    }
    sqlx::query(&format!("SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub async fn rollback_savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    if !valid_savepoint(name) {
        return Err(crate::StorageError::Invalid(format!(
            "invalid savepoint name: {name}"
        )));
    }
    sqlx::query(&format!("ROLLBACK TO SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(&format!("RELEASE SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub async fn release_savepoint(conn: &mut PgConnection, name: &str) -> Result<()> {
    if !valid_savepoint(name) {
        return Err(crate::StorageError::Invalid(format!(
            "invalid savepoint name: {name}"
        )));
    }
    sqlx::query(&format!("RELEASE SAVEPOINT {name}"))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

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

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres, Row};
use uuid::Uuid;

use super::*;

#[derive(Debug, Clone)]
pub struct EligibilityProfile {
    pub status: String,
    pub erased: bool,
    pub hashes: Vec<Vec<u8>>,
}

#[derive(Debug, Default)]
pub struct DispatchEligibility {
    pub profiles: HashMap<String, EligibilityProfile>,
    pub erasure_users: HashSet<String>,
    pub suppressed_hashes: HashSet<Vec<u8>>,
    pub suppressed_users: HashSet<String>,
    pub consents: HashMap<(String, String, String), String>,
}

/// Raw canonical state needed for connector dispatch eligibility (5 queries).
pub async fn dispatch_eligibility(pool: &PgPool, unique: &[String]) -> Result<DispatchEligibility> {
    let profiles = sqlx::query(
        "SELECT user_id, status, erased_at IS NOT NULL AS erased, email_hash, phone_hash \
         FROM identity.profiles WHERE user_id = ANY($1::text[])",
    )
    .bind(unique)
    .fetch_all(pool)
    .await?;

    let mut profile_map: HashMap<String, EligibilityProfile> = HashMap::new();
    for row in &profiles {
        let user_id: String = row.try_get("user_id")?;
        let email_hash: Option<Vec<u8>> = row.try_get("email_hash").ok().flatten();
        let phone_hash: Option<Vec<u8>> = row.try_get("phone_hash").ok().flatten();
        let mut hashes = Vec::new();
        if let Some(h) = email_hash {
            hashes.push(h);
        }
        if let Some(h) = phone_hash {
            hashes.push(h);
        }
        profile_map.insert(
            user_id,
            EligibilityProfile {
                status: row.try_get("status")?,
                erased: row.try_get("erased")?,
                hashes,
            },
        );
    }

    // Merge-group aware suppression/consent state while the profile map keeps
    // the requested profile statuses unchanged.
    let group_profile_rows = sqlx::query(
        "SELECT DISTINCT g.user_id AS uid, p.email_hash, p.phone_hash \
         FROM unnest($1::text[]) AS req(uid) \
         CROSS JOIN LATERAL identity.resolve_merge_group(req.uid) AS g \
         JOIN identity.profiles p ON p.user_id = g.user_id",
    )
    .bind(unique)
    .fetch_all(pool)
    .await?;
    let mut all_hashes: Vec<Vec<u8>> = Vec::new();
    for row in &group_profile_rows {
        if let Ok(Some(h)) = row.try_get::<Option<Vec<u8>>, _>("email_hash") {
            if !all_hashes.contains(&h) {
                all_hashes.push(h);
            }
        }
        if let Ok(Some(h)) = row.try_get::<Option<Vec<u8>>, _>("phone_hash") {
            if !all_hashes.contains(&h) {
                all_hashes.push(h);
            }
        }
    }

    let erasure_rows = sqlx::query(
        "SELECT DISTINCT unnest(ARRAY[user_id] || related_user_ids) AS uid \
         FROM identity.deletion_requests \
         WHERE user_id = ANY($1::text[]) OR related_user_ids && $1::text[]",
    )
    .bind(unique)
    .fetch_all(pool)
    .await?;
    let mut erasure_users: HashSet<String> = HashSet::new();
    for row in &erasure_rows {
        if let Ok(uid) = row.try_get::<String, _>("uid") {
            erasure_users.insert(uid);
        }
    }
    let group_erasure_rows = sqlx::query(
        "SELECT DISTINCT req.uid AS uid \
         FROM unnest($1::text[]) AS req(uid) \
         CROSS JOIN LATERAL identity.resolve_merge_group(req.uid) AS g \
         JOIN identity.deletion_requests d \
           ON d.user_id = g.user_id OR g.user_id = ANY(d.related_user_ids)",
    )
    .bind(unique)
    .fetch_all(pool)
    .await?;
    for row in &group_erasure_rows {
        if let Ok(uid) = row.try_get::<String, _>("uid") {
            erasure_users.insert(uid);
        }
    }

    let mut suppressed_hashes: HashSet<Vec<u8>> = HashSet::new();
    if !all_hashes.is_empty() {
        let rows = sqlx::query(
            "SELECT recipient_hash FROM delivery.suppressions \
             WHERE recipient_hash = ANY($1::bytea[]) \
               AND (expires_at IS NULL OR expires_at > statement_timestamp())",
        )
        .bind(&all_hashes)
        .fetch_all(pool)
        .await?;
        for row in &rows {
            if let Ok(hash) = row.try_get::<Vec<u8>, _>("recipient_hash") {
                suppressed_hashes.insert(hash);
            }
        }
    }
    let suppressed_users_rows = sqlx::query(
        "SELECT DISTINCT req.uid AS user_id \
         FROM unnest($1::text[]) AS req(uid) \
         CROSS JOIN LATERAL identity.resolve_merge_group(req.uid) AS g \
         JOIN delivery.suppressions s ON s.metadata->>'user_id' = g.user_id \
         WHERE (s.expires_at IS NULL OR s.expires_at > statement_timestamp())",
    )
    .bind(unique)
    .fetch_all(pool)
    .await?;
    let mut suppressed_users: HashSet<String> = HashSet::new();
    for row in &suppressed_users_rows {
        if let Ok(uid) = row.try_get::<String, _>("user_id") {
            suppressed_users.insert(uid);
        }
    }

    let consent_rows = sqlx::query(
        "SELECT DISTINCT ON (req.uid, c.channel, c.purpose) \
                req.uid AS user_id, c.channel, c.purpose, c.status \
         FROM unnest($1::text[]) AS req(uid) \
         CROSS JOIN LATERAL identity.resolve_merge_group(req.uid) AS g \
         JOIN identity.consents c ON c.user_id = g.user_id \
         WHERE (c.channel = 'webhook' OR (c.channel = 'email' AND c.purpose = 'marketing')) \
         ORDER BY req.uid, c.channel, c.purpose, \
                  c.occurred_at DESC, c.recorded_at DESC, c.consent_id DESC",
    )
    .bind(unique)
    .fetch_all(pool)
    .await?;
    let mut consents: HashMap<(String, String, String), String> = HashMap::new();
    for row in &consent_rows {
        let user_id: String = row.try_get("user_id")?;
        let channel: String = row.try_get("channel")?;
        let purpose: String = row.try_get("purpose")?;
        let status: String = row.try_get("status")?;
        consents.insert((user_id, channel, purpose), status);
    }

    Ok(DispatchEligibility {
        profiles: profile_map,
        erasure_users,
        suppressed_hashes,
        suppressed_users,
        consents,
    })
}

pub async fn lock_channel_limit(
    conn: &mut sqlx::PgConnection,
    channel: &str,
) -> Result<Option<(i32, i32)>> {
    let row: Option<(i32, i32)> = sqlx::query_as(
        "SELECT rate_per_second, concurrency FROM delivery.channel_limits \
         WHERE channel = $1 FOR UPDATE",
    )
    .bind(channel)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row)
}

pub async fn channel_in_flight_count(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    message_id: &str,
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.send_ledger \
         WHERE status = 'sending' AND channel = $1 AND message_id <> $2 \
           AND (status_reason IS DISTINCT FROM 'provider_rate_limited' \
                OR provider_message_id IS NOT NULL)",
    )
    .bind(channel)
    .bind(message_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(count)
}

pub async fn channel_recent_count(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    message_id: &str,
) -> Result<i64> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM delivery.send_ledger WHERE channel = $1 AND message_id <> $2 \
           AND sent_at >= clock_timestamp() - interval '1 second'",
    )
    .bind(channel)
    .bind(message_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(count)
}

// ---------------------------------------------------------------------------
// Suppressions / consents / profiles
// ---------------------------------------------------------------------------

pub async fn is_suppressed<'e, E>(exec: E, channel: &str, recipient_hash: &[u8]) -> Result<bool>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM delivery.suppressions \
         WHERE channel=$1 AND recipient_hash=$2 \
         AND (expires_at IS NULL OR expires_at > clock_timestamp()))",
    )
    .bind(channel)
    .bind(recipient_hash)
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub async fn upsert_suppression(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    recipient_hash: &[u8],
    reason: &str,
    source: &str,
    metadata: &Value,
    user_id: Option<&str>,
) -> Result<()> {
    let mut meta = metadata.clone();
    if let Some(uid) = user_id {
        if let Some(obj) = meta.as_object_mut() {
            obj.insert("user_id".into(), Value::String(uid.to_string()));
        }
    }
    sqlx::query(
        "INSERT INTO delivery.suppressions (channel,recipient_hash,reason,source,metadata) \
         VALUES ($1,$2,$3,$4,$5) \
         ON CONFLICT (channel,recipient_hash) DO NOTHING",
    )
    .bind(channel)
    .bind(recipient_hash)
    .bind(reason)
    .bind(source)
    .bind(&meta)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn delete_suppression_reason(
    conn: &mut sqlx::PgConnection,
    channel: &str,
    recipient_hash: &[u8],
    reason: &str,
) -> Result<bool> {
    let res = sqlx::query(
        "DELETE FROM delivery.suppressions WHERE channel=$1 AND recipient_hash=$2 AND reason=$3",
    )
    .bind(channel)
    .bind(recipient_hash)
    .bind(reason)
    .execute(&mut *conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn latest_consent<'e, E>(
    exec: E,
    user_id: &str,
    channel: &str,
    purpose: &str,
) -> Result<Option<String>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT status FROM identity.consents \
         WHERE user_id IN (SELECT user_id FROM identity.resolve_merge_group($1)) \
           AND channel=$2 AND purpose=$3 \
         ORDER BY occurred_at DESC, recorded_at DESC, consent_id DESC LIMIT 1",
    )
    .bind(user_id)
    .bind(channel)
    .bind(purpose)
    .fetch_optional(exec)
    .await?;
    Ok(row.map(|r| r.0))
}

pub async fn is_erased<'e, E>(exec: E, user_id: &str) -> Result<bool>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (bool,) = sqlx::query_as(
        "WITH grp AS (SELECT user_id FROM identity.resolve_merge_group($1)) \
         SELECT EXISTS ( \
           SELECT 1 FROM identity.deletion_requests d \
           WHERE d.user_id IN (SELECT user_id FROM grp) \
              OR d.related_user_ids && ARRAY(SELECT user_id FROM grp) \
         ) OR EXISTS ( \
           SELECT 1 FROM identity.profiles p \
           WHERE p.user_id IN (SELECT user_id FROM grp) AND p.status='erased' \
         )",
    )
    .bind(user_id)
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub struct ProfileInfo {
    pub exists: bool,
    pub erased: bool,
    pub email_hash: Option<Vec<u8>>,
    pub phone_hash: Option<Vec<u8>>,
    pub attributes: Value,
    pub pii_ref: Option<Uuid>,
}

pub async fn profile_info(pool: &PgPool, user_id: &str) -> Result<ProfileInfo> {
    let row = sqlx::query(
        "SELECT email_hash, phone_hash, attributes, pii_ref, status \
         FROM identity.profiles WHERE user_id=$1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    match row {
        None => Ok(ProfileInfo {
            exists: false,
            erased: is_erased(pool, user_id).await.unwrap_or(false),
            email_hash: None,
            phone_hash: None,
            attributes: serde_json::json!({}),
            pii_ref: None,
        }),
        Some(r) => {
            let status: String = r.try_get("status").unwrap_or_default();
            let erased = status == "erased" || is_erased(pool, user_id).await.unwrap_or(false);
            Ok(ProfileInfo {
                exists: true,
                erased,
                email_hash: r.try_get("email_hash").unwrap_or_default(),
                phone_hash: r.try_get("phone_hash").unwrap_or_default(),
                attributes: r
                    .try_get("attributes")
                    .unwrap_or_else(|_| serde_json::json!({})),
                pii_ref: r.try_get("pii_ref").unwrap_or_default(),
            })
        }
    }
}

pub async fn find_user_by_hash<'e, E>(exec: E, channel: &str, hash: &[u8]) -> Result<Option<String>>
where
    E: Executor<'e, Database = Postgres>,
{
    let col = if channel == "sms" {
        "phone_hash"
    } else {
        "email_hash"
    };
    let sql = format!("SELECT user_id FROM identity.profiles WHERE {col}=$1 LIMIT 1");
    let row: Option<(String,)> = sqlx::query_as(&sql).bind(hash).fetch_optional(exec).await?;
    Ok(row.map(|r| r.0))
}

/// PII vault ciphertext lookup (decryption lives in engine).
pub async fn pii_vault<'e, E>(exec: E, user_id: &str) -> Result<Option<(Vec<u8>, Vec<u8>, Vec<u8>)>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query(
        "SELECT ciphertext, nonce, auth_tag FROM identity.pii_vault \
         WHERE user_id=$1 AND destroyed_at IS NULL",
    )
    .bind(user_id)
    .fetch_optional(exec)
    .await?;
    match row {
        Some(r) => {
            let ct: Option<Vec<u8>> = r.try_get("ciphertext").unwrap_or_default();
            let nonce: Option<Vec<u8>> = r.try_get("nonce").unwrap_or_default();
            let tag: Option<Vec<u8>> = r.try_get("auth_tag").unwrap_or_default();
            match (ct, nonce, tag) {
                (Some(c), Some(n), Some(t)) => Ok(Some((c, n, t))),
                _ => Ok(None),
            }
        }
        None => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// Usage counters (sharded) + settings
// ---------------------------------------------------------------------------

pub async fn counter_sum<'e, E>(exec: E, key: &str, lookback_hours: i64) -> Result<i64>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: (i64,) = sqlx::query_as(
        "SELECT COALESCE(SUM(value),0)::bigint FROM app.usage_counters \
         WHERE counter_key=$1 AND bucket_kind='1h' \
         AND bucket_start >= date_trunc('hour', clock_timestamp()) - ($2::bigint - 1) * interval '1 hour' \
         AND bucket_start <= date_trunc('hour', clock_timestamp())",
    )
    .bind(key)
    .bind(lookback_hours.max(1))
    .fetch_one(exec)
    .await?;
    Ok(row.0)
}

pub async fn counter_increment(
    conn: &mut sqlx::PgConnection,
    key: &str,
    user_id: Option<&str>,
    shards: i64,
) -> Result<()> {
    let shards = shards.clamp(1, 100);
    sqlx::query(
        "INSERT INTO app.usage_counters \
         (counter_key,bucket_kind,bucket_start,shard,user_id,value,expires_at,updated_at) \
         VALUES ($1,'1h',date_trunc('hour',clock_timestamp()), \
             (floor(random() * $3::double precision))::smallint, $2, 1, \
             date_trunc('hour',clock_timestamp()) + interval '25 hours', clock_timestamp()) \
         ON CONFLICT (counter_key,bucket_kind,bucket_start,shard) \
         DO UPDATE SET value=app.usage_counters.value+1, updated_at=clock_timestamp()",
    )
    .bind(key)
    .bind(user_id)
    .bind(shards)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn get_setting<'e, E>(exec: E, key: &str) -> Result<Option<Value>>
where
    E: Executor<'e, Database = Postgres>,
{
    let row: Option<(Value,)> = sqlx::query_as("SELECT value FROM app.settings WHERE key=$1")
        .bind(key)
        .fetch_optional(exec)
        .await?;
    Ok(row.map(|r| r.0))
}

/// Quiet-hours evaluation in the DB timezone database.
/// Returns (in_quiet, next_allowed_utc). `now` is evaluated with
/// clock_timestamp() inside the caller's transaction.
pub async fn quiet_hours_next(
    conn: &mut sqlx::PgConnection,
    tz: &str,
    start: &str,
    end: &str,
) -> Result<(bool, Option<DateTime<Utc>>)> {
    let row: (bool, Option<DateTime<Utc>>) = sqlx::query_as(
        "WITH loc AS (SELECT (clock_timestamp() AT TIME ZONE $1) AS local_now, \
                        clock_timestamp() AS utc_now), \
        bounds AS (SELECT $2::time AS start_t, $3::time AS end_t), \
        calc AS (SELECT local_now, utc_now, start_t, end_t, \
            CASE WHEN start_t <= end_t \
                 THEN (local_now::time >= start_t AND local_now::time < end_t) \
                 ELSE (local_now::time >= start_t OR local_now::time < end_t) END AS in_quiet, \
            CASE WHEN start_t <= end_t \
                 THEN ((local_now::date + (CASE WHEN local_now::time >= end_t THEN 1 ELSE 0 END)) + end_t) \
                 ELSE (CASE WHEN local_now::time >= start_t \
                           THEN ((local_now::date + 1) + end_t) \
                           ELSE (local_now::date + end_t) END) END AS next_local \
            FROM loc, bounds) \
        SELECT in_quiet, (next_local AT TIME ZONE $1)::timestamptz FROM calc",
    )
    .bind(tz)
    .bind(start)
    .bind(end)
    .fetch_one(&mut *conn)
    .await?;
    Ok((row.0, row.1))
}

/// Same evaluation as [`quiet_hours_next`] at an explicit instant (used for
/// journey wait due times, which may lie in the future).
pub async fn quiet_hours_next_at(
    conn: &mut sqlx::PgConnection,
    tz: &str,
    start: &str,
    end: &str,
    at: DateTime<Utc>,
) -> Result<(bool, Option<DateTime<Utc>>)> {
    let row: (bool, Option<DateTime<Utc>>) = sqlx::query_as(
        "WITH loc AS (SELECT ($4::timestamptz AT TIME ZONE $1) AS local_now), \
        bounds AS (SELECT $2::time AS start_t, $3::time AS end_t), \
        calc AS (SELECT local_now, start_t, end_t, \
            CASE WHEN start_t <= end_t \
                 THEN (local_now::time >= start_t AND local_now::time < end_t) \
                 ELSE (local_now::time >= start_t OR local_now::time < end_t) END AS in_quiet, \
            CASE WHEN start_t <= end_t \
                 THEN ((local_now::date + (CASE WHEN local_now::time >= end_t THEN 1 ELSE 0 END)) + end_t) \
                 ELSE (CASE WHEN local_now::time >= start_t \
                           THEN ((local_now::date + 1) + end_t) \
                           ELSE (local_now::date + end_t) END) END AS next_local \
            FROM loc, bounds) \
        SELECT in_quiet, (next_local AT TIME ZONE $1)::timestamptz FROM calc",
    )
    .bind(tz)
    .bind(start)
    .bind(end)
    .bind(at)
    .fetch_one(&mut *conn)
    .await?;
    Ok((row.0, row.1))
}

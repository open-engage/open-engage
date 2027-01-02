use open_engage_domain::CustomerId;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{Result, StorageError};

use super::*;

/// Mark one user dirty through the durable dirty-user task queue.
/// Mark one user dirty through the durable queue; callers pass the
/// transaction connection so enqueue commits atomically with the input.
pub async fn mark_dirty(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    let adapter = DirtyUsers::new(DirtyUsersConfig::default())?;
    let user = CustomerId::try_new(user_id)
        .map_err(|_| StorageError::Invalid("invalid customer id".to_string()))?;
    adapter
        .enqueue_with_reason(&mut *conn, user, SegmentIds(segment_ids.to_vec()), reason)
        .await
}

/// Mark a micro-batch of users dirty through the durable queue.
pub async fn mark_dirty_batch(
    conn: &mut sqlx::PgConnection,
    users: &[&str],
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    if users.is_empty() {
        return Ok(());
    }
    let adapter = DirtyUsers::new(DirtyUsersConfig::default())?;
    adapter
        .enqueue_users(&mut *conn, users, segment_ids, reason)
        .await
}

/// New input invalidates any in-flight result through the durable input epoch.
pub async fn upsert_dirty(
    pool: &PgPool,
    user_id: &str,
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    upsert_dirty_batch(pool, &[user_id], segment_ids, reason).await
}

pub async fn upsert_dirty_batch(
    pool: &PgPool,
    users: &[&str],
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    let mut conn = pool.acquire().await?;
    mark_dirty_batch(&mut conn, users, segment_ids, reason).await
}

/// Ensure epoch rows exist and lock them in deterministic order. Used by
/// membership writers and privacy erasure so a write/read contribution cannot
/// interleave with deletion or a newer input.
pub async fn lock_user_epochs(conn: &mut sqlx::PgConnection, users: &[String]) -> Result<()> {
    if users.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO segments.segment_user_epochs (user_key, generation) \
         SELECT sha256(convert_to(u, 'UTF8')), 0 \
         FROM (SELECT DISTINCT u FROM unnest($1::text[]) u ORDER BY u) s \
         ON CONFLICT (user_key) DO NOTHING",
    )
    .bind(users)
    .execute(&mut *conn)
    .await?;
    let _: Vec<(Vec<u8>,)> = sqlx::query_as(
        "SELECT user_key FROM segments.segment_user_epochs \
         WHERE user_key IN (SELECT sha256(convert_to(u, 'UTF8')) FROM unnest($1::text[]) u) \
         ORDER BY user_key FOR UPDATE",
    )
    .bind(users)
    .fetch_all(&mut *conn)
    .await?;
    Ok(())
}

/// Shared advisory lock serializing static membership publication with the
/// exclusive lock taken by privacy erasure.
pub async fn lock_privacy_shared(conn: &mut sqlx::PgConnection) -> Result<()> {
    sqlx::query(
        "SELECT pg_advisory_xact_lock_shared(hashtextextended('segments:membership_privacy',0))",
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn lock_privacy_exclusive(conn: &mut sqlx::PgConnection) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('segments:membership_privacy',0))")
        .execute(&mut *conn)
        .await?;
    Ok(())
}

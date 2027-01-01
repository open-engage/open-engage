use std::sync::atomic::{AtomicBool, Ordering};

use open_engage_domain::CustomerId;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::{Result, StorageError};

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentRuntime {
    Legacy,
    Durable,
}

static SEGMENT_RUNTIME: AtomicBool = AtomicBool::new(false);

/// Select the process-global dirty-user runtime mode (defaults to legacy).
pub fn set_segment_runtime(runtime: SegmentRuntime) {
    SEGMENT_RUNTIME.store(matches!(runtime, SegmentRuntime::Durable), Ordering::SeqCst);
}

pub fn segment_runtime() -> SegmentRuntime {
    if SEGMENT_RUNTIME.load(Ordering::SeqCst) {
        SegmentRuntime::Durable
    } else {
        SegmentRuntime::Legacy
    }
}

/// Mark one user dirty in whichever runtime mode the process configured.
/// Callers must pass a connection inside the triggering transaction.
pub async fn mark_dirty(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    match segment_runtime() {
        SegmentRuntime::Legacy => {
            upsert_dirty_batch(&mut *conn, &[user_id], segment_ids, reason).await
        }
        SegmentRuntime::Durable => {
            let adapter = DirtyUsers::new(DirtyUsersConfig::default())?;
            let user = CustomerId::try_new(user_id)
                .map_err(|_| StorageError::Invalid("invalid customer id".to_string()))?;
            adapter
                .enqueue_with_reason(&mut *conn, user, SegmentIds(segment_ids.to_vec()), reason)
                .await
        }
    }
}

/// Mark a micro-batch of users dirty in the configured runtime mode.
pub async fn mark_dirty_batch(
    conn: &mut sqlx::PgConnection,
    users: &[&str],
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    match segment_runtime() {
        SegmentRuntime::Legacy => {
            upsert_dirty_batch(&mut *conn, users, segment_ids, reason).await
        }
        SegmentRuntime::Durable => {
            if users.is_empty() {
                return Ok(());
            }
            let adapter = DirtyUsers::new(DirtyUsersConfig::default())?;
            adapter
                .enqueue_users(&mut *conn, users, segment_ids, reason)
                .await
        }
    }
}

/// New input invalidates any in-flight result, including a narrower targeted claim.
pub async fn upsert_dirty<'e>(
    exec: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    user_id: &str,
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    upsert_dirty_batch(exec, &[user_id], segment_ids, reason).await
}

pub async fn upsert_dirty_batch<'e>(
    exec: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    users: &[&str],
    segment_ids: &[Uuid],
    reason: &str,
) -> Result<()> {
    // Bump durable per-user input epochs in the same statement/transaction.
    // Epoch rows live independently of dirty rows so consuming a dirty row
    // can never reset the fence to a reusable value (no ABA).
    sqlx::query(
        "WITH bumped AS ( \
           INSERT INTO segments.segment_user_epochs (user_key, generation) \
           SELECT sha256(convert_to(u, 'UTF8')), 1 \
           FROM (SELECT DISTINCT u FROM unnest($1::text[]) u ORDER BY u) s \
           ON CONFLICT (user_key) DO UPDATE \
             SET generation = segments.segment_user_epochs.generation + 1 \
         ) \
         INSERT INTO segments.segment_dirty_users (user_id, segment_ids, reason) \
         SELECT DISTINCT u, $2::uuid[], $3::text FROM unnest($1::text[]) u ORDER BY u \
         ON CONFLICT (user_id) DO UPDATE SET \
           lease_id = NULL, lease_until = NULL, reason = EXCLUDED.reason, \
           segment_ids = CASE \
             WHEN cardinality(EXCLUDED.segment_ids) = 0 \
               OR cardinality(segments.segment_dirty_users.segment_ids) = 0 THEN '{}'::uuid[] \
             ELSE ARRAY(SELECT DISTINCT v \
                        FROM unnest(segments.segment_dirty_users.segment_ids \
                                    || EXCLUDED.segment_ids) AS t(v) ORDER BY v) \
           END, \
           due_at = LEAST(segments.segment_dirty_users.due_at, clock_timestamp())",
    )
    .bind(users)
    .bind(segment_ids)
    .bind(reason)
    .execute(exec)
    .await?;
    Ok(())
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

pub async fn claim_dirty_batch(
    pool: &PgPool,
    lease_id: Uuid,
    limit: i64,
) -> Result<Vec<DirtyUser>> {
    let rows = sqlx::query(
        "WITH due AS ( \
           SELECT user_id FROM segments.segment_dirty_users \
           WHERE (lease_id IS NULL OR lease_until < clock_timestamp()) \
             AND due_at <= clock_timestamp() \
           ORDER BY due_at LIMIT $1 FOR UPDATE SKIP LOCKED \
         ) \
         UPDATE segments.segment_dirty_users d \
         SET lease_id = $2, lease_until = clock_timestamp() + interval '30 seconds', \
             attempts = d.attempts + 1 \
         FROM due WHERE d.user_id = due.user_id \
         RETURNING d.user_id, d.segment_ids, d.reason, d.attempts",
    )
    .bind(limit)
    .bind(lease_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .iter()
        .map(|r| DirtyUser {
            user_id: r.get("user_id"),
            segment_ids: r.get("segment_ids"),
            reason: r.get("reason"),
            attempts: r.get("attempts"),
        })
        .collect())
}

pub async fn complete_dirty_reason<'e>(
    pool: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    user_id: &str,
    lease_id: Uuid,
) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "DELETE FROM segments.segment_dirty_users \
         WHERE user_id = $1 AND lease_id = $2 AND lease_until>clock_timestamp() \
         RETURNING reason",
    )
    .bind(user_id)
    .bind(lease_id)
    .fetch_optional(pool)
    .await?)
}

pub async fn complete_dirty<'e>(
    pool: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    user_id: &str,
    lease_id: Uuid,
) -> Result<bool> {
    Ok(complete_dirty_reason(pool, user_id, lease_id)
        .await?
        .is_some())
}

pub async fn release_dirty(
    pool: &PgPool,
    user_id: &str,
    lease_id: Uuid,
    error: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE segments.segment_dirty_users SET lease_id = NULL, lease_until = NULL, \
         last_error = $3, due_at = clock_timestamp() + interval '5 seconds' \
         WHERE user_id = $1 AND lease_id = $2",
    )
    .bind(user_id)
    .bind(lease_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Expiry can change a nonmember without any new events. Walk the profile
/// primary key in bounded pages and advance only when the enqueue commits.
pub async fn enqueue_absence_sweep(pool: &PgPool, limit: i64) -> Result<u64> {
    let mut tx = pool.begin().await?;
    let candidates = absence_sweep_page(&mut tx, limit).await?;
    let inserted = sqlx::query(
        "INSERT INTO segments.segment_dirty_users (user_id, reason)
         SELECT unnest($1::text[]), 'absence_sweep'
         ON CONFLICT (user_id) DO NOTHING",
    )
    .bind(&candidates)
    .execute(&mut *tx)
    .await?;
    advance_absence_sweep_cursor(&mut tx, &candidates, limit).await?;
    tx.commit().await?;
    Ok(inserted.rows_affected())
}

/// Lock the sweep cursor and read the next bounded profile page.
pub(super) async fn absence_sweep_page(
    conn: &mut sqlx::PgConnection,
    limit: i64,
) -> Result<Vec<String>> {
    let after: Option<String> =
        sqlx::query_scalar("SELECT after_user_id FROM segments.sweep_cursor FOR UPDATE")
            .fetch_optional(&mut *conn)
            .await?
            .flatten();
    let candidates: Vec<String> = sqlx::query_scalar(
        "SELECT user_id FROM identity.profiles
         WHERE user_id > $1 AND status='active' AND erased_at IS NULL
         ORDER BY user_id LIMIT $2",
    )
    .bind(after.as_deref().unwrap_or_default())
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    Ok(candidates)
}

/// Advance the sweep cursor to the last processed profile page boundary.
pub(super) async fn advance_absence_sweep_cursor(
    conn: &mut sqlx::PgConnection,
    candidates: &[String],
    limit: i64,
) -> Result<()> {
    let next = candidates
        .last()
        .filter(|_| candidates.len() as i64 == limit);
    sqlx::query(
        "INSERT INTO segments.sweep_cursor (after_user_id) VALUES ($1)
         ON CONFLICT (singleton) DO UPDATE SET after_user_id = EXCLUDED.after_user_id
         WHERE segments.sweep_cursor.after_user_id IS DISTINCT FROM EXCLUDED.after_user_id",
    )
    .bind(next)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

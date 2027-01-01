use serde_json::Value;
use sqlx::postgres::PgPool;
use sqlx::PgConnection;

use crate::{Result, StorageError};

// ---------------------------------------------------------------------------
// Retention purge
// ---------------------------------------------------------------------------

pub async fn event_partition_names(pool: &PgPool) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT child.relname FROM pg_inherits i \
         JOIN pg_class parent ON parent.oid = i.inhparent \
         JOIN pg_class child ON child.oid = i.inhrelid \
         JOIN pg_namespace ns ON ns.oid = child.relnamespace \
         WHERE parent.relname='events' AND ns.nspname='events'",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.0).collect())
}

/// Only `events_pYYYYMMDD` child tables may be interpolated into DDL/DML.
fn valid_event_partition_name(name: &str) -> bool {
    name.strip_prefix("events_p").is_some_and(|digits| {
        digits.len() == 8
            && digits.chars().all(|c| c.is_ascii_digit())
            && chrono::NaiveDate::parse_from_str(digits, "%Y%m%d").is_ok()
    })
}

pub async fn drop_event_partition(conn: &mut PgConnection, name: &str) -> Result<()> {
    if !valid_event_partition_name(name) {
        return Err(StorageError::Invalid(format!(
            "invalid event partition name: {name}"
        )));
    }
    let held: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM events.partition_holds WHERE partition_name = $1)",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await?;
    if held {
        return Err(StorageError::Conflict(format!(
            "partition_held: {name} is held for backfill and cannot be dropped"
        )));
    }
    let digits = name.trim_start_matches("events_p");
    let day = chrono::NaiveDate::parse_from_str(digits, "%Y%m%d")
        .map_err(|_| StorageError::Invalid(format!("invalid event partition name: {name}")))?;
    // Acquire the partition lock before touching the rollup, in the same
    // order as an event writer. The caller wraps both changes in a
    // transaction, so a rollup failure must also roll back the drop.
    sqlx::query(&format!("DROP TABLE IF EXISTS events.{name}"))
        .execute(&mut *conn)
        .await?;
    let day_start = day.and_time(chrono::NaiveTime::MIN).and_utc().timestamp();
    let day_end = day_start + 86_400;
    sqlx::query(
        "DELETE FROM analytics.event_volume_hourly \
         WHERE bucket >= $1 AND bucket < $2",
    )
    .bind(day_start)
    .bind(day_end)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM analytics.projection_buckets b \
         USING analytics.projection_defs d \
         WHERE d.projection_id = b.projection_id AND d.version = b.version \
         AND (d.definition->>'bucket' = 'none' \
              OR (d.definition->>'bucket' = 'week' \
                  AND b.bucket_start > to_timestamp($1) - interval '7 days' \
                  AND b.bucket_start < to_timestamp($2)) \
              OR (d.definition->>'bucket' IN ('hour','day') \
                  AND b.bucket_start >= to_timestamp($1) \
                  AND b.bucket_start < to_timestamp($2)))",
    )
    .bind(day_start)
    .bind(day_end)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE analytics.projection_state \
         SET watermark_floor = GREATEST(COALESCE(watermark_floor, to_timestamp($1)), to_timestamp($1)), \
             updated_at = now()",
    )
    .bind(day_end)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn count_partition_rows(pool: &PgPool, name: &str) -> Result<i64> {
    if !valid_event_partition_name(name) {
        return Err(StorageError::Invalid(format!(
            "invalid event partition name: {name}"
        )));
    }
    let (n,): (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM events.{name}"))
        .fetch_one(pool)
        .await?;
    Ok(n)
}

async fn count_where(pool: &PgPool, sql: &str) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(pool).await?;
    Ok(n)
}

/// Run a fixed batched-delete statement (10k rows/tx) until it deletes 0.
async fn batch_delete(conn: &mut PgConnection, sql: &str) -> Result<i64> {
    let mut total: i64 = 0;
    loop {
        let n = sqlx::query(sql).execute(&mut *conn).await?.rows_affected();
        total += n as i64;
        if n < 10000 {
            break;
        }
    }
    Ok(total)
}

#[derive(Debug, Clone, Default)]
pub struct RetentionCounts {
    pub ingest_dedupe: i64,
    pub provider_events: i64,
    pub journey_runs: i64,
    pub jobs_done: i64,
    pub jobs_dead: i64,
    pub analytics_rollups: i64,
    pub projection_buckets: i64,
    pub send_ledger: i64,
    pub audit_log: i64,
    pub export_jobs: i64,
    pub deletion_requests: i64,
}

/// Candidate counts for purge targets other than event partitions.
/// `cutoff` = now - days rendered by the engine per target via intervals.
pub async fn retention_candidates(pool: &PgPool) -> Result<RetentionCounts> {
    Ok(RetentionCounts {
        ingest_dedupe: count_where(
            pool,
            "SELECT count(*) FROM events.ingest_dedupe WHERE expires_at < clock_timestamp()",
        )
        .await?,
        provider_events: count_where(
            pool,
            "SELECT count(*) FROM delivery.provider_events \
             WHERE received_at < clock_timestamp() - interval '30 days'",
        )
        .await?,
        journey_runs: count_where(
            pool,
            "SELECT count(*) FROM journeys.journey_runs \
             WHERE ended_at IS NOT NULL AND status IN ('completed','exited','cancelled','failed') \
             AND ended_at < clock_timestamp() - interval '90 days'",
        )
        .await?,
        jobs_done: count_where(
            pool,
            "SELECT count(*) FROM delivery.jobs \
             WHERE status='completed' AND updated_at < clock_timestamp() - interval '7 days'",
        )
        .await?,
        jobs_dead: count_where(
            pool,
            "SELECT count(*) FROM delivery.jobs \
             WHERE status='dead' AND updated_at < clock_timestamp() - interval '14 days'",
        )
        .await?,
        analytics_rollups: count_where(
            pool,
            "SELECT count(*) FROM analytics.user_daily_features \
             WHERE day < (CURRENT_DATE - 180)",
        )
        .await?,
        projection_buckets: count_where(
            pool,
            "SELECT count(*) FROM analytics.projection_buckets b \
             JOIN analytics.projection_defs d \
               ON d.projection_id = b.projection_id AND d.version = b.version \
             WHERE d.retention_days IS NOT NULL \
               AND d.definition->>'bucket' <> 'none' \
               AND b.bucket_start < clock_timestamp() - make_interval(days => d.retention_days)",
        )
        .await?,
        send_ledger: count_where(
            pool,
            "SELECT count(*) FROM delivery.send_ledger \
             WHERE created_at < clock_timestamp() - interval '365 days'",
        )
        .await?,
        audit_log: count_where(
            pool,
            "SELECT count(*) FROM app.audit_log \
             WHERE created_at < clock_timestamp() - interval '365 days'",
        )
        .await?,
        export_jobs: count_where(
            pool,
            "SELECT count(*) FROM analytics.export_jobs \
             WHERE created_at < clock_timestamp() - interval '7 days' \
             AND status IN ('completed','failed','cancelled')",
        )
        .await?,
        deletion_requests: count_where(
            pool,
            "SELECT count(*) FROM identity.deletion_requests \
             WHERE requested_at < clock_timestamp() - interval '365 days' \
             AND status IN ('completed','failed','cancelled')",
        )
        .await?,
    })
}

/// Expired export file paths (engine deletes files, then rows).
pub async fn expired_export_paths(pool: &PgPool) -> Result<Vec<(uuid::Uuid, String)>> {
    let rows: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT export_id, file_path FROM analytics.export_jobs \
         WHERE file_path IS NOT NULL \
         AND created_at < clock_timestamp() - interval '7 days' \
         AND status IN ('completed','failed','cancelled')",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub struct RetentionDeleted {
    pub ingest_dedupe: i64,
    pub provider_events: i64,
    pub journey_runs: i64,
    pub jobs_done: i64,
    pub jobs_dead: i64,
    pub analytics_rollups: i64,
    pub projection_buckets: i64,
    pub send_ledger: i64,
    pub audit_log: i64,
    pub export_jobs: i64,
    pub deletion_requests: i64,
}

/// Drain expired dedupe rows through the bounded public purge API.
async fn drain_expired_dedupe(conn: &mut PgConnection) -> Result<i64> {
    let store = crate::dedupe::DedupeStore::from_env();
    let batch = store.config().purge_batch_rows();
    let mut total = 0i64;
    loop {
        let n = store.purge_expired(&mut *conn).await?;
        total += n as i64;
        if n < batch as u64 {
            break;
        }
    }
    Ok(total)
}

pub async fn retention_delete_all(conn: &mut PgConnection) -> Result<RetentionDeleted> {
    Ok(RetentionDeleted {
        ingest_dedupe: drain_expired_dedupe(conn).await?,
        provider_events: batch_delete(
            conn,
            "DELETE FROM delivery.provider_events WHERE ctid IN \
             (SELECT ctid FROM delivery.provider_events \
              WHERE received_at < clock_timestamp() - interval '30 days' LIMIT 10000)",
        )
        .await?,
        journey_runs: batch_delete(
            conn,
            "DELETE FROM journeys.journey_runs WHERE run_id IN \
             (SELECT run_id FROM journeys.journey_runs \
              WHERE ended_at IS NOT NULL AND status IN ('completed','exited','cancelled','failed') \
              AND ended_at < clock_timestamp() - interval '90 days' LIMIT 10000)",
        )
        .await?,
        jobs_done: batch_delete(
            conn,
            "DELETE FROM delivery.jobs WHERE job_id IN \
             (SELECT job_id FROM delivery.jobs \
              WHERE status='completed' AND updated_at < clock_timestamp() - interval '7 days' \
              LIMIT 10000)",
        )
        .await?,
        jobs_dead: batch_delete(
            conn,
            "DELETE FROM delivery.jobs WHERE job_id IN \
             (SELECT job_id FROM delivery.jobs \
              WHERE status='dead' AND updated_at < clock_timestamp() - interval '14 days' \
              LIMIT 10000)",
        )
        .await?,
        analytics_rollups: batch_delete(
            conn,
            "DELETE FROM analytics.user_daily_features WHERE ctid IN \
             (SELECT ctid FROM analytics.user_daily_features \
              WHERE day < (CURRENT_DATE - 180) LIMIT 10000)",
        )
        .await?,
        projection_buckets: batch_delete(
            conn,
            "DELETE FROM analytics.projection_buckets WHERE ctid IN \
             (SELECT b.ctid FROM analytics.projection_buckets b \
              JOIN analytics.projection_defs d \
                ON d.projection_id = b.projection_id AND d.version = b.version \
              WHERE d.retention_days IS NOT NULL \
                AND d.definition->>'bucket' <> 'none' \
                AND b.bucket_start < clock_timestamp() - make_interval(days => d.retention_days) \
              LIMIT 10000)",
        )
        .await?,
        send_ledger: batch_delete(
            conn,
            "DELETE FROM delivery.send_ledger WHERE message_id IN \
             (SELECT message_id FROM delivery.send_ledger \
              WHERE created_at < clock_timestamp() - interval '365 days' LIMIT 10000)",
        )
        .await?,
        // NOTE: deleting the oldest audit rows leaves the new head's
        // prev_hash pointing at a deleted entry; verify treats the first
        // surviving row's prev as unchecked (see engine verify_audit).
        audit_log: batch_delete(
            conn,
            "DELETE FROM app.audit_log WHERE seq IN \
             (SELECT seq FROM app.audit_log \
              WHERE created_at < clock_timestamp() - interval '365 days' LIMIT 10000)",
        )
        .await?,
        export_jobs: batch_delete(
            conn,
            "DELETE FROM analytics.export_jobs WHERE export_id IN \
             (SELECT export_id FROM analytics.export_jobs \
              WHERE created_at < clock_timestamp() - interval '7 days' \
              AND status IN ('completed','failed','cancelled') LIMIT 10000)",
        )
        .await?,
        deletion_requests: batch_delete(
            conn,
            "DELETE FROM identity.deletion_requests WHERE request_id IN \
             (SELECT request_id FROM identity.deletion_requests \
              WHERE requested_at < clock_timestamp() - interval '365 days' \
              AND status IN ('completed','failed','cancelled') LIMIT 10000)",
        )
        .await?,
    })
}

#[derive(Debug, Clone)]
pub struct ClaimedRetention {
    pub job_id: uuid::Uuid,
    pub lease_id: uuid::Uuid,
}

/// Claim one due retention.purge job (worker scheduler enqueues daily),
/// including an expired processing lease so a crashed worker cannot strand it.
pub async fn claim_retention_job(pool: &PgPool) -> Result<Option<ClaimedRetention>> {
    let mut tx = pool.begin().await?;
    let row: Option<(uuid::Uuid,)> = sqlx::query_as(
        "SELECT job_id FROM delivery.jobs \
         WHERE kind='retention.purge' AND (\
           (status IN ('pending','failed') AND due_at <= clock_timestamp()) \
           OR (status = 'processing' AND lease_until < clock_timestamp())) \
         ORDER BY due_at, job_id LIMIT 1 FOR UPDATE SKIP LOCKED",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((job_id,)) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    let lease_id = uuid::Uuid::now_v7();
    sqlx::query(
        "UPDATE delivery.jobs SET status='processing', lease_id=$2, \
         lease_until=clock_timestamp()+interval '60 seconds', attempt=attempt+1, \
         updated_at=clock_timestamp() WHERE job_id=$1",
    )
    .bind(job_id)
    .bind(lease_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(ClaimedRetention { job_id, lease_id }))
}

/// Complete only while the caller still owns the processing lease.
pub async fn complete_job(
    pool: &PgPool,
    job_id: uuid::Uuid,
    lease_id: uuid::Uuid,
    result: &Value,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE delivery.jobs SET status='completed', completed_at=clock_timestamp(), \
         lease_id=NULL, lease_until=NULL, result=$3, updated_at=clock_timestamp() \
         WHERE job_id=$1 AND lease_id=$2 AND status='processing'",
    )
    .bind(job_id)
    .bind(lease_id)
    .bind(result)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

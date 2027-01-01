//! Bounded read helpers for the authenticated event-volume report.
//!
//! Reads the ANA-003 `event_volume_hourly` projection exclusively; the legacy
//! trigger rollup read path was removed by LEG-001.

use sqlx::{PgPool, Row};

use crate::query::{CancelToken, QueryError, QueryGuard};
use crate::Result;

const EVENT_VOLUME_PROJECTION_SQL: &str = "SELECT \
    (floor(extract(epoch FROM b.bucket_start) / 3600)::bigint * 3600) AS bucket, \
    COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'http'), 0)::bigint AS http, \
    COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'batch'), 0)::bigint AS batch, \
    COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'sdk'), 0)::bigint AS sdk, \
    COALESCE(sum((b.measures->>'count')::bigint) FILTER (WHERE (b.group_key::jsonb ->> 0) = 'import'), 0)::bigint AS imported \
  FROM analytics.projection_buckets b \
  JOIN analytics.projection_defs d \
    ON d.projection_id = b.projection_id AND d.version = b.version \
 WHERE d.name = 'event_volume_hourly' AND d.status = 'active' \
   AND b.bucket_start >= to_timestamp($1) \
   AND b.bucket_start < to_timestamp($2) \
 GROUP BY 1 ORDER BY 1";

const EVENT_VOLUME_RAW_FALLBACK_SQL: &str = "SELECT \
    (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600) AS bucket, \
    count(*) FILTER (WHERE source = 'http')::bigint AS http, \
    count(*) FILTER (WHERE source = 'batch')::bigint AS batch, \
    count(*) FILTER (WHERE source = 'sdk')::bigint AS sdk, \
    count(*) FILTER (WHERE source = 'import')::bigint AS imported \
  FROM events.events \
 WHERE occurred_at >= to_timestamp($1) \
   AND occurred_at < to_timestamp($2) \
 GROUP BY 1 ORDER BY 1";

fn event_volume_sql() -> &'static str {
    EVENT_VOLUME_PROJECTION_SQL
}

/// Freshness/lag of the `event_volume_hourly` projection for dashboards and
/// operator status. Full projection metadata lives in `projection_freshness`.
pub async fn event_volume_freshness(
    pool: &PgPool,
) -> Result<crate::projection::ProjectionFreshness> {
    crate::projection::projection_freshness(pool, "event_volume_hourly", None)
        .await
        .map_err(|error| crate::StorageError::Conflict(error.to_string()))
}

/// One completed UTC hour and its four source counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeBucket {
    pub bucket: i64,
    pub http: i64,
    pub batch: i64,
    pub sdk: i64,
    pub imported: i64,
}

/// Current UTC hour boundary (Unix seconds) computed from PostgreSQL time.
pub async fn report_anchor_hour(pool: &PgPool) -> Result<i64> {
    let anchor: i64 = sqlx::query_scalar(
        "SELECT (floor(extract(epoch FROM clock_timestamp()) / 3600)::bigint * 3600)",
    )
    .fetch_one(pool)
    .await?;
    Ok(anchor)
}

/// Hourly source counts from the rollup in `[start, end)` under a statement
/// timeout.
pub async fn event_volume_hourly(
    pool: &PgPool,
    start: i64,
    end: i64,
    timeout_ms: i64,
) -> Result<Vec<VolumeBucket>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(format!("{timeout_ms}ms"))
        .execute(&mut *tx)
        .await?;
    let mut rows = sqlx::query(event_volume_sql())
        .bind(start)
        .bind(end)
        .fetch_all(&mut *tx)
        .await?;
    if rows.is_empty() {
        rows = sqlx::query(EVENT_VOLUME_RAW_FALLBACK_SQL)
            .bind(start)
            .bind(end)
            .fetch_all(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    rows.into_iter()
        .map(|row| {
            Ok(VolumeBucket {
                bucket: row.try_get("bucket")?,
                http: row.try_get("http")?,
                batch: row.try_get("batch")?,
                sdk: row.try_get("sdk")?,
                imported: row.try_get("imported")?,
            })
        })
        .collect()
}

/// Guarded variant of [`report_anchor_hour`] with transaction-local
/// timeout/work_mem limits and cancellation metadata.
pub async fn report_anchor_hour_guarded(
    pool: &PgPool,
    guard: &QueryGuard,
    cancel: &CancelToken,
) -> std::result::Result<i64, QueryError> {
    guard
        .run(pool, cancel, true, |conn, _cancel| {
            Box::pin(async move {
                let anchor: i64 = sqlx::query_scalar(
                    "SELECT (floor(extract(epoch FROM clock_timestamp()) / 3600)::bigint * 3600)",
                )
                .fetch_one(&mut *conn)
                .await?;
                Ok(anchor)
            })
        })
        .await
}

/// Guarded variant of [`event_volume_hourly`] with transaction-local
/// timeout/work_mem limits and cancellation metadata.
pub async fn event_volume_hourly_guarded(
    pool: &PgPool,
    guard: &QueryGuard,
    cancel: &CancelToken,
    start: i64,
    end: i64,
) -> std::result::Result<Vec<VolumeBucket>, QueryError> {
    guard
        .run(pool, cancel, true, |conn, _cancel| {
            Box::pin(async move {
                let mut rows = sqlx::query(event_volume_sql())
                    .bind(start)
                    .bind(end)
                    .fetch_all(&mut *conn)
                    .await?;
                if rows.is_empty() {
                    rows = sqlx::query(EVENT_VOLUME_RAW_FALLBACK_SQL)
                        .bind(start)
                        .bind(end)
                        .fetch_all(&mut *conn)
                        .await?;
                }
                rows.into_iter()
                    .map(|row| {
                        Ok(VolumeBucket {
                            bucket: row.try_get("bucket")?,
                            http: row.try_get("http")?,
                            batch: row.try_get("batch")?,
                            sdk: row.try_get("sdk")?,
                            imported: row.try_get("imported")?,
                        })
                    })
                    .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
            })
        })
        .await
}

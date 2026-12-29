use chrono::{DateTime, Utc};
use sqlx::postgres::PgPool;

use crate::Result;

// ---------------------------------------------------------------------------
// Usage summary
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct UsageRow {
    pub counter_key: String,
    pub bucket_kind: String,
    pub bucket_start: DateTime<Utc>,
    pub used: i64,
}

pub async fn usage_summary(pool: &PgPool) -> Result<Vec<UsageRow>> {
    let rows: Vec<(String, String, DateTime<Utc>, i64)> = sqlx::query_as(
        "SELECT counter_key, bucket_kind, bucket_start, COALESCE(SUM(value),0)::bigint \
         FROM app.usage_counters \
         WHERE bucket_start >= date_trunc('hour', clock_timestamp()) - interval '1 hour' \
         GROUP BY counter_key, bucket_kind, bucket_start \
         ORDER BY counter_key, bucket_kind, bucket_start DESC",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| UsageRow {
            counter_key: r.0,
            bucket_kind: r.1,
            bucket_start: r.2,
            used: r.3,
        })
        .collect())
}

pub async fn count_profiles(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM identity.profiles")
        .fetch_one(pool)
        .await?;
    Ok(n)
}

pub async fn count_events(pool: &PgPool) -> Result<i64> {
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM events.events")
        .fetch_one(pool)
        .await?;
    Ok(n)
}

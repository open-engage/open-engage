use chrono::{DateTime, Utc};
use sqlx::PgPool;

use open_engage_storage::ingestion as gdb;

use super::*;

// ---------------------------------------------------------------- quota

fn bucket_start(now: DateTime<Utc>, kind: &str) -> DateTime<Utc> {
    let secs = now.timestamp();
    let start = match kind {
        "1s" => secs,
        "1m" => secs - secs.rem_euclid(60),
        _ => secs - secs.rem_euclid(3600),
    };
    DateTime::from_timestamp(start, 0).unwrap_or(now)
}

fn bucket_seconds(kind: &str) -> i64 {
    match kind {
        "1s" => 1,
        "1m" => 60,
        _ => 3600,
    }
}

/// Admission check + increment over sharded counters. Returns the tightest
/// bucket's rate info for response headers. Limits and current usage are
/// fetched in two batched queries (not one round-trip per bucket).
#[allow(clippy::result_large_err)]
pub async fn admit(pool: &PgPool, event_delta: i64, is_batch: bool) -> Result<RateInfo> {
    let mut tx = pool.begin().await?;
    let now = gdb::now(&mut tx).await?;
    let request_bucket = if is_batch {
        (
            "rl.ingest.batch",
            "1m",
            "ingest.batch_requests_per_minute",
            DEFAULT_BATCH_REQUESTS_PER_MINUTE,
            1,
        )
    } else {
        (
            "rl.ingest.single",
            "1m",
            "ingest.single_requests_per_minute",
            DEFAULT_SINGLE_REQUESTS_PER_MINUTE,
            1,
        )
    };
    let buckets: [(&str, &str, &str, i64, i64); 4] = [
        (
            "ingest.events",
            "1s",
            "ingest.events_per_second",
            DEFAULT_EVENTS_PER_SECOND,
            event_delta,
        ),
        (
            "ingest.events",
            "1m",
            "ingest.events_per_minute",
            DEFAULT_EVENTS_PER_MINUTE,
            event_delta,
        ),
        (
            "ingest.events",
            "1h",
            "ingest.events_per_hour",
            DEFAULT_EVENTS_PER_HOUR,
            event_delta,
        ),
        request_bucket,
    ];
    let limit_keys: Vec<&str> = buckets.iter().map(|b| b.2).collect();
    let limits = gdb::get_limits(&limit_keys, &mut tx).await?;
    let usage_keys: Vec<(String, String, DateTime<Utc>)> = buckets
        .iter()
        .map(|(counter_key, kind, ..)| {
            (
                (*counter_key).to_string(),
                (*kind).to_string(),
                bucket_start(now, kind),
            )
        })
        .collect();
    let usage = gdb::usage_totals(&usage_keys, &mut tx).await?;

    let mut tightest: Option<RateInfo> = None;
    for (counter_key, kind, limit_key, default_limit, delta) in &buckets {
        let limit = limits.get(*limit_key).copied().unwrap_or(*default_limit);
        let start = bucket_start(now, kind);
        let used = usage
            .get(&((*counter_key).to_string(), (*kind).to_string()))
            .copied()
            .unwrap_or(0);
        let retry_after = (start.timestamp() + bucket_seconds(kind) - now.timestamp()).max(1);
        let rate = RateInfo {
            limit,
            remaining: (limit - used - delta).max(0),
            reset: start.timestamp() + bucket_seconds(kind),
            retry_after,
        };
        let is_event_bucket = *counter_key == "ingest.events";
        if used + delta > limit {
            let code = if is_event_bucket {
                "quota_exceeded"
            } else {
                "rate_limited"
            };
            return Err(IngestError::RateLimited {
                code: code.to_string(),
                detail: format!("limit exceeded for {limit_key} (limit {limit})"),
                rate,
            });
        }
        let replace = match &tightest {
            None => true,
            Some(t) => rate.remaining < t.remaining,
        };
        if replace {
            tightest = Some(rate);
        }
    }
    for (counter_key, kind, _, _, delta) in &buckets {
        let start = bucket_start(now, kind);
        gdb::usage_increment(
            &mut tx,
            counter_key,
            kind,
            start,
            *delta,
            USAGE_COUNTER_SHARDS,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(tightest.unwrap_or(RateInfo {
        limit: 0,
        remaining: 0,
        reset: now.timestamp(),
        retry_after: 1,
    }))
}

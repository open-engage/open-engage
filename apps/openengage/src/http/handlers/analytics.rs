//! `GET /v1/analytics/event-volume?hours=24`. Existing read authorization;
//! dense UTC hourly counts by source from the PostgreSQL rollup.

use std::time::Duration;

use laravel::prelude::*;
use open_engage_contracts::codes;
use open_engage_domain::Scope;
use open_engage_storage::analytics::VolumeBucket;
use open_engage_storage::query::{
    CancelToken, QueryError, QueryGuard, QueryRole, request_query_cancel,
};
use open_engage_storage::scheduler::{Work, WorkClass};
use open_engage_storage::EventVolumeProjectionStore;
use serde_json::{Value, json};
use tracing::Instrument;

use super::common::{auth_problem, field_err, json_resp, query_param, service_unavailable};
use crate::analytics::{
    HOUR_SECONDS, QUERY_TIMEOUT_MS, REPORT_CONCURRENCY, dense_buckets, parse_hour_range,
};
use crate::http::auth::authorize;

fn parse_hours(request: &Request) -> Result<i64, Response> {
    parse_hour_range(query_param(request, "hours").as_deref()).ok_or_else(invalid_hours)
}

fn invalid_hours() -> Response {
    field_err(
        "hours",
        codes::INVALID_PAYLOAD,
        "hours must be an integer between 1 and 720.",
    )
}

fn bucket_json(bucket: &VolumeBucket) -> Value {
    json!({
        "bucket": bucket.bucket,
        "http": bucket.http,
        "batch": bucket.batch,
        "sdk": bucket.sdk,
        "imported": bucket.imported,
    })
}

fn render_report(start: i64, end: i64, hours: i64, buckets: &[VolumeBucket]) -> Response {
    let buckets: Vec<Value> = buckets.iter().map(bucket_json).collect();
    json_resp(
        json!({
            "start": start,
            "end": end,
            "hours": hours,
            "buckets": buckets,
        }),
        200,
    )
}

async fn event_volume(request: Request) -> laravel::Result<Response> {
    let started = std::time::Instant::now();
    let span = tracing::info_span!(
        "analytics.query",
        kind = "event_volume",
        duration_ms = tracing::field::Empty,
        outcome = tracing::field::Empty,
    );
    let response = event_volume_inner(request).instrument(span.clone()).await;
    let duration = started.elapsed();
    span.record("duration_ms", duration.as_millis() as u64);
    span.record(
        "outcome",
        if response.status().is_success() {
            "ok"
        } else {
            "error"
        },
    );
    crate::metrics::observe_analytics_query("event_volume", duration);
    Ok(response)
}

async fn event_volume_inner(request: Request) -> Response {
    if let Err(err) = authorize(&request, Scope::Read).await {
        return auth_problem(err);
    }
    let hours = match parse_hours(&request) {
        Ok(hours) => hours,
        Err(response) => return response,
    };
    let svc = match crate::services::services().await {
        Ok(svc) => svc,
        Err(_) => {
            crate::metrics::record_analytics_query_failed("unavailable");
            crate::metrics::record_failure("analytics_query", "analytics");
            return service_unavailable("The event-volume report is unavailable.");
        }
    };
    let estimate_bytes = (hours as usize).saturating_mul(256);
    let Ok(_queue_permit) = svc.analytics_queue.try_acquire(1, estimate_bytes) else {
        crate::metrics::record_queue_rejected("analytics", "queue_full");
        crate::metrics::record_admission_deferred("analytics", "queue_full");
        return temporary_busy();
    };
    let memory_reserve = (svc.resources.analytics_memory_limit_bytes / REPORT_CONCURRENCY).max(1);
    let Ok(_memory_permit) = svc.analytics_memory.try_acquire(memory_reserve) else {
        crate::metrics::record_queue_rejected("analytics", "memory_full");
        crate::metrics::record_admission_deferred("analytics", "memory_full");
        return temporary_busy();
    };
    let _scheduler_permit = match svc
        .scheduler
        .admit(Work::default_tenant(WorkClass::Analytics))
        .await
    {
        Ok(permit) => permit,
        Err(error) => {
            tracing::warn!(
                work_class = WorkClass::Analytics.as_str(),
                %error,
                "analytics report deferred by scheduler"
            );
            crate::metrics::record_analytics_query_failed("backpressure");
            crate::metrics::record_failure("analytics_query", "analytics");
            return temporary_busy_after(
                svc.scheduler.backpressure().retry_after_secs(),
            );
        }
    };
    let limits = svc
        .query_limits(QueryRole::Analytics)
        .cap_statement_timeout_ms(QUERY_TIMEOUT_MS as u64);
    let guard = QueryGuard::new(QueryRole::Analytics, limits);
    let cancel = CancelToken::new(QueryRole::Analytics);
    let projections = EventVolumeProjectionStore::new(svc.analytics_pool().clone());
    let end = match projections
        .report_anchor_hour_guarded(&guard, &cancel)
        .await
    {
        Ok(anchor) => anchor,
        Err(error) => {
            tracing::warn!(code = error.code(), %error, "event volume anchor query failed");
            crate::metrics::record_analytics_query_failed("query_failed");
            crate::metrics::record_failure("analytics_query", "analytics");
            return query_failure(error);
        }
    };
    let Some(start) = end.checked_sub(hours.saturating_mul(HOUR_SECONDS)) else {
        crate::metrics::record_analytics_query_failed("unavailable");
        return service_unavailable("The event-volume report is unavailable.");
    };
    if start >= end || (end - start) % HOUR_SECONDS != 0 {
        crate::metrics::record_analytics_query_failed("unavailable");
        return service_unavailable("The event-volume report is unavailable.");
    }
    let wait = Duration::from_millis(QUERY_TIMEOUT_MS as u64 + 1000);
    let outcome = tokio::time::timeout(
        wait,
        projections.event_volume_hourly_guarded(&guard, &cancel, start, end),
    )
    .await;
    let rows = match outcome {
        Ok(Ok(rows)) => rows,
        Ok(Err(error)) => {
            tracing::warn!(code = error.code(), %error, "event volume query failed");
            crate::metrics::record_analytics_query_failed("query_failed");
            crate::metrics::record_failure("analytics_query", "analytics");
            return query_failure(error);
        }
        Err(_) => {
            crate::metrics::record_analytics_query_failed("timeout");
            crate::metrics::record_query_cancellation("analytics", "timeout");
            crate::metrics::record_failure("analytics_query", "analytics");
            if let Err(error) =
                request_query_cancel(svc.api_pool(), &cancel, "query_timeout").await
            {
                tracing::warn!(
                    code = error.code(),
                    %error,
                    "event volume cancel request failed"
                );
            }
            return service_unavailable(
                "The event-volume report is temporarily unavailable.",
            );
        }
    };
    render_report(start, end, hours, &dense_buckets(start, end, rows))
}

fn query_failure(error: QueryError) -> Response {
    let detail = "The event-volume report is temporarily unavailable.";
    match error.backpressure() {
        Some(backpressure) => {
            service_unavailable(detail).with_header("retry-after", backpressure.retry_after_secs().to_string())
        }
        None => service_unavailable(detail),
    }
}

fn temporary_busy() -> Response {
    temporary_busy_after(1)
}

fn temporary_busy_after(seconds: u64) -> Response {
    service_unavailable("The event-volume report is temporarily busy.")
        .with_header("retry-after", seconds.to_string())
}

pub fn register(route: &mut Router) {
    route.get("/analytics/event-volume", event_volume);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::DEFAULT_HOURS;

    #[test]
    fn hours_parser_is_strictly_digits_and_bounded() {
        assert_eq!(parse_hour_range(Some("24")), Some(24));
        assert_eq!(parse_hour_range(Some("1")), Some(1));
        assert_eq!(parse_hour_range(Some("720")), Some(720));
        assert_eq!(parse_hour_range(None), Some(DEFAULT_HOURS));
        for bad in ["", "0", "721", "-1", "+24", "1.5", " 24"] {
            assert_eq!(parse_hour_range(Some(bad)), None, "{bad:?}");
        }
    }
}

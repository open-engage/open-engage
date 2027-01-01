//! `GET /v1/analytics/event-volume?hours=24`. Existing read authorization;
//! dense UTC hourly counts by source from the PostgreSQL rollup.

use std::time::Duration;

use laravel::prelude::*;
use open_engage_contracts::codes;
use open_engage_domain::Scope;
use open_engage_storage::analytics::VolumeBucket;
use open_engage_storage::{EventVolumeProjectionStore, ProjectionStore};
use serde_json::{Value, json};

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
    if let Err(err) = authorize(&request, Scope::Read).await {
        return Ok(auth_problem(err));
    }
    let hours = match parse_hours(&request) {
        Ok(hours) => hours,
        Err(response) => return Ok(response),
    };
    let svc = match crate::services::services().await {
        Ok(svc) => svc,
        Err(_) => {
            return Ok(service_unavailable(
                "The event-volume report is unavailable.",
            ));
        }
    };
    let estimate_bytes = (hours as usize).saturating_mul(256);
    let Ok(_queue_permit) = svc.analytics_queue.try_acquire(1, estimate_bytes) else {
        crate::metrics::record_queue_rejected("analytics", "queue_full");
        return Ok(temporary_busy());
    };
    let memory_reserve = (svc.resources.analytics_memory_limit_bytes / REPORT_CONCURRENCY).max(1);
    let Ok(_memory_permit) = svc.analytics_memory.try_acquire(memory_reserve) else {
        crate::metrics::record_queue_rejected("analytics", "memory_full");
        return Ok(temporary_busy());
    };
    let projections = EventVolumeProjectionStore::new(svc.analytics_pool().clone());
    let end = match projections.report_anchor_hour().await {
        Ok(anchor) => anchor,
        Err(_) => {
            return Ok(service_unavailable(
                "The event-volume report is unavailable.",
            ));
        }
    };
    let Some(start) = end.checked_sub(hours.saturating_mul(HOUR_SECONDS)) else {
        return Ok(service_unavailable(
            "The event-volume report is unavailable.",
        ));
    };
    if start >= end || (end - start) % HOUR_SECONDS != 0 {
        return Ok(service_unavailable(
            "The event-volume report is unavailable.",
        ));
    }
    let wait = Duration::from_millis(QUERY_TIMEOUT_MS as u64 + 1000);
    let outcome = tokio::time::timeout(
        wait,
        projections.event_volume_hourly(start, end, QUERY_TIMEOUT_MS),
    )
    .await;
    let rows = match outcome {
        Ok(Ok(rows)) => rows,
        _ => {
            return Ok(service_unavailable(
                "The event-volume report is temporarily unavailable.",
            ));
        }
    };
    Ok(render_report(
        start,
        end,
        hours,
        &dense_buckets(start, end, rows),
    ))
}

fn temporary_busy() -> Response {
    service_unavailable("The event-volume report is temporarily busy.")
        .with_header("retry-after", "1")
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

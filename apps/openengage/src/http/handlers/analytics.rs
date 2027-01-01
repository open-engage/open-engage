//! `GET /v1/analytics/event-volume?hours=24` (dense UTC hourly counts from the
//! PostgreSQL rollup) and `POST /v1/analytics/query` (bounded, admitted,
//! cancellable DataFusion SQL with result caching and honest freshness).

use std::sync::Arc;
use std::time::{Duration, Instant};

use laravel::http::middleware::{LimitBody, Timeout};
use laravel::prelude::*;
use open_engage_analytics::{AnalyticsError, AnalyticsQuery, QueryContext};
use open_engage_contracts::codes;
use open_engage_domain::Scope;
use open_engage_storage::analytics::VolumeBucket;
use open_engage_storage::query::{
    CancelToken, QueryError, QueryGuard, QueryRole, request_query_cancel,
};
use open_engage_storage::resources::BudgetError;
use open_engage_storage::scheduler::{Work, WorkClass};
use open_engage_storage::EventVolumeProjectionStore;
use serde_json::{Value, json};
use tracing::Instrument;

use super::common::{
    auth_problem, body_bytes, check_content_type, field_err, json_resp, parse_json_body, prob,
    problem_to_response, query_param, reject_unknown, service_unavailable,
};
use crate::analytics::{
    AnalyticsPayload, AnalyticsQueryGuard, CacheLookup, HOUR_SECONDS, QUERY_TIMEOUT_MS,
    REPORT_CONCURRENCY, dense_buckets, parse_hour_range, response_json, serialize_query_result,
};
use crate::http::auth::authorize;
use crate::services::Services;

const ANALYTICS_QUERY_BODY_LIMIT: usize = 16 * 1024;
const ANALYTICS_QUERY_ROUTE_TIMEOUT_SECS: u64 = 31;
const ANALYTICS_QUERY_EXTRA_TIMEOUT_MS: u64 = 500;
const ANALYTICS_MAX_AGE_LIMIT_MS: u64 = 86_400_000;
const ANALYTICS_QUERY_ESTIMATE_OVERHEAD: usize = 16 * 1024;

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

fn invalid_field(field: &str, message: &str) -> Response {
    field_err(field, codes::INVALID_PAYLOAD, message)
}

fn parse_query_request(request: &Request) -> Result<(String, Option<u64>), Response> {
    let bytes = body_bytes(request);
    if let Err(problem) = check_content_type(request, bytes) {
        return Err(problem_to_response(problem));
    }
    let body = match parse_json_body(bytes) {
        Ok(body) => body,
        Err(problem) => return Err(problem_to_response(problem)),
    };
    if let Err(problem) = reject_unknown(&body, &["sql", "max_age_ms"]) {
        return Err(problem_to_response(problem));
    }
    let Some(object) = body.as_object() else {
        return Err(invalid_field("", "body must be an object."));
    };
    let sql = match object.get("sql").and_then(Value::as_str) {
        Some(sql) if !sql.trim().is_empty() => sql.to_string(),
        _ => return Err(invalid_field("sql", "sql must be a non-empty string.")),
    };
    let max_age_ms = match object.get("max_age_ms") {
        None => None,
        Some(value) => match value.as_u64() {
            Some(ms) if ms <= ANALYTICS_MAX_AGE_LIMIT_MS => Some(ms),
            _ => {
                return Err(invalid_field(
                    "max_age_ms",
                    "max_age_ms must be an integer between 0 and 86400000.",
                ));
            }
        },
    };
    Ok((sql, max_age_ms))
}

struct ErrorSpec {
    status: u16,
    title: &'static str,
    detail: &'static str,
    retry_after: Option<u64>,
}

const ANALYTICS_ERROR_SPECS: [(&str, ErrorSpec); 15] = [
    (
        "analytics.invalid_query",
        ErrorSpec {
            status: 422,
            title: "Invalid Query",
            detail: "The analytics query is invalid.",
            retry_after: None,
        },
    ),
    (
        "analytics.invalid_projection",
        ErrorSpec {
            status: 422,
            title: "Invalid Projection",
            detail: "The analytics projection request is invalid.",
            retry_after: None,
        },
    ),
    (
        "analytics.invalid_limit",
        ErrorSpec {
            status: 422,
            title: "Invalid Limit",
            detail: "The analytics limit is invalid.",
            retry_after: None,
        },
    ),
    (
        "analytics.invalid_predicate",
        ErrorSpec {
            status: 422,
            title: "Invalid Predicate",
            detail: "The analytics predicate is invalid.",
            retry_after: None,
        },
    ),
    (
        "analytics.scan_limit_exceeded",
        ErrorSpec {
            status: 422,
            title: "Scan Limit Exceeded",
            detail: "The analytics query exceeded the configured scan limit.",
            retry_after: None,
        },
    ),
    (
        "analytics.pg_scan_limit_exceeded",
        ErrorSpec {
            status: 422,
            title: "Scan Limit Exceeded",
            detail: "The analytics query exceeded the configured PostgreSQL scan limit.",
            retry_after: None,
        },
    ),
    (
        "analytics.result_too_large",
        ErrorSpec {
            status: 422,
            title: "Result Too Large",
            detail: "The analytics query result exceeded the configured limit.",
            retry_after: None,
        },
    ),
    (
        "analytics.resource_exhausted",
        ErrorSpec {
            status: 422,
            title: "Resource Exhausted",
            detail: "The analytics query exceeded the configured resource limit.",
            retry_after: None,
        },
    ),
    (
        "analytics.freshness_unmet",
        ErrorSpec {
            status: 409,
            title: "Freshness Unmet",
            detail: "The analytics result is older than the requested freshness.",
            retry_after: None,
        },
    ),
    (
        "analytics.query_timeout",
        ErrorSpec {
            status: 504,
            title: "Gateway Timeout",
            detail: "The analytics query timed out.",
            retry_after: Some(1),
        },
    ),
    (
        "analytics.cancelled",
        ErrorSpec {
            status: 503,
            title: "Service Unavailable",
            detail: "The analytics query was cancelled.",
            retry_after: Some(1),
        },
    ),
    (
        "analytics.invalid_context",
        ErrorSpec {
            status: 500,
            title: "Internal Server Error",
            detail: "The analytics query context is invalid.",
            retry_after: None,
        },
    ),
    (
        "analytics.invalid_config",
        ErrorSpec {
            status: 500,
            title: "Internal Server Error",
            detail: "The analytics engine configuration is invalid.",
            retry_after: None,
        },
    ),
    (
        "analytics.engine_error",
        ErrorSpec {
            status: 500,
            title: "Internal Server Error",
            detail: "The analytics engine failed.",
            retry_after: None,
        },
    ),
    (
        "analytics.invalid_result",
        ErrorSpec {
            status: 500,
            title: "Internal Server Error",
            detail: "The analytics result is invalid.",
            retry_after: None,
        },
    ),
];

fn analytics_failure(error: &AnalyticsError) -> Response {
    let code = error.code();
    crate::metrics::record_analytics_query_failed(code);
    tracing::warn!(
        code,
        retryable = error.is_retryable(),
        "analytics query failed"
    );
    let matched = ANALYTICS_ERROR_SPECS
        .iter()
        .find(|(key, _)| *key == code)
        .map(|(_, spec)| spec);
    let (status, title, detail, retry_after) = match matched {
        Some(spec) => (spec.status, spec.title, spec.detail, spec.retry_after),
        None if error.is_retryable() => (
            503,
            "Service Unavailable",
            "The analytics query is temporarily unavailable.",
            Some(1),
        ),
        None => (
            500,
            "Internal Server Error",
            "The analytics query failed.",
            None,
        ),
    };
    let response = prob(status, code, title, detail);
    match retry_after {
        Some(seconds) => response.with_header("retry-after", seconds.to_string()),
        None => response,
    }
}

fn admission_busy(reason: &str, retry_after: u64) -> Response {
    crate::metrics::record_analytics_query_failed(reason);
    service_unavailable("The analytics query is temporarily busy.")
        .with_header("retry-after", retry_after.max(1).to_string())
}

fn render_payload(
    payload: &AnalyticsPayload,
    cached: bool,
    max_result_bytes: usize,
) -> Result<Response, AnalyticsError> {
    let body = response_json(payload, cached);
    let serialized = serde_json::to_vec(&body).map_err(|_| AnalyticsError::Engine {
        code: "analytics.engine_error",
    })?;
    if serialized.len() > max_result_bytes {
        return Err(AnalyticsError::ResourceExhausted {
            code: "analytics.result_too_large",
            detail: "result exceeded the configured byte bound".to_string(),
        });
    }
    Ok(json_resp(body, 200))
}

async fn execute_query(
    svc: &Services,
    sql: &str,
    max_age_ms: Option<u64>,
) -> Result<AnalyticsPayload, Response> {
    let estimate_bytes = sql.len().saturating_add(ANALYTICS_QUERY_ESTIMATE_OVERHEAD);
    let queue_permit = match svc.analytics_queue.try_acquire(1, estimate_bytes) {
        Ok(permit) => permit,
        Err(error) => {
            let reason = match error {
                BudgetError::ExceedsLimit { .. } => "limit_exceeded",
                BudgetError::Busy | BudgetError::TimedOut => "queue_full",
            };
            crate::metrics::record_queue_rejected("analytics", reason);
            return Err(admission_busy(reason, 1));
        }
    };
    let memory_reserve = svc.analytics_query_memory_bytes();
    let memory_permit = match svc.analytics_memory.try_acquire(memory_reserve) {
        Ok(permit) => permit,
        Err(_) => {
            crate::metrics::record_queue_rejected("analytics", "memory_full");
            return Err(admission_busy("memory_full", 1));
        }
    };
    let admission_permit = match svc
        .scheduler
        .admit(Work::default_tenant(WorkClass::Analytics))
        .await
    {
        Ok(permit) => permit,
        Err(error) => {
            tracing::warn!(
                work_class = WorkClass::Analytics.as_str(),
                %error,
                "analytics query deferred by scheduler"
            );
            return Err(admission_busy(
                "admission",
                svc.scheduler.backpressure().retry_after_secs(),
            ));
        }
    };
    let guard = AnalyticsQueryGuard::new(queue_permit, memory_permit, admission_permit);
    let timeout = Duration::from_millis(svc.resources.analytics_query_timeout_ms);
    let ctx = QueryContext {
        memory_limit_bytes: guard.memory_limit_bytes(),
        timeout,
        cancel: guard.cancellation_token(),
        max_result_rows: svc.resources.analytics_max_result_rows,
        freshness_requirement: max_age_ms.map(Duration::from_millis),
        ..QueryContext::default()
    };
    let deadline = timeout + Duration::from_millis(ANALYTICS_QUERY_EXTRA_TIMEOUT_MS);
    let engine = Arc::clone(&svc.analytics_engine);
    let outcome = tokio::time::timeout(
        deadline,
        engine.query(AnalyticsQuery::sql(sql.to_string()), &ctx),
    )
    .await;
    let result = match outcome {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => {
            guard.cancel();
            return Err(analytics_failure(&error));
        }
        Err(_) => {
            guard.cancel();
            return Err(analytics_failure(&AnalyticsError::Timeout {
                code: "analytics.query_timeout",
            }));
        }
    };
    match serialize_query_result(result, svc.resources.analytics_max_result_bytes) {
        Ok(payload) => Ok(payload),
        Err(error) => {
            guard.cancel();
            Err(analytics_failure(&error))
        }
    }
}

async fn analytics_query(request: Request) -> Response {
    if let Err(error) = authorize(&request, Scope::Read).await {
        return auth_problem(error);
    }
    let (sql, max_age_ms) = match parse_query_request(&request) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    let svc = match crate::services::services().await {
        Ok(svc) => svc,
        Err(_) => {
            crate::metrics::record_analytics_query_failed("service_unavailable");
            return service_unavailable("The analytics query is unavailable.");
        }
    };
    let started = Instant::now();
    let lookup = svc.analytics_cache.lookup(&sql, max_age_ms);
    match &lookup {
        CacheLookup::Hit(payload) => {
            crate::metrics::record_analytics_cache_lookup("hit");
            return match render_payload(
                payload,
                true,
                svc.resources.analytics_max_result_bytes,
            ) {
                Ok(response) => {
                    crate::metrics::observe_analytics_query("cache", started.elapsed());
                    response
                }
                Err(error) => analytics_failure(&error),
            };
        }
        CacheLookup::Stale => crate::metrics::record_analytics_cache_lookup("stale"),
        CacheLookup::Miss => crate::metrics::record_analytics_cache_lookup("miss"),
        CacheLookup::Disabled => {}
    }
    match execute_query(svc, &sql, max_age_ms).await {
        Ok(payload) => {
            let response = match render_payload(
                &payload,
                false,
                svc.resources.analytics_max_result_bytes,
            ) {
                Ok(response) => response,
                Err(error) => return analytics_failure(&error),
            };
            svc.analytics_cache.insert(sql, payload);
            crate::metrics::observe_analytics_query("query", started.elapsed());
            response
        }
        Err(response) => response,
    }
}

pub fn register(route: &mut Router) {
    route.get("/analytics/event-volume", event_volume);
    route
        .post("/analytics/query", analytics_query)
        .middleware(LimitBody::bytes(ANALYTICS_QUERY_BODY_LIMIT))
        .middleware(Timeout::after(Duration::from_secs(
            ANALYTICS_QUERY_ROUTE_TIMEOUT_SECS,
        )));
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

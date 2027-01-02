use super::*;
use chrono::Utc;
use laravel::inertia::{self, props};
use open_engage_engine::journeys as jeng;
use open_engage_storage::dashboard as dashstore;
use open_engage_storage::journeys as jstore;
use open_engage_storage::security as secstore;
use serde_json::{Value, json};

fn rate(converted: Option<i64>, entered: Option<i64>) -> Option<f64> {
    let (Some(c), Some(e)) = (converted, entered) else {
        return None;
    };
    if e <= 0 {
        None
    } else {
        Some(c as f64 / e as f64)
    }
}

pub(super) async fn overview(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let range = query
        .get("range")
        .and_then(|raw| dashstore::OverviewRange::parse(raw))
        .unwrap_or(dashstore::OverviewRange::Day);
    let metrics = match dashstore::overview_metrics_with_meta(&svc.pool, range, Utc::now()).await {
        Ok((metrics, meta)) => {
            if let Some(reason) = &meta.unavailable {
                tracing::warn!(source = meta.source, reason = %reason, "dashboard overview projection metadata unavailable");
            }
            metrics
        }
        Err(error) => {
            tracing::error!(%error, "dashboard overview metrics read failed");
            return Ok(fail(
                "Dashboard/Overview",
                &session,
                500,
                "internal_error",
                "overview metrics could not be read",
            ));
        }
    };
    let counters = secstore::usage_summary(&svc.pool).await.map_err(|error| {
        tracing::error!(%error, "dashboard usage read failed");
        laravel::abort(500)
    })?;
    let usage = json!({"counters": usage_counters_json(&counters)});
    let health = crate::http::handlers::ops::readiness(&state)
        .await
        .snapshot();
    let counts = dashstore::overview_counts(&svc.pool)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard overview counts failed");
            laravel::abort(500)
        })?;
    let audit_rows = secstore::list_audit(
        &svc.pool,
        &secstore::AuditFilter {
            event_type: None,
            actor_type: None,
            subject_type: None,
            subject_id: None,
            from: None,
            to: None,
            before_seq: None,
            limit: 10,
        },
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let runs = dashstore::active_journey_runs(&svc.pool).await;
    let journey_rows = jstore::list_journeys(&svc.pool, None, 0, 6).await;
    let (journeys, journeys_unavailable) = match (runs, journey_rows) {
        (Ok(active_runs), Ok(rows)) => {
            let journeys: Vec<Value> = rows
                .iter()
                .map(|journey| {
                    let mut value = jeng::journey_to_json(journey);
                    if let Some(obj) = value.as_object_mut() {
                        obj.insert(
                            "active_runs".to_string(),
                            json!(active_runs.get(&journey.journey_id).copied().unwrap_or(0)),
                        );
                    }
                    value
                })
                .collect();
            (journeys, false)
        }
        (Err(error), _) | (_, Err(error)) => {
            tracing::warn!(%error, "dashboard journey summary unavailable");
            (Vec::new(), true)
        }
    };
    let conversion_rate = rate(metrics.conversions_current, metrics.entered_current);
    let previous_conversion_rate = rate(metrics.conversions_previous, metrics.entered_previous);
    let conversion_rate_delta = match (conversion_rate, previous_conversion_rate) {
        (Some(current), Some(previous)) => Some(current - previous),
        _ => None,
    };
    let series: Vec<Value> = metrics
        .series
        .iter()
        .map(|bucket| {
            json!({
                "start": fmt_ts(bucket.start),
                "delivered": bucket.delivered,
                "engaged": bucket.engaged,
            })
        })
        .collect();
    let channels: Vec<Value> = metrics
        .channels
        .iter()
        .map(|channel| {
            let filter = if channel.channel == "in_app" {
                "in_app_webhook"
            } else {
                channel.channel.as_str()
            };
            let review_href = format!("/delivery-logs?channel={filter}&status=failures");
            json!({
                "channel": channel.channel,
                "label": channel.label,
                "sent": channel.sent,
                "delivered": channel.delivered,
                "failed": channel.failed,
                "engaged": channel.engaged,
                "opened": channel.opened,
                "clicked": channel.clicked,
                "telemetry_available": channel.telemetry_available,
                "review_href": review_href,
            })
        })
        .collect();
    let top_journeys: Vec<Value> = metrics
        .top_journeys
        .iter()
        .map(|journey| {
            json!({
                "journey_id": journey.journey_id.to_string(),
                "name": journey.name,
                "version": journey.version,
                "status": journey.status,
                "entered": journey.entered,
                "converted": journey.converted,
                "conversion_rate": journey.conversion_rate,
            })
        })
        .collect();
    let retention_days = raw_event_retention_days(&svc.pool).await?;
    let limits = limits_value_for_days(retention_days);
    let setup = dashstore::setup_progress(&svc.pool, retention_days)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "workspace setup progress unavailable");
            Value::Null
        });
    Ok(inertia::render(
        "Dashboard/Overview",
        props! {
            "health" => health,
            "setup" => setup,
            "usage" => usage,
            "counts" => json!({
                "segments": counts.segments,
                "journeys": counts.journeys,
                "destinations": counts.destinations,
            }),
            "journeys" => journeys,
            "journeys_unavailable" => journeys_unavailable,
            "sends_by_status" => dashstore::status_counts_json(&counts.sends_by_status),
            "outbound_by_status" => dashstore::status_counts_json(&counts.outbound_by_status),
            "audit" => json!({
                "data": audit_rows.iter().map(audit_json).collect::<Vec<_>>(),
                "next_cursor": Value::Null,
            }),
            "limits" => limits,
            "metrics" => json!({
                "range": metrics.range.as_str(),
                "start": fmt_ts(metrics.start),
                "end": fmt_ts(metrics.end),
                "previous_start": fmt_ts(metrics.previous_start),
                "total_profiles": metrics.total_profiles,
                "new_profiles": metrics.new_profiles,
                "previous_new_profiles": metrics.previous_new_profiles,
                "messages_sent": metrics.messages_sent,
                "previous_messages_sent": metrics.previous_messages_sent,
                "telemetry_available": metrics.telemetry_available,
                "series": series,
                "profile_series": metrics.profile_series,
                "journey_entered_series": metrics.journey_entered_series,
                "conversion_series": metrics.conversion_series,
                "channels": channels,
                "active_journeys": metrics.active_journeys,
                "paused_journeys": metrics.paused_journeys,
                "entered_current": metrics.entered_current,
                "entered_previous": metrics.entered_previous,
                "conversions_current": metrics.conversions_current,
                "conversions_previous": metrics.conversions_previous,
                "conversion_rate": conversion_rate,
                "previous_conversion_rate": previous_conversion_rate,
                "conversion_rate_delta": conversion_rate_delta,
                "journeys_unavailable": metrics.journeys_unavailable,
                "top_journeys": top_journeys,
            }),
            "session" => session_json(&session),
        },
    ))
}

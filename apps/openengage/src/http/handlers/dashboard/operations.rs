use super::*;
use laravel::inertia::{self, props};
use open_engage_engine::delivery as deng;
use open_engage_engine::import_engine::{error_json, job_json};
use open_engage_storage::dashboard as dashstore;
use open_engage_storage::delivery as dstore;
use open_engage_storage::imports as istore;
use serde_json::{Value, json};
use uuid::Uuid;

pub(super) async fn sends_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let user_id = query.get("user_id").cloned();
    let status = query.get("status").cloned();
    let channel = query.get("channel").cloned();
    let journey_id = query
        .get("journey_id")
        .and_then(|v| Uuid::parse_str(v).ok());
    let run_id = query.get("run_id").and_then(|v| Uuid::parse_str(v).ok());
    let after = signed_after(svc, &query);
    let rows = dstore::list_ledger(
        &svc.pool,
        user_id.as_deref(),
        status.as_deref(),
        channel.as_deref(),
        journey_id,
        run_id,
        after,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&dstore::LedgerRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last()
            .map(|l| deng::encode_cursor(&svc.config.master_key, l.created_at, &l.message_id))
    } else {
        None
    };
    Ok(inertia::render(
        "Dashboard/Sends",
        props! {
            "sends" => json!({
                "data": page.iter().map(|l| ledger_json(l)).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "filters" => json!({
                "user_id": user_id, "status": status, "channel": channel,
                "journey_id": journey_id, "run_id": run_id,
            }),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn destinations_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let status = query
        .get("status")
        .filter(|s| *s == "active" || *s == "disabled")
        .cloned();
    let after =
        signed_after(svc, &query).and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let rows = dstore::list_destinations(&svc.pool, status.as_deref(), after, limit + 1)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let page: Vec<&dstore::DestinationRecord> = rows.iter().take(limit as usize).collect();
    let next_cursor = if has_more {
        page.last().map(|d| {
            deng::encode_cursor(
                &svc.config.master_key,
                d.created_at,
                &d.destination_id.to_string(),
            )
        })
    } else {
        None
    };
    let mut deliveries: Map<String, Value> = Map::new();
    for d in &page {
        let outs = dstore::list_outbound(&svc.pool, d.destination_id, None, None, None, 5)
            .await
            .map_err(|error| {
                tracing::error!(%error, "dashboard destination deliveries read failed");
                laravel::abort(500)
            })?;
        deliveries.insert(
            d.destination_id.to_string(),
            json!(outs.iter().map(outbound_json).collect::<Vec<_>>()),
        );
    }
    Ok(inertia::render(
        "Dashboard/Destinations",
        props! {
            "destinations" => json!({
                "data": page.iter().map(|d| destination_json(svc, d)).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "deliveries_by_destination" => Value::Object(deliveries),
            "filters" => json!({"status": status}),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn imports_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let cursor =
        signed_after(svc, &query).and_then(|(ts, id)| id.parse::<Uuid>().ok().map(|u| (ts, u)));
    let state = query.get("state").cloned();
    let dry_run = query.get("dry_run").and_then(|v| v.parse::<bool>().ok());
    let source_type = query.get("source_type").cloned();
    let provider = query.get("provider").cloned();
    let filter = istore::JobFilter {
        state: state.clone(),
        dry_run,
        source_type: source_type.clone(),
        provider: provider.clone(),
        cursor,
        limit: limit + 1,
    };
    let mut rows = istore::list_jobs(&svc.pool, &filter)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    let next_cursor = if has_more {
        rows.truncate(limit as usize);
        rows.last().map(|j| {
            deng::encode_cursor(
                &svc.config.master_key,
                j.created_at,
                &j.import_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(inertia::render(
        "Dashboard/Imports",
        props! {
            "imports" => json!({
                "data": rows.iter().map(|j| job_json(j, None)).collect::<Vec<_>>(),
                "next_cursor": next_cursor,
            }),
            "filters" => json!({
                "state": state, "dry_run": dry_run,
                "source_type": source_type, "provider": provider,
            }),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn import_detail(
    Params(params): Params<ImportPath>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/ImportDetail";
    let id = match Uuid::parse_str(&params.import_id) {
        Ok(u) => u,
        Err(_) => {
            return Ok(fail(
                component,
                &session,
                404,
                "import_not_found",
                "import not found",
            ));
        }
    };
    let job = match istore::get_job(&svc.pool, id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(j) => j,
        None => {
            return Ok(fail(
                component,
                &session,
                404,
                "import_not_found",
                "import not found",
            ));
        }
    };
    let files = istore::get_files(&svc.pool, id)
        .await
        .map_err(|_| laravel::abort(500))?;
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let cursor =
        signed_after(svc, &query).and_then(|(ts, raw)| raw.parse::<Uuid>().ok().map(|u| (ts, u)));
    let mut errors = istore::list_errors(&svc.pool, id, None, None, None, None, cursor, limit + 1)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard import errors read failed");
            laravel::abort(500)
        })?;
    let errors_more = errors.len() as i64 > limit;
    if errors_more {
        errors.truncate(limit as usize);
    }
    let errors_next = if errors_more {
        errors.last().map(|e| {
            deng::encode_cursor(
                &svc.config.master_key,
                e.created_at,
                &e.error_id.to_string(),
            )
        })
    } else {
        None
    };
    Ok(inertia::render(
        component,
        props! {
            "import" => job_json(&job, Some(&files)),
            "report" => job.report.clone().unwrap_or(Value::Null),
            "mapping" => job.mapping.clone(),
            "errors" => json!({
                "data": errors.iter().map(error_json).collect::<Vec<_>>(),
                "next_cursor": errors_next,
            }),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn delivery_logs_index(request: Request) -> laravel::Result<Page> {
    let svc = svc_or_500().await?;
    let session = match gate(&request, svc).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/DeliveryLogs";
    let query = query_map(&request);
    let allowed_statuses = [
        // Combined DLQ view (failed + dead + cancelled); expanded in the SQL layer.
        "failures",
        "failed",
        "dead",
        "cancelled",
        "pending",
        "delivering",
        "delivered",
        "queued",
        "sending",
        "accepted",
        "opened",
        "clicked",
        "bounced",
        "suppressed",
        "reconciled",
    ];
    let status = match query.get("status").filter(|value| !value.is_empty()) {
        Some(value) if allowed_statuses.contains(&value.as_str()) => Some(value.clone()),
        Some(_) => {
            return Ok(fail(
                component,
                &session,
                422,
                "invalid_payload",
                "unknown status filter",
            ));
        }
        None => None,
    };
    let destination_filter = match query
        .get("destination_id")
        .filter(|value| !value.is_empty())
    {
        Some(value) => match Uuid::parse_str(value) {
            Ok(id) => Some(id),
            Err(_) => {
                return Ok(fail(
                    component,
                    &session,
                    422,
                    "invalid_payload",
                    "destination_id must be a UUID",
                ));
            }
        },
        None => None,
    };
    let channel = match query.get("channel").filter(|value| !value.is_empty()) {
        Some(value)
            if matches!(
                value.as_str(),
                // Combined in_app + webhook view; expanded in the SQL layer.
                "webhook" | "email" | "sms" | "push" | "in_app" | "in_app_webhook"
            ) =>
        {
            Some(value.clone())
        }
        Some(_) => {
            return Ok(fail(
                component,
                &session,
                422,
                "invalid_payload",
                "channel must be webhook, email, sms, push, in_app or in_app_webhook",
            ));
        }
        None => None,
    };
    let response_code = match query.get("response_code").filter(|value| !value.is_empty()) {
        Some(value) => match value.parse::<i32>() {
            Ok(code) if (100..=599).contains(&code) => Some(code),
            _ => {
                return Ok(fail(
                    component,
                    &session,
                    422,
                    "invalid_payload",
                    "response_code must be an HTTP status code",
                ));
            }
        },
        None => None,
    };
    let retryable = match query
        .get("retryable")
        .filter(|value| !value.is_empty())
        .map(String::as_str)
    {
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(_) => {
            return Ok(fail(
                component,
                &session,
                422,
                "invalid_payload",
                "retryable must be true or false",
            ));
        }
        None => None,
    };
    let limit = parse_limit(&query);
    let cursor = signed_after(svc, &query);
    let filter = dashstore::DeliveryLogFilter {
        status: status.clone(),
        destination_id: destination_filter,
        channel: channel.clone(),
        response_code,
        retryable,
        cursor: cursor.clone(),
        limit: limit + 1,
    };
    let mut rows = match dashstore::delivery_logs(&svc.pool, &filter).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::error!(%error, "dashboard delivery logs read failed");
            return Ok(fail(
                component,
                &session,
                500,
                "internal_error",
                "delivery logs could not be read",
            ));
        }
    };
    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    let next_cursor = if has_more {
        rows.last()
            .map(|row| deng::encode_cursor(&svc.config.master_key, row.created_at, &row.record_id))
    } else {
        None
    };
    let totals = match dashstore::delivery_log_totals(
        &svc.pool,
        &dashstore::DeliveryLogFilter {
            status: status.clone(),
            destination_id: destination_filter,
            channel: channel.clone(),
            response_code,
            retryable,
            cursor: None,
            limit: 1,
        },
    )
    .await
    {
        Ok(totals) => totals,
        Err(error) => {
            tracing::error!(%error, "dashboard delivery totals read failed");
            return Ok(fail(
                component,
                &session,
                500,
                "internal_error",
                "delivery totals could not be read",
            ));
        }
    };
    let destinations = match dstore::list_destinations(&svc.pool, None, None, 200).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::error!(%error, "dashboard delivery destinations read failed");
            return Ok(fail(
                component,
                &session,
                500,
                "internal_error",
                "destinations could not be read",
            ));
        }
    };
    let mut items: Vec<Value> = Vec::with_capacity(rows.len());
    for row in &rows {
        {
            let retry_class = if row.source == "send" {
                "not_replayable"
            } else if row.disposition_reason.is_some() {
                "discarded"
            } else if !row.replayable {
                "not_eligible"
            } else if row.retryable {
                "retryable"
            } else {
                "permanent"
            };
            let request_preview = row
                .payload
                .as_ref()
                .map(redacted_request_preview)
                .unwrap_or(Value::Null);
            let captured = dstore::latest_provider_response(&svc.pool, &row.source, &row.record_id)
                .await
                .ok()
                .flatten();
            let response = match &captured {
                Some(saved) => json!({
                    "status_code": saved.status_code.or(row.response_code),
                    "error": safe_error_text(row.error.as_deref()),
                    "body_captured": true,
                    "headers": saved.headers,
                    "body": saved.body.as_deref().map(mask_emails),
                    "truncated": saved.truncated,
                }),
                None => json!({
                    "status_code": row.response_code,
                    "error": safe_error_text(row.error.as_deref()),
                    "body_captured": false,
                    "note": "No provider response was captured for this attempt.",
                }),
            };
            let item = json!({
                "source": row.source,
                "record_id": row.record_id,
                "webhook_event_id": if row.source == "webhook" { Some(row.record_id.clone()) } else { None },
                "delivery_id": if row.source == "webhook" { Some(row.record_id.clone()) } else { None },
                "message_id": if row.source == "send" { Some(row.record_id.clone()) } else { None },
                "destination_id": row.destination_id.map(|id| id.to_string()),
                "destination_name": row.destination_name,
                "channel": row.channel,
                "event_type": row.event_type,
                "status": row.status,
                "attempts": row.attempts,
                "max_attempts": row.max_attempts,
                "response_code": row.response_code,
                "last_status_code": row.response_code,
                "last_error": safe_error_text(row.error.as_deref()),
                "due_at": row.due_at.map(fmt_ts),
                "delivered_at": fmt_opt(&row.delivered_at),
                "dead_lettered_at": fmt_opt(&row.dead_lettered_at),
                "replay_of": row.replay_of.map(|id| id.to_string()),
                "created_at": fmt_ts(row.created_at),
                "updated_at": fmt_ts(row.updated_at),
                "endpoint": row.endpoint_url.as_deref().map(safe_endpoint),
                "request_preview": request_preview,
                "response": response,
                "disposition": row.disposition_reason.as_ref().map(|reason| json!({
                    "reason": reason,
                    "actor": row.disposition_actor,
                    "created_at": row.disposition_at.map(fmt_ts),
                })),
                "replayable": row.replayable,
                "discardable": row.discardable,
                "retryable": row.retryable,
                "retry_class": retry_class,
            });
            items.push(item);
        }
    }
    let destinations_json: Vec<Value> = destinations
        .iter()
        .map(|destination| {
            json!({
                "destination_id": destination.destination_id.to_string(),
                "name": destination.name,
                "endpoint": safe_endpoint(&destination.endpoint_url),
                "status": destination.status,
                "max_attempts": destination.max_attempts,
            })
        })
        .collect();
    let total: i64 = totals.values().sum();
    Ok(inertia::render(
        component,
        props! {
            "deliveries" => json!({"data": items, "next_cursor": next_cursor}),
            "destinations" => destinations_json,
            "summary" => json!({
                "by_status": dashstore::status_counts_json(&totals),
                "total": total,
            }),
            "filters" => json!({
                "status": status,
                "destination_id": destination_filter.map(|id| id.to_string()),
                "channel": channel,
                "response_code": response_code,
                "retryable": retryable,
            }),
            "session" => session_json(&session),
        },
    ))
}

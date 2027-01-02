use super::*;
use laravel::inertia::{self, props};
use open_engage_engine::journeys as jeng;
use open_engage_storage::journeys as jstore;
use serde_json::{Value, json};

pub(super) async fn journeys_index(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let status = query
        .get("status")
        .filter(|s| matches!(s.as_str(), "draft" | "active" | "paused" | "archived"));
    let mut rows = jstore::list_journeys(&svc.pool, status.map(String::as_str), offset, limit + 1)
        .await
        .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    Ok(inertia::render(
        "Dashboard/Journeys",
        props! {
            "journeys" => json!({
                "data": rows.iter().map(jeng::journey_to_json).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, has_more),
            }),
            "filters" => json!({"status": status}),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn journey_detail(
    Params(params): Params<JourneyPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/JourneyDetail";
    let journey = match jstore::get_journey(&svc.pool, params.journey_id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(j) => j,
        None => {
            return Ok(fail(
                component,
                &session,
                404,
                "journey_not_found",
                &format!("No journey with journey_id '{}' exists.", params.journey_id),
            ));
        }
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let status = query.get("status").cloned();
    let user_id = query.get("user_id").cloned();
    let mut runs = jstore::list_runs(
        &svc.pool,
        params.journey_id,
        status.as_deref(),
        user_id.as_deref(),
        offset,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let has_more = runs.len() as i64 > limit;
    if has_more {
        runs.truncate(limit as usize);
    }
    let branch_nodes: Vec<String> = journey
        .definition
        .get("nodes")
        .and_then(Value::as_array)
        .map(|nodes| {
            nodes
                .iter()
                .filter_map(|node| {
                    let ty = node.get("type").and_then(Value::as_str)?;
                    if matches!(ty, "condition" | "ab_split") {
                        node.get("id").and_then(Value::as_str).map(str::to_string)
                    } else {
                        None
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let metrics = jstore::journey_metrics(&svc.pool, params.journey_id, &branch_nodes)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard journey metrics read failed");
            laravel::abort(500)
        })?;
    let metrics_json: Vec<Value> = metrics
        .iter()
        .map(|metric| {
            let sends_by_node: serde_json::Map<String, Value> = metric
                .sends_by_node
                .iter()
                .map(|(node_id, (entered, converted))| {
                    (
                        node_id.clone(),
                        json!({"entered": entered, "converted": converted}),
                    )
                })
                .collect();
            json!({
                "version": metric.version,
                "cumulative": {
                    "entered": metric.entered,
                    "completed": metric.completed,
                    "exited": metric.exited,
                    "cancelled": metric.cancelled,
                    "failed": metric.failed,
                    "goals": metric.goals_total,
                },
                "live": {
                    "running": metric.live_running,
                    "waiting": metric.live_waiting,
                    "waiting_by_node": metric.waiting_by_node,
                },
                "goals_by_node": metric.goals_by_node,
                "sends_by_node": sends_by_node,
                "branches": metric.branches.iter().map(|branch| json!({
                    "node_id": branch.node_id,
                    "decision": branch.decision,
                    "count": branch.count,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let templates = open_engage_storage::delivery::list_templates(&svc.pool, None, None, 100)
        .await
        .map_err(|error| {
            tracing::error!(%error, "dashboard journey templates read failed");
            laravel::abort(500)
        })?;
    let templates_json: Vec<Value> = templates
        .iter()
        .map(|t| {
            let default_locale = if t.locale.is_empty() {
                "en".to_string()
            } else {
                t.locale.clone()
            };
            let mut locales = vec![default_locale.clone()];
            if let Some(obj) = t.translations.as_object() {
                for key in obj.keys() {
                    if obj.get(key).is_some_and(|v| !v.is_null()) && !locales.contains(key) {
                        locales.push(key.clone());
                    }
                }
            }
            json!({
                "template_id": t.template_id.to_string(),
                "name": t.name,
                "channel": t.channel,
                "version": t.version,
                "status": t.status,
                "default_locale": default_locale,
                "locales": locales,
            })
        })
        .collect();
    Ok(inertia::render(
        component,
        props! {
            "journey" => jeng::journey_to_json(&journey),
            "runs" => json!({
                "data": runs.iter().map(jeng::run_to_json).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, has_more),
            }),
            "metrics" => metrics_json,
            "templates" => templates_json,
            "filters" => json!({"status": status, "user_id": user_id}),
            "session" => session_json(&session),
        },
    ))
}

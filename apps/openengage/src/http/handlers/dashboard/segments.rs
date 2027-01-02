use super::*;
use laravel::inertia::{self, props};
use open_engage_engine::segments as seng;
use open_engage_storage::segments as sstore;
use serde_json::{Value, json};

async fn builder_catalog(svc: &Services, days: i64) -> Value {
    open_engage_storage::dashboard::segment_catalog(
        &svc.pool,
        days,
        &open_engage_engine::ingestion::PII_KEYS,
    )
    .await
    .unwrap_or_else(|error| {
        tracing::warn!(%error, "segment field suggestions unavailable");
        Value::Null
    })
}

pub(super) async fn segments_index(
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
    let kind = query
        .get("kind")
        .filter(|k| *k == "dynamic" || *k == "static");
    let q = query.get("q").cloned();
    let mut rows = sstore::list_segments(
        &svc.pool,
        kind.map(String::as_str),
        q.as_deref(),
        offset,
        limit + 1,
    )
    .await
    .map_err(|_| laravel::abort(500))?;
    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    Ok(inertia::render(
        "Dashboard/Segments",
        props! {
            "segments" => json!({
                "data": rows.iter().map(seng::segment_to_json).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, has_more),
            }),
            "filters" => json!({"kind": kind, "q": q}),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn segment_detail(
    Params(params): Params<SegmentPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let component = "Dashboard/SegmentDetail";
    let seg = match sstore::get_segment(&svc.pool, params.segment_id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(s) => s,
        None => {
            return Ok(fail(
                component,
                &session,
                404,
                "segment_not_found",
                &format!("No segment with segment_id '{}' exists.", params.segment_id),
            ));
        }
    };
    let query = query_map(&request);
    let limit = parse_limit(&query);
    let offset = parse_offset(&query);
    let mut members = sstore::list_members(&svc.pool, params.segment_id, offset, limit + 1, false)
        .await
        .map_err(|_| laravel::abort(500))?;
    let members_more = members.len() as i64 > limit;
    if members_more {
        members.truncate(limit as usize);
    }
    let sample_rows = sstore::list_members(&svc.pool, params.segment_id, 0, 10, true)
        .await
        .map_err(|_| laravel::abort(500))?;
    let count = sstore::count_members(&svc.pool, params.segment_id)
        .await
        .map_err(|_| laravel::abort(500))?;
    let retention_days = raw_event_retention_days(&svc.pool).await?;
    let incomplete_history = seg.rule.as_ref().is_some_and(|rule| {
        seng::collect_event_preds(rule)
            .iter()
            .any(|pred| pred.window_secs > retention_days * 86400)
    });
    Ok(inertia::render(
        component,
        props! {
            "history_warning_days" => incomplete_history.then_some(retention_days),
            "segment" => seng::segment_to_json(&seg),
            "members" => json!({
                "data": members.iter().map(|m| json!({
                    "segment_id": m.segment_id,
                    "user_id": m.user_id,
                    "rule_version": m.rule_version,
                    "source": m.source,
                    "matched_at": seng::rfc3339(m.matched_at),
                    "evaluated_at": seng::rfc3339(m.evaluated_at),
                })).collect::<Vec<_>>(),
                "next_cursor": next_offset_cursor(offset, limit, members_more),
            }),
            "preview" => json!({
                "segment_id": params.segment_id,
                "rule_version": seg.rule_version,
                "mode": seg.mode,
                "evaluated_at": seg.evaluated_at.map(seng::rfc3339),
                "reconciled_at": seg.reconciled_at.map(seng::rfc3339),
                "freshness_slo": format!("{}s", seg.freshness_slo_secs),
                "count": count,
                "count_exact": seg.member_count_exact,
                "estimate": false,
                "job_id": Value::Null,
                "sample": sample_rows.iter().map(|m| json!({
                    "user_id": m.user_id,
                    "attributes": m.attributes.clone().unwrap_or_else(|| json!({})),
                    "matched_at": seng::rfc3339(m.matched_at),
                })).collect::<Vec<_>>(),
            }),
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn segment_builder_new(
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let days = raw_event_retention_days(&svc.pool).await?;
    Ok(inertia::render(
        "Dashboard/SegmentBuilder",
        props! {
            "catalog" => builder_catalog(&svc, days).await,
            "retention_days" => days,
            "segment" => Value::Null,
            "session" => session_json(&session),
        },
    ))
}

pub(super) async fn segment_builder_edit(
    Params(params): Params<SegmentPath>,
    state: Inject<ServiceState>,
    request: Request,
) -> laravel::Result<Page> {
    let svc = svc_or_500(&state).await?;
    let session = match gate(&request, &state).await {
        Ok(s) => s,
        Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
    };
    let days = raw_event_retention_days(&svc.pool).await?;
    match sstore::get_segment(&svc.pool, params.segment_id)
        .await
        .map_err(|_| laravel::abort(500))?
    {
        Some(seg) => Ok(inertia::render(
            "Dashboard/SegmentBuilder",
            props! {
                "catalog" => builder_catalog(&svc, days).await,
                "retention_days" => days,
                "segment" => seng::segment_to_json(&seg),
                "session" => session_json(&session),
            },
        )),
        None => Ok(fail(
            "Dashboard/SegmentBuilder",
            &session,
            404,
            "segment_not_found",
            &format!("No segment with segment_id '{}' exists.", params.segment_id),
        )),
    }
}

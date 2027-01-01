//! SRCH-004 search API adapter over the SRCH-002/003 embedded search engine
//! with explicit columnar/SQL fallback and freshness/limits metadata.
//!
//! `GET /v1/search/events` maps query parameters to `SearchQuery`, keeping a
//! stable response envelope: `{data:{hits,next_cursor,freshness,strategy}}`.

use chrono::{DateTime, Utc};
use laravel::prelude::*;
use open_engage_domain::Scope;
use open_engage_engine::search_service::{self, search_engine_enabled};
use open_engage_search::{EntityKind, SearchFilter, SearchHit, SearchQuery};
use open_engage_storage::hybrid::{ColumnProjection, EventQuery, HybridEventReader};
use open_engage_storage::search_segments;
use serde_json::{Value, json};

use super::common::json_resp;
use super::problem_response;
use crate::http::auth::authorize;
use crate::services::services;

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 200;
const FALLBACK_SCAN_LIMIT: u64 = 1_000;

pub fn register(route: &mut Router) {
    route.get("/search/events", search_events);
}

fn parse_limit(raw: Option<&str>) -> Result<usize, String> {
    match raw {
        None => Ok(DEFAULT_LIMIT),
        Some(value) => value
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|limit| (1..=MAX_LIMIT).contains(limit))
            .ok_or_else(|| format!("limit must be an integer between 1 and {MAX_LIMIT}")),
    }
}

fn parse_ts(raw: Option<&str>, field: &str) -> Result<Option<DateTime<Utc>>, String> {
    let Some(value) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    DateTime::parse_from_rfc3339(value)
        .map(|dt| Some(dt.with_timezone(&Utc)))
        .map_err(|_| format!("{field} must be an RFC3339 timestamp"))
}

fn query_from_params(params: &std::collections::HashMap<String, String>) -> Result<SearchQuery, String> {
    let get = |key: &str| params.get(key).map(String::as_str);
    let limit = parse_limit(get("limit"))?;
    let fields = get("fields").map(|raw| {
        raw.split(',')
            .map(|field| field.trim().to_string())
            .filter(|field| !field.is_empty())
            .collect::<Vec<_>>()
    });
    if fields.as_ref().is_some_and(|items| items.len() > 32) {
        return Err("fields supports at most 32 configured fields".to_string());
    }
    let mut filters = Vec::new();
    for key in ["event_type", "source", "customer_id"] {
        if let Some(value) = get(key).filter(|value| !value.trim().is_empty()) {
            filters.push(SearchFilter {
                field: key.to_string(),
                value: value.trim().to_string(),
            });
        }
    }
    let start = parse_ts(get("from"), "from")?;
    let end = parse_ts(get("to"), "to")?;
    let time_range = match (start, end) {
        (None, None) => None,
        (Some(s), None) => Some((s, Utc::now())),
        (None, Some(e)) => Some((e - chrono::Duration::days(30), e)),
        (Some(s), Some(e)) => {
            if e <= s {
                return Err("to must be later than from".to_string());
            }
            Some((s, e))
        }
    };
    Ok(SearchQuery {
        text: get("q").map(str::trim).filter(|q| !q.is_empty()).map(str::to_string),
        fields,
        filters,
        time_range,
        limit,
        cursor: get("cursor").filter(|c| !c.is_empty()).map(str::to_string),
    })
}

fn auth_error() -> Response {
    problem_response(401, "unauthorized", "Unauthorized", "authentication required")
}

async fn search_events(request: Request) -> Result<Response, Response> {
    if authorize(&request, Scope::Read).await.is_err() {
        return Err(auth_error());
    }
    let svc = services().await.map_err(|_| {
        problem_response(503, "service_unavailable", "Service Unavailable", "unavailable")
    })?;
    let params = collect_params(&request);
    let query = match query_from_params(&params) {
        Ok(query) => query,
        Err(detail) => {
            return Err(problem_response(
                422,
                "search.invalid_query",
                "Unprocessable Entity",
                &detail,
            ))
        }
    };
    let indexed_through = search_segments::index_state(&svc.pool, EntityKind::Event)
        .await
        .ok()
        .flatten()
        .and_then(|state| state.indexed_through);
    if search_engine_enabled() {
        match search_service::search_events(&svc.pool, query.clone()).await {
            Ok(response) => {
                let lag_ms = search_service::lag_ms(response.indexed_through);
                return Ok(json_resp(
                    json!({
                        "data": {
                            "hits": response.hits,
                            "next_cursor": response.next_cursor,
                            "freshness": {
                                "indexed_through": response.indexed_through,
                                "lag_ms": lag_ms,
                                "degraded": response.degraded,
                                "source": response.source,
                            },
                            "strategy": "segment",
                        }
                    }),
                    200,
                ));
            }
            Err(open_engage_engine::EngineError::Conflict(code))
                if code.starts_with("search.disabled") => {}
            Err(open_engage_engine::EngineError::NotFound(code))
                if code == "search.no_visible_segments" => {}
            Err(open_engage_engine::EngineError::InvalidInput(detail)) => {
                return Err(problem_response(
                    422,
                    "search.invalid_query",
                    "Unprocessable Entity",
                    &detail,
                ))
            }
            Err(open_engage_engine::EngineError::Internal(detail)) => {
                tracing::error!(%detail, "search engine query failed");
                return Err(problem_response(
                    500,
                    "search.internal_error",
                    "Internal Server Error",
                    "search query failed",
                ));
            }
            Err(other) => {
                tracing::error!(%other, "search engine query failed");
                return Err(problem_response(
                    500,
                    "search.internal_error",
                    "Internal Server Error",
                    "search query failed",
                ));
            }
        }
    }
    // Explicit fallback to columnar/SQL scan: degraded=true and source named,
    // never a silently empty result on error.
    let fallback = fallback_search(&svc.pool, &query).await.map_err(|detail| {
        tracing::error!(%detail, "search fallback scan failed");
        problem_response(
            500,
            "search.fallback_failed",
            "Internal Server Error",
            "search fallback scan failed",
        )
    })?;
    Ok(json_resp(
        json!({
            "data": {
                "hits": fallback,
                "next_cursor": Value::Null,
                "freshness": {
                    "indexed_through": indexed_through,
                    "lag_ms": search_service::lag_ms(indexed_through),
                    "degraded": true,
                    "source": "columnar_fallback",
                },
                "strategy": "columnar",
            }
        }),
        200,
    ))
}

fn collect_params(request: &Request) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    for pair in request.uri().query().unwrap_or("").split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(
            super::common::percent_decode(key),
            super::common::percent_decode(value),
        );
    }
    out
}

fn param<'a>(params: &'a SearchQuery, key: &str) -> Option<&'a str> {
    params
        .filters
        .iter()
        .find(|filter| filter.field == key)
        .map(|filter| filter.value.as_str())
}

async fn fallback_search(
    pool: &sqlx::PgPool,
    query: &SearchQuery,
) -> Result<Vec<SearchHit>, String> {
    let reader = HybridEventReader::new(pool.clone());
    let event_types = param(query, "event_type")
        .map(|value| vec![value.to_string()])
        .unwrap_or_default();
    let customer_id = param(query, "customer_id").map(str::to_string);
    let eq = EventQuery {
        time_range: query.time_range,
        customer_id,
        event_types,
        projection: ColumnProjection::columns(vec![
            "event_type",
            "customer_id",
            "source",
            "properties",
        ]),
        limit: Some(FALLBACK_SCAN_LIMIT),
        ..EventQuery::default()
    };
    let stream = reader
        .scan(eq)
        .await
        .map_err(|error| error.to_string())?;
    let source_filter = param(query, "source");
    let needle = query.text.as_ref().map(|text| text.to_lowercase());
    let mut hits = Vec::new();
    for event in stream.events() {
        if let Some(source) = source_filter {
            if event.source.as_deref() != Some(source) {
                continue;
            }
        }
        if query.filters.iter().any(|filter| {
            !matches!(filter.field.as_str(), "event_type" | "source" | "customer_id")
        }) {
            return Err(format!(
                "search.unsupported_field: {}",
                query
                    .filters
                    .iter()
                    .find(|f| !matches!(f.field.as_str(), "event_type" | "source" | "customer_id"))
                    .map(|f| f.field.as_str())
                    .unwrap_or("")
            ));
        }
        if let Some(needle) = &needle {
            let haystack = format!(
                "{} {} {} {}",
                event.event_type.as_deref().unwrap_or(""),
                event.customer_id.as_deref().unwrap_or(""),
                event.source.as_deref().unwrap_or(""),
                event
                    .properties
                    .as_ref()
                    .map(|value| value.to_string())
                    .unwrap_or_default()
            )
            .to_lowercase();
            if !needle.split_whitespace().all(|token| haystack.contains(token)) {
                continue;
            }
        }
        hits.push(SearchHit {
            doc_id: event.event_id.to_string(),
            occurred_at: Some(event.occurred_at),
            score: None,
            matched_fields: Vec::new(),
        });
        if hits.len() >= query.limit {
            break;
        }
    }
    Ok(hits)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn maps_query_params_and_validates_bounds() {
        let query = query_from_params(&params(&[
            ("q", "shipped north"),
            ("event_type", "order_completed"),
            ("fields", "event_type,note"),
            ("limit", "50"),
        ]))
        .unwrap();
        assert_eq!(query.limit, 50);
        assert_eq!(query.text.as_deref(), Some("shipped north"));
        assert_eq!(query.filters.len(), 1);
        assert_eq!(query.fields.unwrap(), vec!["event_type", "note"]);
        assert!(query_from_params(&params(&[("limit", "0")])).is_err());
        assert!(query_from_params(&params(&[("limit", "201")])).is_err());
        assert!(query_from_params(&params(&[
            ("from", "2026-12-02T00:00:00Z"),
            ("to", "2026-12-01T00:00:00Z"),
        ]))
        .is_err());
        assert!(query_from_params(&params(&[("from", "not-a-time")])).is_err());
    }
}

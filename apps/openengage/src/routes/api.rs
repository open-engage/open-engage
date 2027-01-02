use laravel::prelude::*;

use crate::http::handlers;
use crate::http::middleware::idempotency_key;

/// API group: routes here are prefixed with /v1 (see app.rs api_prefix).
/// Each domain module registers its own routes. The idempotency middleware
/// middleware wraps the whole group but no-ops (per its `applies` check)
/// for ingest paths, /v1/imports*, and non-mutating methods.
pub fn routes(route: &mut Router) {
    route.middleware(idempotency_key).group(|route| {
        handlers::ingest::register(route);
        handlers::profiles::register(route);
        handlers::segments::register(route);
        handlers::journeys::register(route);
        handlers::delivery::register(route);
        handlers::privacy::register(route);
        handlers::imports::register(route);
        handlers::admin::register(route);
        handlers::workflows::register(route);
        handlers::connectors::register(route);
        handlers::channels::register(route);
        handlers::analytics::register(route);
        handlers::search::register(route);
    });
}

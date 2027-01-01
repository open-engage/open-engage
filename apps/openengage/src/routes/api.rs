use laravel::prelude::*;

use crate::http::handlers;
use crate::http::middleware::IdempotencyKey;

/// API group: routes here are prefixed with /v1 (see app.rs api_prefix).
/// Each domain module registers its own routes. The IdempotencyKey
/// middleware wraps the whole group but no-ops (per its `applies` check)
/// for ingest paths, /v1/imports*, and non-mutating methods.
pub fn routes(route: &mut Router) {
    route.middleware(IdempotencyKey).group(|route| {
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
        #[cfg(feature = "analytics")]
        handlers::analytics::register(route);
        #[cfg(feature = "search")]
        handlers::search::register(route);
    });
}

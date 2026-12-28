use laravel::prelude::*;

use crate::http::handlers;

/// API group: routes here are prefixed with /v1 (see app.rs api_prefix).
/// Each domain module registers its own routes.
pub fn routes(route: &mut Router) {
    handlers::ingest::register(route);
    handlers::profiles::register(route);
    handlers::segments::register(route);
    handlers::journeys::register(route);
    handlers::delivery::register(route);
    handlers::privacy::register(route);
    handlers::imports::register(route);
    handlers::admin::register(route);
}

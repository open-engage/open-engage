use laravel::prelude::*;

use crate::http::handlers::ops;

/// Ungrouped routes: no session, no CSRF, no prefix.
pub fn routes(route: &mut Router) {
    route.get("/healthz", ops::healthz);
    route.get("/readyz", ops::readyz);
    route.get("/openapi.json", ops::openapi_json);
    route.get("/metrics", ops::metrics);
    crate::http::handlers::admin::register_plain(route);
    crate::http::handlers::console_accounts::register(route);
    crate::http::handlers::delivery::register_plain(route);
    crate::http::handlers::channels::register_plain(route);
    crate::http::handlers::connectors::register_plain(route);
}

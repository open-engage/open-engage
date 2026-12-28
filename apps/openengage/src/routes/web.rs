use laravel::prelude::*;

use crate::http::handlers;

pub fn routes(route: &mut Router) {
    route.get("/", handlers::welcome::show);
    route.fallback(async || laravel::abort(404));
}

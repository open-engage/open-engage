use laravel::prelude::*;

pub fn routes(route: &mut Router) {
    crate::http::handlers::dashboard::register(route);
    route.fallback(async || laravel::abort(404));
}

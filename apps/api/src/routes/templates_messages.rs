//! templates_messages routes — mount implemented by its card worker.

use axum::Router;

use crate::AppState;

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    router
}

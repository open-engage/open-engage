use laravel::inertia::{self, Props, props};
use laravel::prelude::*;

/// Shared Inertia props. Auth principal is intentionally not shared here:
/// the dashboard authenticates via the W5 session endpoints (08 D2).
pub struct HandleInertiaRequests;

impl inertia::Middleware for HandleInertiaRequests {
    async fn share(&self, _request: &Request) -> laravel::Result<Props> {
        Ok(props! {
            name => laravel::config().app.name.clone(),
        })
    }

    fn error_page(&self) -> Option<&str> {
        Some("Error")
    }
}

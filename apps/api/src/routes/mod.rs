//! Route mounts (orchestrator-owned list; workers fill their module file).

use axum::Router;

use crate::AppState;

pub mod admin_ops;
pub mod destinations;
pub mod imports;
pub mod ingest;
pub mod journeys;
pub mod privacy;
pub mod profiles;
pub mod segments;
pub mod templates_messages;
pub mod webhooks_in;

pub fn mount(router: Router<AppState>) -> Router<AppState> {
    let router = ingest::mount(router);
    let router = profiles::mount(router);
    let router = segments::mount(router);
    let router = journeys::mount(router);
    let router = templates_messages::mount(router);
    let router = destinations::mount(router);
    let router = privacy::mount(router);
    let router = imports::mount(router);
    let router = admin_ops::mount(router);
    let router = webhooks_in::mount(router);
    router
}

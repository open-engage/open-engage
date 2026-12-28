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
    webhooks_in::mount(admin_ops::mount(imports::mount(privacy::mount(
        destinations::mount(templates_messages::mount(journeys::mount(segments::mount(
            profiles::mount(ingest::mount(router)),
        )))),
    ))))
}

#![allow(clippy::result_large_err)]

pub(crate) mod callbacks;
pub(crate) mod catalog;
pub(crate) mod common;
pub(crate) mod connections;
pub(crate) mod custom;
pub(crate) mod oauth;
pub(crate) mod routes;
pub(crate) mod summary;

use laravel::container::Inject;
use laravel::prelude::{Request, Response, Router};

use crate::services::ServiceState;

macro_rules! handler {
    ($name:ident, $inner:path) => {
        pub async fn $name(
            state: Inject<ServiceState>,
            request: Request,
        ) -> laravel::Result<Response> {
            Ok(match $inner(&request, &state).await {
                Ok(resp) => resp,
                Err(resp) => resp,
            })
        }
    };
}

handler!(summary_handler, summary::summary);
handler!(providers_handler, catalog::providers);
handler!(list_connections_handler, connections::list_connections);
handler!(create_connection_handler, connections::create_connection);
handler!(get_connection_handler, connections::get_connection);
handler!(patch_connection_handler, connections::patch_connection);
handler!(delete_connection_handler, connections::delete_connection);
handler!(test_connection_handler, connections::test_connection);
handler!(disable_connection_handler, connections::disable_connection);
handler!(enable_connection_handler, connections::enable_connection);
handler!(get_route_handler, routes::get_route);
handler!(put_route_handler, routes::put_route);
handler!(list_custom_providers_handler, custom::list_custom_providers);
handler!(
    create_custom_provider_handler,
    custom::create_custom_provider
);
handler!(validate_draft_handler, custom::validate_draft);
handler!(get_custom_provider_handler, custom::get_custom_provider);
handler!(patch_custom_provider_handler, custom::patch_custom_provider);
handler!(
    delete_custom_provider_handler,
    custom::delete_custom_provider
);
handler!(validate_existing_handler, custom::validate_existing);
handler!(
    validate_existing_post_handler,
    custom::validate_existing_post
);
handler!(oauth_start_handler, oauth::start);
handler!(oauth_callback_handler, oauth::callback);
handler!(provider_callback_handler, callbacks::provider_callback);

/// API routes (`/v1` prefix applied by the app).
pub fn register(route: &mut Router) {
    route.get("/channels", summary_handler);

    route.get("/channels/custom-providers", list_custom_providers_handler);
    route.post("/channels/custom-providers", create_custom_provider_handler);
    route.post(
        "/channels/custom-providers/validate",
        validate_draft_handler,
    );
    route.get(
        "/channels/custom-providers/{provider_key}",
        get_custom_provider_handler,
    );
    route.patch(
        "/channels/custom-providers/{provider_key}",
        patch_custom_provider_handler,
    );
    route.delete(
        "/channels/custom-providers/{provider_key}",
        delete_custom_provider_handler,
    );
    route.get(
        "/channels/custom-providers/{provider_key}/validate",
        validate_existing_handler,
    );
    route.post(
        "/channels/custom-providers/{provider_key}/validate",
        validate_existing_post_handler,
    );

    route.get("/channels/oauth/callback", oauth_callback_handler);
    route.get("/channels/oauth/{provider_key}/start", oauth_start_handler);

    route.get(
        "/channels/connections/{connection_id}",
        get_connection_handler,
    );
    route.patch(
        "/channels/connections/{connection_id}",
        patch_connection_handler,
    );
    route.delete(
        "/channels/connections/{connection_id}",
        delete_connection_handler,
    );
    route.post(
        "/channels/connections/{connection_id}/test",
        test_connection_handler,
    );
    route.post(
        "/channels/connections/{connection_id}/disable",
        disable_connection_handler,
    );
    route.post(
        "/channels/connections/{connection_id}/enable",
        enable_connection_handler,
    );

    route.get("/channels/{channel}/providers", providers_handler);
    route.get("/channels/{channel}/connections", list_connections_handler);
    route.post("/channels/{channel}/connections", create_connection_handler);
    route.get("/channels/{channel}/route", get_route_handler);
    route.put("/channels/{channel}/route", put_route_handler);
}

/// Ungrouped routes (no `/v1` prefix, no auth/CSRF).
pub fn register_plain(route: &mut Router) {
    route.post(
        "/webhooks/providers/{provider_key}/{connection_id}",
        provider_callback_handler,
    );
}

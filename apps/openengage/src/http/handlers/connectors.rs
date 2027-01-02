#![allow(clippy::result_large_err)]

pub(crate) mod catalog;
pub(crate) mod common;
pub(crate) mod connections;
pub(crate) mod deliveries;
pub(crate) mod flows;
pub(crate) mod oauth;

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

handler!(catalog_index_handler, catalog::catalog_index);
handler!(list_connections_handler, connections::list_connections);
handler!(create_connection_handler, connections::create_connection);
handler!(
    get_connection_detail_handler,
    connections::get_connection_detail
);
handler!(patch_connection_handler, connections::patch_connection);
handler!(delete_connection_handler, connections::delete_connection);
handler!(test_connection_handler, connections::test_connection);
handler!(oauth_start_handler, oauth::oauth_start);
handler!(list_flows_handler, flows::list_flows);
handler!(create_flow_handler, flows::create_flow);
handler!(get_flow_handler, flows::get_flow);
handler!(patch_flow_handler, flows::patch_flow);
handler!(delete_flow_handler, flows::delete_flow);
handler!(test_flow_handler, flows::test_flow);
handler!(sync_flow_now_handler, flows::sync_flow_now);
handler!(list_deliveries_handler, deliveries::list_deliveries);
handler!(get_delivery_handler, deliveries::get_delivery);
handler!(replay_delivery_handler, deliveries::replay_delivery);
handler!(replay_batch_handler, deliveries::replay_batch);

/// API-group routes (the `/v1` prefix is added by `api.rs`).
pub fn register(route: &mut Router) {
    route.get("/connectors/catalog", catalog_index_handler);
    route.get("/connectors/connections", list_connections_handler);
    route.post("/connectors/connections", create_connection_handler);
    route.get(
        "/connectors/connections/{connection_id}",
        get_connection_detail_handler,
    );
    route.patch(
        "/connectors/connections/{connection_id}",
        patch_connection_handler,
    );
    route.delete(
        "/connectors/connections/{connection_id}",
        delete_connection_handler,
    );
    route.post(
        "/connectors/connections/{connection_id}/test",
        test_connection_handler,
    );
    route.get("/connectors/oauth/{provider}/start", oauth_start_handler);
    route.get("/connectors/flows", list_flows_handler);
    route.post("/connectors/flows", create_flow_handler);
    route.get("/connectors/flows/{flow_id}", get_flow_handler);
    route.patch("/connectors/flows/{flow_id}", patch_flow_handler);
    route.delete("/connectors/flows/{flow_id}", delete_flow_handler);
    route.post("/connectors/flows/{flow_id}/test", test_flow_handler);
    route.post("/connectors/flows/{flow_id}/sync", sync_flow_now_handler);
    route.get("/connectors/deliveries", list_deliveries_handler);
    route.get("/connectors/deliveries/{delivery_id}", get_delivery_handler);
    route.post(
        "/connectors/deliveries/{delivery_id}/replay",
        replay_delivery_handler,
    );
    route.post("/connectors/deliveries/replay-batch", replay_batch_handler);
}

/// Ungrouped routes: OAuth callback (no `/v1` prefix, no CSRF).
pub fn register_plain(route: &mut Router) {
    route.get(
        "/integrations/oauth/callback",
        oauth::oauth_callback_handler,
    );
}

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Ensures the frozen wire fixture covers exactly the `/v1` routes the app
//! registers, deriving the set from the real router instead of a hand list.

use std::collections::BTreeSet;

use app::config::role::Role;
use serde_json::Value;

#[test]
fn wire_fixture_covers_every_registered_v1_route() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../crates/contracts/fixtures/wire.json"))
            .expect("wire.json must parse");
    let groups = fixture["v1_endpoint_groups"]
        .as_object()
        .expect("v1_endpoint_groups");
    let mut expected = BTreeSet::new();
    for (group, entry) in groups {
        assert_eq!(entry["prefix"], "/v1", "{group} prefix");
        for endpoint in entry["endpoints"].as_array().expect("endpoints") {
            let method = endpoint["method"].as_str().expect("method").to_string();
            let path = endpoint["path"].as_str().expect("path");
            assert!(
                expected.insert((method, format!("/v1{path}"))),
                "{group} duplicates endpoint"
            );
        }
    }

    let app = app::configure_for_role(Role::AllInOne)
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .try_create()
        .expect("application should build in testing config");
    let mut actual = BTreeSet::new();
    for route in app.routes().iter() {
        if !(route.uri.starts_with("/v1/") || route.uri == "/v1")
            || route.uri.ends_with("/{fallback}")
        {
            continue;
        }
        assert!(
            !route.methods.iter().any(|m| m == "ANY"),
            "unexpected ANY route: {} {}",
            route.methods.join(","),
            route.uri
        );
        for method in &route.methods {
            if matches!(method.as_str(), "GET" | "POST" | "PUT" | "PATCH" | "DELETE") {
                actual.insert((method.clone(), route.uri.clone()));
            }
        }
    }

    let missing: Vec<_> = actual.difference(&expected).collect();
    let stale: Vec<_> = expected.difference(&actual).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "wire fixture route drift\nmissing from fixture: {missing:?}\nstale in fixture: {stale:?}"
    );
}

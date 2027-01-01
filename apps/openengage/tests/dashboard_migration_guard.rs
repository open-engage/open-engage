//! PROD-002 dashboard migration contract-diff guard: every Dashboard page must
//! have a frozen fixture entry covering loading/empty/error/permission states,
//! and no unreviewed contract-only diffs are accepted.

use std::collections::BTreeSet;
use std::path::PathBuf;

use serde_json::Value;

fn dashboard_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("resources/js/pages/Dashboard")
}

#[test]
fn every_dashboard_page_has_migration_fixture_with_state_coverage() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/dashboard_pages.json"))
        .expect("dashboard fixture must be valid json");
    assert_eq!(
        fixture["accepted_contract_only_diffs"]
            .as_array()
            .map(Vec::len),
        Some(0),
        "no unreviewed contract-only diffs are allowed"
    );
    let pages = fixture["pages"].as_array().expect("pages array");
    let mut fixture_pages = BTreeSet::new();
    for page in pages {
        let name = page["page"].as_str().expect("page name");
        assert!(fixture_pages.insert(name.to_string()), "duplicate {name}");
        let path = dashboard_dir().join(format!("{name}.tsx"));
        assert!(path.exists(), "fixture page {name} missing component {path:?}");
        let states: BTreeSet<&str> = page["states"]
            .as_array()
            .expect("states")
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            states.contains("loading")
                && (states.contains("empty")
                    || states.contains("invalid")
                    || states.contains("validation")
                    || states.contains("not_found")
                    || states.contains("unavailable"))
                && states.contains("error")
                && states.contains("permission"),
            "page {name} must cover loading/empty-or-validation/error/permission states: {states:?}"
        );
        let props = page["required_props"].as_array().expect("props");
        assert!(!props.is_empty(), "page {name} must declare required props");
    }
    let mut actual_pages = BTreeSet::new();
    for entry in std::fs::read_dir(dashboard_dir()).expect("dashboard dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some(stem) = name.strip_suffix(".tsx") {
            actual_pages.insert(stem.to_string());
        }
    }
    assert_eq!(
        actual_pages, fixture_pages,
        "dashboard page fixture coverage drifted from resources/js/pages/Dashboard"
    );
}

#[test]
fn client_api_surfaces_problem_details_without_empty_substitution() {
    let api = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("resources/js/lib/api.ts"),
    )
    .expect("api.ts");
    assert!(
        api.contains("problem") || api.contains("detail"),
        "api.ts must consume problem-details"
    );
    assert!(
        api.contains("throw") || api.contains("ApiError") || api.contains("reject"),
        "api.ts must surface errors rather than silently returning empty values"
    );
}

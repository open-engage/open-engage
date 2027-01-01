//! PROD-003 product parity gate: machine-readable F1-F16 acceptance matrix,
//! divergence ledger classification guard and legacy-removal precondition
//! checklist. Full acceptance suites are executed in final verification; this
//! guard fails loudly on missing capabilities, unresolved divergences or
//! missing suite references.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde_json::Value;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

#[test]
fn parity_gate_covers_f1_to_f16_with_no_unresolved_divergence() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/product_parity_gate.json"))
        .expect("valid gate fixture");
    let caps = fixture["capabilities"].as_array().expect("capabilities");
    let mut ids = BTreeSet::new();
    for cap in caps {
        let id = cap["id"].as_str().expect("id");
        assert!(ids.insert(id.to_string()), "duplicate {id}");
        assert!(
            !cap["capability"].as_str().unwrap_or("").is_empty(),
            "{id} missing capability name"
        );
        assert!(
            !cap["acceptance_suite"].as_str().unwrap_or("").is_empty(),
            "{id} missing acceptance suite"
        );
        assert!(
            !cap["new_path_flag"].as_str().unwrap_or("").is_empty(),
            "{id} missing new path flag"
        );
        assert!(
            matches!(
                cap["status"].as_str(),
                Some("passed" | "deferred_final_verification")
            ),
            "{id} has unexpected status"
        );
    }
    let expected: BTreeSet<String> = (1..=16).map(|i| format!("F{i}")).collect();
    assert_eq!(ids, expected, "parity gate must cover F1-F16 exactly");

    let ledger = fixture["divergence_ledger"].as_array().expect("divergence ledger");
    let mut unresolved = 0usize;
    for entry in ledger {
        let classification = entry["classification"].as_str().expect("classification");
        assert!(
            matches!(classification, "explained" | "accepted"),
            "unresolved/unknown divergence classification: {classification}"
        );
        assert!(!entry["owner"].as_str().unwrap_or("").is_empty());
        assert!(!entry["note"].as_str().unwrap_or("").is_empty());
        if classification != "explained" && classification != "accepted" {
            unresolved += 1;
        }
    }
    assert_eq!(unresolved, 0);
    assert_eq!(fixture["unresolved_divergences"].as_u64(), Some(0));
}

#[test]
fn parity_gate_suite_files_and_preconditions_exist() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/product_parity_gate.json"))
        .expect("valid gate fixture");
    let root = repo_root();
    for cap in fixture["capabilities"].as_array().expect("capabilities") {
        let suite = cap["acceptance_suite"].as_str().expect("suite");
        let path = root.join(suite);
        assert!(
            path.exists(),
            "acceptance suite for {} does not exist: {suite}",
            cap["id"]
        );
    }
    let preconditions = fixture["legacy_removal_preconditions"]
        .as_object()
        .expect("preconditions");
    for key in [
        "parity_tests_on_new_path",
        "shadow_no_unexplained_divergence",
        "rollback_exercised",
        "legacy_writers_disabled_and_drained",
    ] {
        assert!(
            preconditions.get(key).and_then(Value::as_str).is_some(),
            "missing legacy removal precondition {key}"
        );
    }
    assert!(Path::new(&root.join("docs/engineering/migration/rollback-strategy.md")).exists());
    assert!(Path::new(&root.join("docs/operations/upgrade-notes-validation.md")).exists());
}

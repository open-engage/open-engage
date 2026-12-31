#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::panic::{catch_unwind, AssertUnwindSafe};

use open_engage_testkit::parity::{
    frozen_corpus, DifferentialOracle, ParityCase, ParityCorpus, ParityFailure,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// SHA-256 of `crates/testkit/fixtures/parity/corpus.json`.
///
/// Goldens are immutable once frozen (see
/// `crates/testkit/fixtures/parity/README.md`). Any addition or edit requires
/// review and an intentional update to this pin.
const FROZEN_CORPUS_SHA256: &str =
    "3d57915966d1faca38743456f73dca91766c1695a2c8b10787daa6f693f022ee";

fn case(id: &str, expected: Value) -> ParityCase {
    ParityCase {
        id: id.to_string(),
        input: json!({ "kind": "test" }),
        expected,
    }
}

#[test]
fn oracle_passes_when_legacy_and_candidate_match_golden() {
    let cases = vec![
        case("a", json!({"value": 1})),
        case("b", json!({"value": 2})),
    ];
    let report = DifferentialOracle::new(&cases).compare(
        |c: &ParityCase| Ok(c.expected.clone()),
        |c: &ParityCase| Ok(c.expected.clone()),
    );
    assert!(report.is_ok(), "{report}");
    assert_eq!(report.compared, 2);
    assert_eq!(report.passed, 2);
    assert!(report.failures.is_empty());
    report.assert_ok();
}

#[test]
fn oracle_records_divergence_and_assert_ok_fails_loudly() {
    let cases = vec![case("diverges", json!({"value": 1}))];
    let report = DifferentialOracle::new(&cases).compare(
        |c: &ParityCase| Ok(c.expected.clone()),
        |_: &ParityCase| Ok(json!({"value": 99})),
    );
    assert!(!report.is_ok());
    assert_eq!(report.passed, 0);
    assert!(matches!(
        report.failures.as_slice(),
        [ParityFailure::Divergence { id, .. }] if id == "diverges"
    ));
    let rendered = report.to_string();
    assert!(rendered.contains("diverges"), "{rendered}");
    assert!(rendered.contains("99"), "{rendered}");

    let panicked = catch_unwind(AssertUnwindSafe(|| report.assert_ok()));
    let payload = panicked.expect_err("assert_ok must panic on divergence");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default();
    assert!(message.contains("diverges"), "{message}");
}

#[test]
fn oracle_reports_golden_mismatch_when_both_implementations_agree() {
    let cases = vec![case("golden", json!({"value": 1}))];
    let report = DifferentialOracle::new(&cases).compare(
        |_: &ParityCase| Ok(json!({"value": 2})),
        |_: &ParityCase| Ok(json!({"value": 2})),
    );
    assert!(!report.is_ok());
    assert!(matches!(
        report.failures.as_slice(),
        [ParityFailure::GoldenMismatch { id, .. }] if id == "golden"
    ));
}

#[test]
fn oracle_reports_evaluation_errors_instead_of_ignoring_them() {
    let cases = vec![case("errors", json!(true))];
    let report = DifferentialOracle::new(&cases).compare(
        |_: &ParityCase| Err("legacy blew up".to_string()),
        |_: &ParityCase| Err("legacy blew up".to_string()),
    );
    assert!(!report.is_ok());
    assert!(report.failures.iter().all(|failure| matches!(
        failure,
        ParityFailure::EvaluationError { id, .. } if id == "errors"
    )));
    assert_eq!(report.failures.len(), 2);
}

#[test]
fn corpus_validation_rejects_duplicates_unknown_coverage_and_uncovered_cases() {
    let duplicate = ParityCorpus {
        corpus_version: 1,
        frozen_at: "2026-12-31".to_string(),
        cases: vec![case("dup", json!(true)), case("dup", json!(true))],
        coverage: [("cat".to_string(), vec!["dup".to_string()])]
            .into_iter()
            .collect(),
    };
    assert!(duplicate.validate().is_err());

    let missing_ref = ParityCorpus {
        corpus_version: 1,
        frozen_at: "2026-12-31".to_string(),
        cases: vec![case("a", json!(true))],
        coverage: [(
            "cat".to_string(),
            vec!["a".to_string(), "ghost".to_string()],
        )]
        .into_iter()
        .collect(),
    };
    assert!(missing_ref.validate().is_err());

    let uncovered = ParityCorpus {
        corpus_version: 1,
        frozen_at: "2026-12-31".to_string(),
        cases: vec![case("a", json!(true)), case("b", json!(true))],
        coverage: [("cat".to_string(), vec!["a".to_string()])]
            .into_iter()
            .collect(),
    };
    assert!(uncovered.validate().is_err());

    let empty_id = ParityCorpus {
        corpus_version: 1,
        frozen_at: "2026-12-31".to_string(),
        cases: vec![case("", json!(true))],
        coverage: [("cat".to_string(), vec!["".to_string()])]
            .into_iter()
            .collect(),
    };
    assert!(empty_id.validate().is_err());
}

#[test]
fn frozen_corpus_is_valid_and_hash_is_pinned() {
    let raw = open_engage_testkit::parity::FROZEN_CORPUS_JSON;
    let actual = hex::encode(Sha256::digest(raw.as_bytes()));
    assert_eq!(
        actual, FROZEN_CORPUS_SHA256,
        "corpus changed without review: update the pin only after reviewing the golden diff"
    );
    let corpus = frozen_corpus();
    corpus.validate().expect("frozen corpus structurally valid");
    assert_eq!(corpus.corpus_version, 4);
    assert!(!corpus.frozen_at.is_empty());
    assert!(!corpus.cases.is_empty());

    // Coverage report must map every required BASE-002/TEST_STRATEGY §4 area
    // with more than a trivial single-case placeholder.
    for category in [
        "rule.ast",
        "rule.validation",
        "rule.events",
        "identity",
        "static",
        "snapshots",
        "consent",
        "suppression",
        "erasure",
        "delivery",
        "journeys",
        "analytics",
        "api",
        "connectors",
        "imports",
        "late",
    ] {
        let refs = corpus
            .coverage
            .get(category)
            .unwrap_or_else(|| panic!("coverage report missing category {category}"));
        assert!(
            refs.len() >= 2,
            "coverage category {category} is trivial ({} case(s))",
            refs.len()
        );
    }

    // Every case must be mapped to at least one parity-matrix feature, and
    // every feature must have representative cases.
    let mut feature_refs = std::collections::BTreeSet::new();
    for index in 1..=16 {
        let feature = format!("feature.F{index}");
        let refs = corpus
            .coverage
            .get(&feature)
            .unwrap_or_else(|| panic!("coverage report missing {feature}"));
        assert!(!refs.is_empty(), "{feature} has no cases");
        for id in refs {
            feature_refs.insert(id.as_str());
        }
    }
    for c in &corpus.cases {
        assert!(
            feature_refs.contains(c.id.as_str()),
            "case {} is not mapped to any feature",
            c.id
        );
        // Every case input declares a dispatch kind so both suites agree.
        assert!(
            c.input.get("kind").and_then(Value::as_str).is_some(),
            "case {} missing input.kind",
            c.id
        );
    }
}

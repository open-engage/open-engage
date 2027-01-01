//! OPS-001 operational readiness guard: runbooks, SLO validation map,
//! dashboards/alerts definitions and drill artifacts exist and stay linked.

use std::path::PathBuf;

use serde_json::Value;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn ops001_runbooks_slos_alerts_and_drills_are_present_and_linked() {
    let root = root();
    let validation: Value = serde_json::from_str(
        &std::fs::read_to_string(root.join("ops/observability/ops001-validation.json"))
            .expect("ops001 validation"),
    )
    .expect("valid json");
    for runbook in validation["runbooks"].as_array().expect("runbooks") {
        let path = root.join(runbook.as_str().unwrap());
        assert!(path.exists(), "runbook missing: {}", path.display());
        assert!(!std::fs::read_to_string(path).unwrap().trim().is_empty());
    }
    for required in [
        "docs/operations/upgrade-rollback-runbook.md",
        "docs/operations/compaction-pressure-runbook.md",
        "docs/operations/queue-backlog-runbook.md",
        "docs/operations/security-incident-runbook.md",
        "docs/operations/backup-restore-runbook.md",
        "docs/operations/erasure-completion-boundary.md",
    ] {
        assert!(root.join(required).exists(), "missing required runbook {required}");
    }
    for slo in validation["slos"].as_array().expect("slos") {
        assert!(!slo["id"].as_str().unwrap_or("").is_empty());
        assert!(!slo["metric_family"].as_str().unwrap_or("").is_empty());
        assert!(
            slo["objective_status"].as_str().is_some(),
            "SLO objective_status required (honest pending/parametric labels)"
        );
        for evidence in slo["evidence"].as_array().expect("evidence") {
            let raw = evidence.as_str().unwrap();
            if raw.starts_with("docs/") {
                assert!(root.join(raw).exists(), "SLO evidence missing: {raw}");
            }
        }
    }
    for file in ["ops/observability/dashboards.json", "ops/observability/alerts.json", "ops/observability/slos.json"] {
        let value: Value = serde_json::from_str(
            &std::fs::read_to_string(root.join(file)).expect(file),
        )
        .expect("valid observability json");
        assert!(value.is_object(), "{file} must be an object");
    }
    let lifecycle_drill = root.join("benchmarks/results/LIFE-004/20270101T102152Z/README.md");
    assert!(lifecycle_drill.exists(), "restore drill artifact missing");
    assert!(root.join("docs/run-existing-postgres.md").exists());
    assert!(root.join(".github/workflows/fault-injection.yml").exists());
}

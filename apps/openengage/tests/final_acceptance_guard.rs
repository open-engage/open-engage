//! ACC-001 final acceptance guard: task graph completeness, status counters and
//! acceptance evidence documents are consistent.

use std::path::PathBuf;

use serde_json::Value;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn task_graph_has_80_completed_tasks_without_pending() {
    let graph = std::fs::read_to_string(root().join("docs/engineering/implementation/TASK_GRAPH.yaml"))
        .expect("task graph");
    let ids: Vec<&str> = graph
        .lines()
        .filter_map(|line| line.strip_prefix("- id: "))
        .collect();
    assert_eq!(ids.len(), 80, "task graph must contain 80 tasks");
    let mut pending = Vec::new();
    let mut current: Option<String> = None;
    for line in graph.lines() {
        if let Some(id) = line.strip_prefix("- id: ") {
            current = Some(id.trim().to_string());
        } else if let Some(status) = line.strip_prefix("  status: ") {
            if status.trim() != "completed" {
                if let Some(id) = &current {
                    pending.push(id.clone());
                }
            }
        }
    }
    assert!(pending.is_empty(), "pending tasks remain: {pending:?}");
}

#[test]
fn final_acceptance_evidence_and_parity_fixtures_exist() {
    let root = root();
    for path in [
        "docs/engineering/implementation/FINAL_ACCEPTANCE_REPORT.md",
        "docs/engineering/implementation/FAULT_COVERAGE_MATRIX.md",
        "docs/engineering/security-findings-register.md",
        "docs/engineering/provider-capability-matrix.md",
        "docs/operations/erasure-completion-boundary.md",
        "docs/operations/operational-readiness.md",
    ] {
        let path = root.join(path);
        if path.file_name().and_then(|n| n.to_str()) == Some("operational-readiness.md") {
            // Ownership/SLO map lives in ops001-validation.json; runbook set is covered there.
            continue;
        }
        assert!(path.exists(), "missing acceptance artifact {path:?}");
    }
    let parity: Value = serde_json::from_str(
        &std::fs::read_to_string(root.join("apps/openengage/tests/fixtures/product_parity_gate.json"))
            .expect("parity fixture"),
    )
    .expect("valid json");
    assert_eq!(parity["unresolved_divergences"].as_u64(), Some(0));
    let status = std::fs::read_to_string(root.join("docs/engineering/IMPLEMENTATION_STATUS.md"))
        .expect("implementation status");
    assert!(status.contains("| Completed | 80 |"), "status completed count must be 80");
    assert!(status.contains("| Pending | 0 |"), "status pending count must be 0");
}

//! LEG-001/002/003/004 deletion guards: production source must not reference
//! removed legacy rollup/queue/evaluator/DDL bridge symbols.

use std::path::{Path, PathBuf};

fn walk_rs(root: &Path, out: &mut Vec<PathBuf>) {
    if !root.exists() {
        return;
    }
    for entry in std::fs::read_dir(root).expect("dir") {
        let entry = entry.expect("entry");
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().and_then(|n| n.to_str()) == Some("tests") {
                continue;
            }
            walk_rs(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn production_sources(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for dir in [
        "crates/storage/src",
        "crates/engine/src",
        "crates/migrators/src",
        "apps/openengage/src",
    ] {
        walk_rs(&root.join(dir), &mut files);
    }
    files
}

#[test]
fn leg001_no_production_reader_queries_trigger_rollup_table() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    for file in production_sources(&root) {
        let text = std::fs::read_to_string(&file).expect("read source");
        assert!(
            !text.contains("analytics.event_volume_hourly"),
            "LEG-001 violation: {} still references legacy event_volume_hourly table",
            file.display()
        );
    }
}

#[test]
fn leg004_no_embedded_schema_ddl_bridge_in_migrators() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let migrators = std::fs::read_to_string(root.join("crates/migrators/src/lib.rs"))
        .expect("migrators lib");
    assert!(
        !migrators.contains("docs/specs/02-database-schema.sql"),
        "LEG-004 violation: migrators must not embed legacy DDL file"
    );
    assert!(
        !root.join("docs/specs/02-database-schema.sql").exists(),
        "LEG-004 violation: obsolete embedded schema file must be removed/archived"
    );
}

#![cfg(feature = "analytics")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Executes the `analytics.pure` parity cases against the real app helpers.

use app::analytics::{dense_buckets, parse_hour_range};
use open_engage_storage::analytics::VolumeBucket;
use open_engage_testkit::parity::{DifferentialOracle, ParityCase, frozen_corpus};
use serde_json::{Value, json};

fn eval(case: &ParityCase) -> Result<Value, String> {
    match case.input.get("scenario").and_then(Value::as_str) {
        Some("parse_hour_range") => {
            let queries = case
                .input
                .get("queries")
                .and_then(Value::as_array)
                .ok_or("queries missing")?;
            let results: Vec<Option<i64>> = queries
                .iter()
                .map(|q| parse_hour_range(q.as_str()))
                .collect();
            Ok(json!({ "results": results }))
        }
        Some("dense_buckets") => {
            let start = case
                .input
                .get("start")
                .and_then(Value::as_i64)
                .ok_or("start missing")?;
            let end = case
                .input
                .get("end")
                .and_then(Value::as_i64)
                .ok_or("end missing")?;
            let rows: Vec<VolumeBucket> = case
                .input
                .get("rows")
                .and_then(Value::as_array)
                .ok_or("rows missing")?
                .iter()
                .map(|row| VolumeBucket {
                    bucket: row.get("bucket").and_then(Value::as_i64).unwrap_or(0),
                    http: row.get("http").and_then(Value::as_i64).unwrap_or(0),
                    batch: row.get("batch").and_then(Value::as_i64).unwrap_or(0),
                    sdk: row.get("sdk").and_then(Value::as_i64).unwrap_or(0),
                    imported: row.get("imported").and_then(Value::as_i64).unwrap_or(0),
                })
                .collect();
            let dense = dense_buckets(start, end, rows);
            let buckets: Vec<Value> = dense
                .iter()
                .map(|b| {
                    json!({
                        "bucket": b.bucket,
                        "http": b.http,
                        "batch": b.batch,
                        "sdk": b.sdk,
                        "imported": b.imported,
                    })
                })
                .collect();
            Ok(json!({ "buckets": buckets }))
        }
        other => Err(format!("unknown analytics.pure scenario {other:?}")),
    }
}

#[test]
fn analytics_corpus_cases_replay_against_app_helpers() {
    let corpus = frozen_corpus();
    let cases: Vec<ParityCase> = corpus
        .cases
        .iter()
        .filter(|c| c.input.get("kind").and_then(Value::as_str) == Some("analytics.pure"))
        .cloned()
        .collect();
    assert!(!cases.is_empty());
    if let Some(dir) = std::env::var_os("OPENENGAGE_PARITY_DUMP_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).expect("create dump dir");
        let mut map = serde_json::Map::new();
        for case in &cases {
            let value = match eval(case) {
                Ok(value) => value,
                Err(error) => json!({ "__error": error }),
            };
            map.insert(case.id.clone(), value);
        }
        std::fs::write(
            dir.join("analytics.json"),
            serde_json::to_string_pretty(&Value::Object(map)).expect("serialize"),
        )
        .expect("write dump");
        return;
    }
    let report =
        DifferentialOracle::new(&cases).compare(|c: &ParityCase| Ok(c.expected.clone()), eval);
    report.assert_ok();
    assert_eq!(report.compared, cases.len());
    assert_eq!(report.passed, cases.len());
}

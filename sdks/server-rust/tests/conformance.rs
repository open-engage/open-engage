#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Shared conformance vectors (sdks/conformance) for the server-side Rust SDK:
//! retry/backoff/jitter, Retry-After, budgets, strict v1/v2 receipts and
//! shared defaults. Stable-ID retry tracing lives in tests/client.rs where the
//! scripted HTTP server helper is available.

use open_engage_sdk::{
    backoff_delay_with_jitter, retry_after_delay, validate_batch_receipt, ClientConfig,
    ReceiptItemStatus, ReceiptVersion, RetryBudget, DEFAULT_DEDUPE_WINDOW, DEFAULT_SAFETY_MARGIN,
    DEFAULT_UNATTEMPTED_TTL,
};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;

fn conformance(name: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../conformance")
        .join(name);
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn backoff_retry_after_and_budgets_match_vectors() {
    let v = conformance("backoff.json");
    let jitter_max = v["jitterMs"]["max"].as_u64().unwrap();
    assert_eq!(jitter_max, 200);

    for case in v["delay"].as_array().unwrap() {
        let attempt = case["attempt"].as_u64().unwrap() as u32;
        let min = case["minMs"].as_u64().unwrap();
        let max = case["maxMs"].as_u64().unwrap();
        assert_eq!(case["baseMs"].as_u64().unwrap(), min);
        assert_eq!(
            backoff_delay_with_jitter(attempt, 0).as_millis() as u64,
            min
        );
        assert_eq!(
            backoff_delay_with_jitter(attempt, jitter_max).as_millis() as u64,
            max
        );
        assert_eq!(
            backoff_delay_with_jitter(attempt, 9_999).as_millis() as u64,
            max,
            "jitter is clamped to the vector maximum"
        );
    }
    for case in v["jitterCases"].as_array().unwrap() {
        let attempt = case["attempt"].as_u64().unwrap() as u32;
        let jitter = case["jitterMs"].as_u64().unwrap();
        let expected = case["delayMs"].as_u64().unwrap();
        assert_eq!(
            backoff_delay_with_jitter(attempt, jitter).as_millis() as u64,
            expected
        );
    }

    for case in v["retryAfter"].as_array().unwrap() {
        let header = case["header"].as_str();
        let expected = Duration::from_secs(case["delaySeconds"].as_u64().unwrap());
        assert_eq!(retry_after_delay(header), expected, "header {header:?}");
    }

    let max_retries = v["maxAttempts"]["serverRustDefaultMaxRetries"]
        .as_u64()
        .unwrap() as u32;
    assert_eq!(ClientConfig::default().max_retries, max_retries);
    assert_eq!(
        u64::from(max_retries) + 1,
        v["maxAttempts"]["totalAttempts"].as_u64().unwrap()
    );

    let budgets = &v["budgets"];
    let budget = RetryBudget::default();
    assert_eq!(
        budget.dedupe_window.as_millis() as u64,
        budgets["dedupeWindowMs"].as_u64().unwrap()
    );
    assert_eq!(
        budget.safety_margin.as_millis() as u64,
        budgets["safetyMarginMs"].as_u64().unwrap()
    );
    assert_eq!(
        (budget.dedupe_window - budget.safety_margin).as_millis() as u64,
        budgets["ambiguousWindowMs"].as_u64().unwrap()
    );
    assert_eq!(
        budget.unattempted_ttl.as_millis() as u64,
        budgets["unattemptedTtlMs"].as_u64().unwrap()
    );
    assert_eq!(
        DEFAULT_DEDUPE_WINDOW,
        Duration::from_millis(budgets["dedupeWindowMs"].as_u64().unwrap())
    );
    assert_eq!(
        DEFAULT_SAFETY_MARGIN,
        Duration::from_millis(budgets["safetyMarginMs"].as_u64().unwrap())
    );
    assert_eq!(
        DEFAULT_UNATTEMPTED_TTL,
        Duration::from_millis(budgets["unattemptedTtlMs"].as_u64().unwrap())
    );

    let durability = conformance("durability.json");
    let defaults = &durability["defaults"];
    assert_eq!(
        budget.dedupe_window.as_millis() as u64,
        defaults["retryBudgetMs"].as_u64().unwrap()
    );
    assert_eq!(
        budget.safety_margin.as_millis() as u64,
        defaults["retrySafetyMarginMs"].as_u64().unwrap()
    );
    assert_eq!(
        budget.unattempted_ttl.as_millis() as u64,
        defaults["unattemptedTtlMs"].as_u64().unwrap()
    );
}

fn status_label(status: ReceiptItemStatus) -> &'static str {
    match status {
        ReceiptItemStatus::Accepted => "accepted",
        ReceiptItemStatus::Duplicate => "duplicate",
        ReceiptItemStatus::Rejected => "rejected",
    }
}

#[test]
fn receipts_match_vectors() {
    let v = conformance("receipts.json");
    let cases = v["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let submitted: Vec<String> = case["submitted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_str().unwrap().to_string())
            .collect();
        let response = &case["response"];
        let valid = case["valid"].as_bool().unwrap();
        let result = validate_batch_receipt(response, &submitted);
        match (valid, result) {
            (true, Ok(receipt)) => {
                let version = case["version"].as_u64().unwrap();
                match version {
                    2 => {
                        assert_eq!(receipt.version, ReceiptVersion::V2, "{name}");
                        assert_eq!(
                            receipt.accepted as u64,
                            case["accepted"].as_u64().unwrap(),
                            "{name}"
                        );
                        assert_eq!(
                            receipt.duplicates as u64,
                            case["duplicates"].as_u64().unwrap(),
                            "{name}"
                        );
                        assert_eq!(
                            receipt.rejected as u64,
                            case["rejected"].as_u64().unwrap(),
                            "{name}"
                        );
                        let results = receipt.results.as_ref().unwrap();
                        if let Some(statuses) = case.get("statuses").and_then(Value::as_array) {
                            assert_eq!(results.len(), statuses.len(), "{name}");
                            for (i, expected) in statuses.iter().enumerate() {
                                let item = results
                                    .iter()
                                    .find(|item| item.index == i)
                                    .unwrap_or_else(|| panic!("{name}: missing index {i}"));
                                assert_eq!(
                                    status_label(item.status),
                                    expected["status"].as_str().unwrap(),
                                    "{name}: status at {i}"
                                );
                                assert_eq!(
                                    item.code.as_deref(),
                                    expected["code"].as_str(),
                                    "{name}: code at {i}"
                                );
                            }
                        }
                    }
                    1 => {
                        assert_eq!(receipt.version, ReceiptVersion::V1, "{name}");
                        assert!(receipt.results.is_none(), "{name}");
                        assert_eq!(
                            receipt.accepted as u64,
                            case["accepted"].as_u64().unwrap(),
                            "{name}"
                        );
                        assert_eq!(
                            receipt.duplicates as u64,
                            case["duplicates"].as_u64().unwrap(),
                            "{name}"
                        );
                        assert_eq!(
                            receipt.rejected as u64,
                            case["rejected"].as_u64().unwrap(),
                            "{name}"
                        );
                    }
                    other => panic!("{name}: unknown vector version {other}"),
                }
            }
            (false, Err(problem)) => {
                assert_eq!(problem.code, "invalid_response", "{name}");
            }
            (false, Ok(_)) => panic!("{name}: expected invalid receipt to be rejected"),
            (true, Err(problem)) => panic!("{name}: expected valid receipt, got {problem:?}"),
        }
    }
}

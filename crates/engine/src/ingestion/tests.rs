use super::types::is_retryable_message;
use super::*;
use chrono::{Duration, Utc};
use serde_json::Value;

#[path = "unified_tests.rs"]
mod unified_tests;

#[test]
fn classified_values_are_removed_or_redacted_recursively() {
    let mut deep = serde_json::json!({"email":"secret","keep":1});
    for _ in 0..70 {
        deep = Value::Array(vec![deep]);
    }
    for scrubbed in [strip_classified_value(&deep), redact_classified_value(&deep)] {
        let text = scrubbed.to_string();
        assert!(!text.contains("secret"));
        assert!(text.contains("keep"));
    }

    let value = serde_json::json!({
        "sku": "SKU-1",
        "buyer": {"email": "a@b.org", "tier": "gold", "contacts": [{"phone": "+90555", "kind": "mobile"}, {"kind": "work"}]},
        "Email": "case@x.org",
        "PHONE_NUMBER": "+1",
        "tags": ["new", {"ip_address": "1.2.3.4", "label": "vip"}],
        "count": 3,
    });
    assert_eq!(
        strip_classified_value(&value),
        serde_json::json!({
            "sku": "SKU-1",
            "buyer": {"tier": "gold", "contacts": [{"kind": "mobile"}, {"kind": "work"}]},
            "tags": ["new", {"label": "vip"}],
            "count": 3,
        })
    );
    assert_eq!(
        redact_classified_value(&value),
        serde_json::json!({
            "sku": "SKU-1",
            "buyer": {"email": "[redacted]", "tier": "gold", "contacts": [{"phone": "[redacted]", "kind": "mobile"}, {"kind": "work"}]},
            "Email": "[redacted]",
            "PHONE_NUMBER": "[redacted]",
            "tags": ["new", {"ip_address": "[redacted]", "label": "vip"}],
            "count": 3,
        })
    );
    assert_eq!(
        strip_classified_value(&Value::String("x@y.org".into())),
        Value::String("x@y.org".into())
    );
}

#[test]
fn retryable_classification_matches_transient_failures() {
    assert!(is_retryable_message("deadlock detected"));
    assert!(is_retryable_message(
        "could not serialize access due to concurrent update"
    ));
    assert!(is_retryable_message(
        "canceling statement due to lock timeout"
    ));
    assert!(!is_retryable_message("connection refused"));
    assert!(IngestError::Internal {
        message: "deadlock detected".into(),
        retryable: true,
    }
    .is_retryable());
    assert!(!IngestError::Internal {
        message: "boom".into(),
        retryable: false,
    }
    .is_retryable());
    assert!(!IngestError::Validation(RecordError::invalid("event", "bad")).is_retryable());
}

#[test]
fn retention_and_future_timestamp_limits_are_enforced() {
    let now = Utc::now();
    let ten_days_ago = (now - Duration::days(10)).to_rfc3339();
    let raw = serde_json::json!({
        "userId": "u1", "event": "x_y", "timestamp": ten_days_ago
    });
    assert_eq!(
        parse_call_with_retention(&raw, Some(CallType::Track), now, 7)
            .err()
            .map(|error| error.code),
        Some("event_out_of_retention".to_string())
    );
    assert!(parse_call_with_retention(&raw, Some(CallType::Track), now, 30).is_ok());

    let too_far = (now + Duration::seconds(FUTURE_SKEW_SECONDS + 61)).to_rfc3339();
    let future = serde_json::json!({
        "userId": "u1", "event": "x_y", "timestamp": too_far
    });
    assert_eq!(
        parse_call_with_retention(&future, Some(CallType::Track), now, 30)
            .err()
            .map(|error| error.code),
        Some("invalid_timestamp".to_string())
    );
}

#[test]
fn parse_rejects_missing_identity_and_bad_timestamps() {
    let now = Utc::now();
    let cases = [
        (
            serde_json::json!({"event":"x_y","messageId":"m1"}),
            "missing_identity",
        ),
        (
            serde_json::json!({"userId":"u1","event":"x_y","timestamp":123}),
            "invalid_payload",
        ),
        (
            serde_json::json!({"userId":"u1","event":"x_y","timestamp":"yesterday"}),
            "invalid_timestamp",
        ),
        (
            serde_json::json!({
                "userId":"u1",
                "event":"x_y",
                "timestamp":(now + Duration::hours(1)).to_rfc3339()
            }),
            "invalid_timestamp",
        ),
    ];
    for (input, expected) in cases {
        let parsed = parse_call(&input, Some(CallType::Track), now);
        assert_eq!(parsed.err().map(|error| error.code), Some(expected.to_string()));
    }
}

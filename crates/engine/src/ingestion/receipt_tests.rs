#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;
use crate::ingestion::receipt::{Negotiation, ReceiptV1, ReceiptV2 as WireReceiptV2};
use serde_json::{json, Value};

const WIRE_FIXTURE: &str = include_str!("../../../contracts/fixtures/wire.json");

fn fixture() -> Value {
    serde_json::from_str(WIRE_FIXTURE).expect("wire fixture must be valid JSON")
}

fn fixture_outcome(body: &Value) -> BatchOutcome {
    let results = body["results"]
        .as_array()
        .map(|results| {
            results
                .iter()
                .map(|r| BatchItemResult {
                    index: r["index"].as_u64().unwrap() as usize,
                    message_id: r["messageId"].as_str().map(str::to_string),
                    status: r["status"].as_str().unwrap().to_string(),
                    code: r["code"].as_str().map(str::to_string),
                })
                .collect()
        })
        .unwrap_or_default();
    let errors = body["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| BatchRecordError {
            index: e["index"].as_u64().unwrap() as usize,
            message_id: e["messageId"].as_str().map(str::to_string),
            field: e["field"].as_str().unwrap_or("").to_string(),
            code: e["code"].as_str().unwrap().to_string(),
            message: e["message"].as_str().unwrap_or("").to_string(),
        })
        .collect();
    BatchOutcome {
        received: body["received"].as_u64().unwrap() as usize,
        accepted: body["accepted"].as_u64().unwrap() as usize,
        duplicates: body["duplicates"].as_u64().unwrap() as usize,
        rejected: body["rejected"].as_u64().unwrap() as usize,
        errors,
        results,
        rate: RateInfo {
            limit: 10,
            remaining: 7,
            reset: 123,
            retry_after: 1,
        },
    }
}

#[test]
fn negotiation_keeps_v1_fallback_for_missing_unknown_and_v1_headers() {
    assert_eq!(Negotiation::parse(None), ProtocolVersion::V1);
    assert_eq!(Negotiation::parse(Some("")), ProtocolVersion::V1);
    assert_eq!(Negotiation::parse(Some("1")), ProtocolVersion::V1);
    assert_eq!(Negotiation::parse(Some("9")), ProtocolVersion::V1);
    assert_eq!(Negotiation::parse(Some("v2")), ProtocolVersion::V1);
    assert_eq!(Negotiation::parse(Some("2")), ProtocolVersion::V2);
    assert_eq!(Negotiation::parse(Some(" 2 ")), ProtocolVersion::V2);
}

#[test]
fn receipt_mappers_match_frozen_v1_and_v2_wire_fixtures() {
    let fixture = fixture();

    let v1 = &fixture["receipts"]["partial"];
    let v1_outcome = fixture_outcome(v1);
    assert_eq!(
        ReceiptV1::map(&v1_outcome, v1["request_id"].as_str().unwrap()),
        *v1
    );

    let v2 = &fixture["receipts_v2"];
    for key in ["partial", "id_conflict", "multi_field"] {
        let body = &v2[key];
        let outcome = fixture_outcome(body);
        assert_eq!(
            WireReceiptV2::map(&outcome, body["request_id"].as_str().unwrap()),
            *body,
            "v2 fixture {key}"
        );
        let fallback = ReceiptV1::map(&outcome, body["request_id"].as_str().unwrap());
        assert!(fallback.get("receipt_version").is_none());
        assert!(fallback.get("results").is_none());
        assert_eq!(fallback["errors"], body["errors"]);
    }

    let null_ids = BatchOutcome {
        received: 1,
        accepted: 0,
        duplicates: 0,
        rejected: 1,
        errors: vec![BatchRecordError {
            index: 0,
            message_id: None,
            field: "batch".to_string(),
            code: "invalid_payload".to_string(),
            message: "item is not an object or has unknown type".to_string(),
        }],
        results: vec![BatchItemResult {
            index: 0,
            message_id: None,
            status: "rejected".to_string(),
            code: Some("invalid_payload".to_string()),
        }],
        rate: RateInfo {
            limit: 10,
            remaining: 7,
            reset: 123,
            retry_after: 1,
        },
    };
    let mapped = WireReceiptV2::map(&null_ids, "req-null");
    assert!(mapped["results"][0]["messageId"].is_null());
    assert!(mapped["errors"][0]["messageId"].is_null());
    assert_eq!(mapped["receipt_version"], json!(2));
}

#[test]
fn unified_engine_receipt_maps_to_frozen_v2_fixture_through_adapter() {
    let fixture = fixture();
    let expected = &fixture["receipts_v2"]["partial"];
    let detail = |field: &str, code: &str, message: &str| RecordErrorDetail {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    };
    let receipt = ReceiptV2 {
        results: vec![
            RecordResult {
                index: 0,
                message_id: Some("m-100".to_string()),
                status: RecordStatus::Accepted,
                code: None,
                event_id: Some(uuid::Uuid::nil()),
                errors: Vec::new(),
            },
            RecordResult {
                index: 1,
                message_id: Some("m-101".to_string()),
                status: RecordStatus::Accepted,
                code: Some("identity_quarantined".to_string()),
                event_id: Some(uuid::Uuid::nil()),
                errors: vec![detail(
                    "",
                    "identity_quarantined",
                    "identifier conflict quarantined; record accepted under its own profile",
                )],
            },
            RecordResult {
                index: 2,
                message_id: Some("m-100".to_string()),
                status: RecordStatus::Duplicate,
                code: Some("duplicate_event".to_string()),
                event_id: Some(uuid::Uuid::nil()),
                errors: vec![detail(
                    "messageId",
                    "duplicate_event",
                    "event already accepted within the dedupe window",
                )],
            },
            RecordResult {
                index: 3,
                message_id: Some("m-103".to_string()),
                status: RecordStatus::Rejected,
                code: Some("schema_violation".to_string()),
                event_id: None,
                errors: vec![detail(
                    "properties.price",
                    "schema_violation",
                    "expected type number, got string",
                )],
            },
        ],
        committed: 2,
        duplicates: 1,
        rejected: 1,
        rate: RateInfo {
            limit: 10,
            remaining: 7,
            reset: 123,
            retry_after: 1,
        },
        telemetry: IngestTelemetry::default(),
    };
    let outcome = receipt.into_batch_outcome();
    assert_eq!(
        WireReceiptV2::map(&outcome, expected["request_id"].as_str().unwrap()),
        *expected
    );
}

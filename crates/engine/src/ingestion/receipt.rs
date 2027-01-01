//! Receipt wire compatibility adapter: negotiation parser and frozen v1/v2
//! response mappers for `BatchOutcome`.

use open_engage_contracts::RECEIPT_VERSION;
use serde_json::{json, Value};

use super::batch::BatchOutcome;
use super::unified::ProtocolVersion;

/// Receipt version negotiation from `X-OpenEngage-Receipt-Version`.
pub struct Negotiation;

impl Negotiation {
    /// Exact `"2"` (after trimming) opts into v2; a missing or unknown value
    /// keeps the v1 fallback.
    pub fn parse(header: Option<&str>) -> ProtocolVersion {
        match header.map(str::trim) {
            Some(value) if value == RECEIPT_VERSION => ProtocolVersion::V2,
            _ => ProtocolVersion::V1,
        }
    }
}

fn base_receipt(outcome: &BatchOutcome, request_id: &str) -> Value {
    let errors: Vec<Value> = outcome
        .errors
        .iter()
        .map(|error| {
            json!({
                "index": error.index,
                "messageId": error.message_id,
                "field": error.field,
                "code": error.code,
                "message": error.message,
            })
        })
        .collect();
    json!({
        "request_id": request_id,
        "received": outcome.received,
        "accepted": outcome.accepted,
        "duplicates": outcome.duplicates,
        "rejected": outcome.rejected,
        "errors": errors,
    })
}

/// Frozen v1 fallback receipt (no `receipt_version` or `results`).
pub struct ReceiptV1;

impl ReceiptV1 {
    pub fn map(outcome: &BatchOutcome, request_id: &str) -> Value {
        base_receipt(outcome, request_id)
    }
}

/// Frozen v2 receipt with numeric `receipt_version` and per-item `results`.
pub struct ReceiptV2;

impl ReceiptV2 {
    pub fn map(outcome: &BatchOutcome, request_id: &str) -> Value {
        let mut body = base_receipt(outcome, request_id);
        body["receipt_version"] = json!(2);
        let results: Vec<Value> = outcome
            .results
            .iter()
            .map(|result| {
                json!({
                    "index": result.index,
                    "messageId": result.message_id,
                    "status": result.status,
                    "code": result.code,
                })
            })
            .collect();
        body["results"] = Value::Array(results);
        body
    }
}

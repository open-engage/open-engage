//! Strict batch receipt validation for the negotiated v2 receipt and the
//! legacy v1 fallback (docs/specs/01-api-contracts.md §2.4, frozen A01
//! agreement). A malformed or contradictory receipt is never applied.

#![allow(clippy::result_large_err)] // Problem is carried by value for typed matching

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{BatchErrorEntry, Problem};

pub const RECEIPT_VERSION_HEADER: &str = "X-OpenEngage-Receipt-Version";
pub const RECEIPT_VERSION_V2: &str = "2";
pub const IDENTITY_QUARANTINED: &str = "identity_quarantined";
pub const DUPLICATE_EVENT: &str = "duplicate_event";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptVersion {
    V1,
    V2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptItemStatus {
    Accepted,
    Duplicate,
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptItemResult {
    pub index: usize,
    #[serde(rename = "messageId")]
    pub message_id: String,
    pub status: ReceiptItemStatus,
    pub code: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedReceipt {
    pub version: ReceiptVersion,
    pub request_id: String,
    pub received: usize,
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
    pub errors: Vec<BatchErrorEntry>,
    /// Exact per-index results for v2; `None` for the valid v1 fallback.
    pub results: Option<Vec<ReceiptItemResult>>,
}

fn invalid() -> Problem {
    // Safe error: code only, never envelope values or PII.
    Problem::synthetic(
        0,
        "invalid_response",
        "Invalid batch receipt",
        "Malformed or ambiguous batch receipt",
    )
}

fn strict_usize(value: Option<&Value>) -> Result<usize, Problem> {
    let n = value.and_then(Value::as_u64).ok_or_else(invalid)?;
    usize::try_from(n).map_err(|_| invalid())
}

fn optional_string(obj: &Map<String, Value>, key: &str) -> Result<Option<String>, Problem> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(invalid()),
    }
}

fn optional_text(obj: &Map<String, Value>, key: &str) -> Result<String, Problem> {
    Ok(optional_string(obj, key)?.unwrap_or_default())
}

#[derive(Clone, Copy)]
enum ErrorIdRule {
    /// Legacy v1: messageId may be omitted/null, but any supplied ID must
    /// match the submitted item at that index.
    MatchIfPresent,
    /// v2: every error names the exact submitted messageId at its index.
    RequireExact,
}

fn parse_errors(
    obj: &Map<String, Value>,
    submitted_message_ids: &[String],
    id_rule: ErrorIdRule,
) -> Result<Vec<BatchErrorEntry>, Problem> {
    let n = submitted_message_ids.len();
    let arr = obj
        .get("errors")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        let map = entry.as_object().ok_or_else(invalid)?;
        let index = strict_usize(map.get("index"))?;
        if index >= n {
            return Err(invalid());
        }
        let code = map
            .get("code")
            .and_then(Value::as_str)
            .filter(|c| !c.is_empty())
            .ok_or_else(invalid)?
            .to_string();
        let message_id = optional_string(map, "messageId")?;
        let expected = submitted_message_ids[index].as_str();
        match id_rule {
            ErrorIdRule::RequireExact if message_id.as_deref() != Some(expected) => {
                return Err(invalid());
            }
            ErrorIdRule::MatchIfPresent
                if message_id.as_deref().is_some_and(|id| id != expected) =>
            {
                return Err(invalid());
            }
            _ => {}
        }
        out.push(BatchErrorEntry {
            index,
            message_id,
            field: optional_text(map, "field")?,
            code,
            message: optional_text(map, "message")?,
        });
    }
    Ok(out)
}

fn common_counts(
    obj: &Map<String, Value>,
    n: usize,
) -> Result<(usize, usize, usize, usize), Problem> {
    let received = strict_usize(obj.get("received"))?;
    let accepted = strict_usize(obj.get("accepted"))?;
    let duplicates = strict_usize(obj.get("duplicates"))?;
    let rejected = strict_usize(obj.get("rejected"))?;
    let total = accepted
        .checked_add(duplicates)
        .and_then(|v| v.checked_add(rejected))
        .ok_or_else(invalid)?;
    if received != n || total != n {
        return Err(invalid());
    }
    Ok((received, accepted, duplicates, rejected))
}

fn validate_v1(
    obj: &Map<String, Value>,
    submitted_message_ids: &[String],
    received: usize,
    accepted: usize,
    duplicates: usize,
    rejected: usize,
) -> Result<ValidatedReceipt, Problem> {
    let errors = parse_errors(obj, submitted_message_ids, ErrorIdRule::MatchIfPresent)?;
    // A single rejected index may carry several field errors (real strict
    // schemas produce multiple entries with the same code). Group by index:
    // all entries must agree on one outcome and one rejection code.
    let n = submitted_message_ids.len();
    let mut per_index: Vec<Vec<&str>> = vec![Vec::new(); n];
    for err in &errors {
        per_index[err.index].push(err.code.as_str());
    }
    let mut rejected_indexes = 0usize;
    let mut quarantined = 0usize;
    let mut duplicate_warnings = 0usize;
    for codes in &per_index {
        if codes.is_empty() {
            continue;
        }
        let is_warning = |c: &str| c == DUPLICATE_EVENT || c == IDENTITY_QUARANTINED;
        if codes.iter().any(|c| is_warning(c)) {
            if codes.len() != 1 {
                return Err(invalid());
            }
            if codes[0] == DUPLICATE_EVENT {
                duplicate_warnings += 1;
            } else {
                quarantined += 1;
            }
            continue;
        }
        let first = codes[0];
        if codes.iter().any(|c| *c != first) {
            return Err(invalid());
        }
        rejected_indexes += 1;
    }
    if rejected_indexes != rejected || quarantined > accepted || duplicate_warnings > duplicates {
        return Err(invalid());
    }
    Ok(ValidatedReceipt {
        version: ReceiptVersion::V1,
        request_id: optional_text(obj, "request_id")?,
        received,
        accepted,
        duplicates,
        rejected,
        errors,
        results: None,
    })
}

fn validate_v2(
    obj: &Map<String, Value>,
    submitted_message_ids: &[String],
    received: usize,
    accepted: usize,
    duplicates: usize,
    rejected: usize,
) -> Result<ValidatedReceipt, Problem> {
    let version = obj.get("receipt_version").ok_or_else(invalid)?;
    if !version.is_number() || version.as_u64() != Some(2) {
        return Err(invalid());
    }
    let arr = obj
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    let n = submitted_message_ids.len();
    if arr.len() != n {
        return Err(invalid());
    }
    let errors = parse_errors(obj, submitted_message_ids, ErrorIdRule::RequireExact)?;
    let mut results: Vec<Option<ReceiptItemResult>> = vec![None; n];
    let (mut c_accepted, mut c_duplicates, mut c_rejected) = (0usize, 0usize, 0usize);
    for entry in arr {
        let map = entry.as_object().ok_or_else(invalid)?;
        let index = strict_usize(map.get("index"))?;
        if index >= n || results[index].is_some() {
            return Err(invalid());
        }
        // The SDK always submits a messageId; null or a different id is
        // malformed and closes no rows.
        let message_id = map
            .get("messageId")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        if message_id != submitted_message_ids[index] {
            return Err(invalid());
        }
        let status_str = map
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        if !map.contains_key("code") {
            return Err(invalid());
        }
        let code = optional_string(map, "code")?;
        let status = match status_str {
            "accepted" => {
                if code.as_deref().is_some_and(|c| c != IDENTITY_QUARANTINED) {
                    return Err(invalid());
                }
                c_accepted += 1;
                ReceiptItemStatus::Accepted
            }
            "duplicate" => {
                if code.as_deref() != Some(DUPLICATE_EVENT) {
                    return Err(invalid());
                }
                c_duplicates += 1;
                ReceiptItemStatus::Duplicate
            }
            "rejected" => {
                match code.as_deref() {
                    None | Some("") => return Err(invalid()),
                    Some(DUPLICATE_EVENT | IDENTITY_QUARANTINED) => return Err(invalid()),
                    Some(_) => {}
                }
                c_rejected += 1;
                ReceiptItemStatus::Rejected
            }
            _ => return Err(invalid()),
        };
        results[index] = Some(ReceiptItemResult {
            index,
            message_id: message_id.to_string(),
            status,
            code,
        });
    }
    if results.iter().any(Option::is_none)
        || (c_accepted, c_duplicates, c_rejected) != (accepted, duplicates, rejected)
    {
        return Err(invalid());
    }
    let results: Vec<ReceiptItemResult> = results.into_iter().flatten().collect();

    // Errors and results must agree: every non-accepted item is explained at
    // its index with the same code, warnings match accepted warnings, and a
    // plain acceptance carries no error entry.
    let error_indexes: Vec<Vec<&str>> = {
        let mut per_index: Vec<Vec<&str>> = vec![Vec::new(); n];
        for err in &errors {
            per_index[err.index].push(err.code.as_str());
        }
        per_index
    };
    for result in &results {
        let codes = &error_indexes[result.index];
        match result.status {
            ReceiptItemStatus::Accepted => match result.code.as_deref() {
                None => {
                    if !codes.is_empty() {
                        return Err(invalid());
                    }
                }
                Some(IDENTITY_QUARANTINED) => {
                    if codes.is_empty() || codes.iter().any(|c| *c != IDENTITY_QUARANTINED) {
                        return Err(invalid());
                    }
                }
                Some(_) => return Err(invalid()),
            },
            ReceiptItemStatus::Duplicate => {
                if codes.is_empty() || codes.iter().any(|c| *c != DUPLICATE_EVENT) {
                    return Err(invalid());
                }
            }
            ReceiptItemStatus::Rejected => {
                let expected = result.code.as_deref().unwrap_or_default();
                if codes.is_empty() || codes.iter().any(|c| *c != expected) {
                    return Err(invalid());
                }
            }
        }
    }

    Ok(ValidatedReceipt {
        version: ReceiptVersion::V2,
        request_id: optional_text(obj, "request_id")?,
        received,
        accepted,
        duplicates,
        rejected,
        errors,
        results: Some(results),
    })
}

/// Validate a batch HTTP 202 receipt against the submitted message IDs.
/// Returns a safe `invalid_response` [`Problem`] when the receipt is
/// malformed, contradictory, or ambiguous; callers must then keep every row
/// with its original ID. Non-202 responses are rejected before this is called.
pub fn validate_batch_receipt(
    response: &Value,
    submitted_message_ids: &[String],
) -> Result<ValidatedReceipt, Problem> {
    let obj = response.as_object().ok_or_else(invalid)?;
    let (received, accepted, duplicates, rejected) =
        common_counts(obj, submitted_message_ids.len())?;
    let has_version = obj.contains_key("receipt_version");
    let has_results = obj.contains_key("results");
    if has_version || has_results {
        validate_v2(
            obj,
            submitted_message_ids,
            received,
            accepted,
            duplicates,
            rejected,
        )
    } else {
        validate_v1(
            obj,
            submitted_message_ids,
            received,
            accepted,
            duplicates,
            rejected,
        )
    }
}

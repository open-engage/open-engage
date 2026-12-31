//! Pure manifest reconciliation for the V01 baseline.
//!
//! The reference expectation comes only from the manifest (fixed message
//! IDs, expected content); it never calls the ingestion fast/normal paths.
//! `reconcile` compares that expectation against observed PostgreSQL rows
//! aggregated per message ID and reports every mismatch. In particular a
//! balanced loss (one accepted ID missing) plus a duplicate effect (another
//! ID counted twice) still fails: totals alone are never sufficient.

use std::collections::BTreeMap;

use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expectation {
    /// Accepted order_completed: exactly one event, dedupe and journey signal.
    AcceptedOrder,
    /// Accepted client track before identify (checkout_started): exactly one
    /// event, dedupe and journey signal, attributed to the later canonical profile.
    AcceptedCheckout,
    /// Accepted identify: dedupe only, no event row and no journey signal.
    AcceptedIdentify,
    /// Rejected (strict schema): quarantine evidence only, nothing else.
    Rejected,
}

#[derive(Debug, Clone)]
pub struct ManifestEntry {
    pub message_id: &'static str,
    pub expectation: Expectation,
    /// Expected stored properties for accepted tracks; None otherwise.
    pub properties: Option<Value>,
    /// Expected occurred_at (RFC 3339, seconds) for accepted orders.
    pub occurred_at: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Observed {
    pub event_count: i64,
    pub dedupe_count: i64,
    pub signal_count: i64,
    pub quarantine_count: i64,
    pub user_id: Option<String>,
    pub event_type: Option<String>,
    pub properties: Option<Value>,
    pub anonymous_id: Option<String>,
    pub occurred_at: Option<String>,
}

/// Compare the manifest against per-ID observed rows plus the full set of
/// event message IDs actually present (bidirectional check: unexpected IDs
/// in the database are failures too). Returns human-readable mismatches;
/// empty means exact reconciliation.
pub fn reconcile(
    manifest: &[ManifestEntry],
    observed: &BTreeMap<String, Observed>,
    present_event_ids: &BTreeMap<String, i64>,
    expected_profile: &str,
    expected_anonymous_id: Option<&str>,
) -> Vec<String> {
    let mut errors = Vec::new();

    let known: std::collections::BTreeSet<&str> = manifest.iter().map(|e| e.message_id).collect();

    for id in present_event_ids.keys() {
        if !known.contains(id.as_str()) {
            errors.push(format!("unexpected event row for unknown message_id {id}"));
        }
    }
    for id in observed.keys() {
        if !known.contains(id.as_str()) {
            errors.push(format!(
                "unexpected observed rows for unknown message_id {id}"
            ));
        }
    }

    for entry in manifest {
        let id = entry.message_id;
        let obs = observed.get(id).cloned().unwrap_or_default();
        match entry.expectation {
            Expectation::AcceptedOrder | Expectation::AcceptedCheckout => {
                let expected_type = match entry.expectation {
                    Expectation::AcceptedOrder => "order_completed",
                    Expectation::AcceptedCheckout => "checkout_started",
                    _ => unreachable!(),
                };
                check_count(&mut errors, id, "events", obs.event_count, 1);
                check_count(&mut errors, id, "dedupe", obs.dedupe_count, 1);
                check_count(&mut errors, id, "journey_signals", obs.signal_count, 1);
                check_count(&mut errors, id, "quarantine", obs.quarantine_count, 0);
                if obs.event_count == 1 {
                    if obs.user_id.as_deref() != Some(expected_profile) {
                        errors.push(format!(
                            "{id}: event attributed to profile {:?}, expected {expected_profile}",
                            obs.user_id
                        ));
                    }
                    if obs.event_type.as_deref() != Some(expected_type) {
                        errors.push(format!(
                            "{id}: event type {:?}, expected {expected_type}",
                            obs.event_type
                        ));
                    }
                    if let (Some(want), Some(got)) = (&entry.properties, &obs.properties)
                        && want != got
                    {
                        errors.push(format!("{id}: properties {got} != expected {want}"));
                    }
                    if let (Some(want), Some(got)) = (&entry.occurred_at, &obs.occurred_at)
                        && want != got
                    {
                        errors.push(format!("{id}: occurred_at {got} != expected {want}"));
                    }
                    if let Some(want_anon) = expected_anonymous_id
                        && obs.anonymous_id.as_deref() != Some(want_anon)
                    {
                        errors.push(format!(
                            "{id}: anonymous_id {:?}, expected {want_anon}",
                            obs.anonymous_id
                        ));
                    }
                }
            }
            Expectation::AcceptedIdentify => {
                check_count(&mut errors, id, "events", obs.event_count, 0);
                check_count(&mut errors, id, "dedupe", obs.dedupe_count, 1);
                check_count(&mut errors, id, "journey_signals", obs.signal_count, 0);
                check_count(&mut errors, id, "quarantine", obs.quarantine_count, 0);
            }
            Expectation::Rejected => {
                check_count(&mut errors, id, "events", obs.event_count, 0);
                check_count(&mut errors, id, "dedupe", obs.dedupe_count, 0);
                check_count(&mut errors, id, "journey_signals", obs.signal_count, 0);
                check_count(&mut errors, id, "quarantine", obs.quarantine_count, 1);
            }
        }
    }
    errors
}

fn check_count(errors: &mut Vec<String>, id: &str, what: &str, got: i64, want: i64) {
    if got != want {
        errors.push(format!("{id}: {what} count {got}, expected {want}"));
    }
}

/// Strict batch-receipt validation (frozen v2 agreement).
///
/// Returns Ok(true) for a negotiated v2 receipt, Ok(false) for a valid v1
/// fallback. Any malformed or ambiguous receipt is Err: callers must not
/// drop/delete the sent rows on Err, only retry with the same IDs.
pub fn validate_batch_receipt(
    sent_ids: &[Option<&str>],
    body: &Value,
    negotiated: bool,
    expect_v1_only: bool,
) -> Result<bool, String> {
    let received = body
        .get("received")
        .and_then(Value::as_u64)
        .ok_or_else(|| "receipt.received missing/not unsigned".to_string())?;
    let accepted = body
        .get("accepted")
        .and_then(Value::as_u64)
        .ok_or_else(|| "receipt.accepted missing/not unsigned".to_string())?;
    let duplicates = body
        .get("duplicates")
        .and_then(Value::as_u64)
        .ok_or_else(|| "receipt.duplicates missing/not unsigned".to_string())?;
    let rejected = body
        .get("rejected")
        .and_then(Value::as_u64)
        .ok_or_else(|| "receipt.rejected missing/not unsigned".to_string())?;
    if received != sent_ids.len() as u64 {
        return Err(format!(
            "receipt.received {received} != sent {}",
            sent_ids.len()
        ));
    }
    if accepted + duplicates + rejected != received {
        return Err(format!(
            "receipt totals {accepted}+{duplicates}+{rejected} != received {received}"
        ));
    }
    let errs = body
        .get("errors")
        .and_then(Value::as_array)
        .ok_or_else(|| "receipt.errors missing/not array".to_string())?;
    for e in errs {
        let idx = e
            .get("index")
            .and_then(Value::as_u64)
            .ok_or_else(|| "receipt error.index missing".to_string())?;
        if idx as usize >= sent_ids.len() {
            return Err(format!("receipt error.index {idx} out of range"));
        }
        if e.get("code").and_then(Value::as_str).is_none() {
            return Err("receipt error.code missing".to_string());
        }
        if let Some(mid) = e.get("messageId").and_then(Value::as_str)
            && sent_ids[idx as usize] != Some(mid)
        {
            return Err(format!(
                "receipt error messageId {mid:?} != sent {:?} at index {idx}",
                sent_ids[idx as usize]
            ));
        }
    }

    let has_version = body.get("receipt_version").is_some();
    let has_results = body.get("results").is_some();
    if expect_v1_only && (has_version || has_results) {
        return Err("v1-only response carried receipt_version/results".to_string());
    }
    if !has_version && !has_results {
        // Pre-B01 servers ignore the negotiation header: a valid v1 body is
        // the documented fallback. Without negotiation it is plain v1.
        let _ = negotiated;
        return Ok(false);
    }
    if body.get("receipt_version").and_then(Value::as_u64) != Some(2) {
        return Err("receipt.receipt_version is not numeric 2".to_string());
    }
    let results = body
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| "receipt.results missing/not array".to_string())?;
    if results.len() != sent_ids.len() {
        return Err(format!(
            "receipt.results len {} != sent {}",
            results.len(),
            sent_ids.len()
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    let (mut n_accepted, mut n_dup, mut n_rej) = (0u64, 0u64, 0u64);
    for r in results {
        let idx = r
            .get("index")
            .and_then(Value::as_u64)
            .ok_or_else(|| "result.index missing".to_string())?;
        if idx as usize >= sent_ids.len() || !seen.insert(idx as usize) {
            return Err(format!("result.index {idx} out of range or repeated"));
        }
        match r.get("messageId") {
            Some(Value::String(mid)) => {
                if sent_ids[idx as usize] != Some(mid.as_str()) {
                    return Err(format!(
                        "result messageId {mid:?} != sent {:?} at index {idx}",
                        sent_ids[idx as usize]
                    ));
                }
            }
            Some(Value::Null) => {
                if sent_ids[idx as usize].is_some() {
                    return Err(format!(
                        "result messageId null but sent {:?} at index {idx}",
                        sent_ids[idx as usize]
                    ));
                }
            }
            _ => return Err("result.messageId missing".to_string()),
        }
        let status = r
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| "result.status missing".to_string())?;
        let code = match r.get("code") {
            Some(Value::Null) => None,
            Some(Value::String(c)) => Some(c.as_str()),
            _ => return Err("result.code missing/not string-or-null".to_string()),
        };
        match status {
            "accepted" => {
                n_accepted += 1;
                // identity_quarantined is an accepted warning, never a reject.
                if code == Some("duplicate_event") || code == Some("schema_violation") {
                    return Err(format!("accepted result carries reject code {code:?}"));
                }
            }
            "duplicate" => n_dup += 1,
            "rejected" => n_rej += 1,
            other => return Err(format!("unknown result.status {other:?}")),
        }
    }
    if (n_accepted, n_dup, n_rej) != (accepted, duplicates, rejected) {
        return Err(format!(
            "results counts ({n_accepted},{n_dup},{n_rej}) != totals ({accepted},{duplicates},{rejected})"
        ));
    }
    Ok(true)
}

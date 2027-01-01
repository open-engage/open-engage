#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_contracts::{
    codes, ProblemDetails, Role, Scope, EVENT_CATALOG_JSON, RECEIPT_VERSION, RECEIPT_VERSION_HEADER,
};
use serde_json::Value;

const FIXTURE: &str = include_str!("../fixtures/wire.json");
const CATALOG_FIXTURE: &str = include_str!("../fixtures/event-catalog.json");

fn fixture() -> Value {
    serde_json::from_str(FIXTURE).expect("wire fixture must be valid JSON")
}

#[test]
fn scopes_and_roles_match_the_shared_wire_fixture() {
    let fixture = fixture();
    let scopes: Vec<&str> = fixture["scopes"]
        .as_array()
        .expect("scopes")
        .iter()
        .map(|v| v.as_str().expect("scope string"))
        .collect();
    let actual: Vec<&str> = Scope::all().into_iter().map(Scope::as_str).collect();
    assert_eq!(actual, scopes);
    for scope in scopes {
        let parsed = Scope::parse(scope).expect("fixture scope parses");
        let json = serde_json::to_value(parsed).expect("scope serializes");
        assert_eq!(json, Value::String(scope.to_string()));
    }
    assert_eq!(Role::Member.scopes(), vec![Scope::IngestWrite, Scope::Read]);
    assert_eq!(Role::Owner.scopes(), Scope::all().to_vec());
}

#[test]
fn every_public_error_code_is_in_the_fixture() {
    let fixture = fixture();
    let codes: Vec<&str> = fixture["error_codes"]
        .as_array()
        .expect("error_codes")
        .iter()
        .map(|v| v.as_str().expect("code string"))
        .collect();
    let constants = [
        codes::INVALID_PAYLOAD,
        codes::MISSING_IDENTITY,
        codes::DUPLICATE_EVENT,
        codes::PROFILE_NOT_FOUND,
        codes::USER_ERASED,
        codes::EXPORT_NOT_FOUND,
        codes::EXPORT_NOT_READY,
        codes::EXPORT_FAILED,
        codes::EXPORT_EXPIRED,
        codes::SEGMENT_NOT_FOUND,
        codes::JOURNEY_NOT_FOUND,
        codes::JOURNEY_NOT_ACTIVE,
        codes::INVALID_RULE,
        codes::CONSENT_REQUIRED,
        codes::PAYLOAD_TOO_LARGE,
        codes::RATE_LIMITED,
        codes::SCHEMA_VIOLATION,
        codes::DUPLICATE_FILE,
        codes::SERVICE_UNAVAILABLE,
        codes::NOT_FOUND,
        codes::METHOD_NOT_ALLOWED,
        codes::INVALID_CURSOR,
        codes::INSUFFICIENT_SCOPE,
        codes::UNAUTHORIZED,
        codes::MISSING_CREDENTIALS,
        codes::INVALID_API_KEY,
        codes::FORBIDDEN,
        codes::CONFLICT,
        codes::IDENTITY_QUARANTINED,
        codes::ID_CONFLICT,
    ];
    assert_eq!(codes, constants);
    let problem = ProblemDetails::new(422, codes::SCHEMA_VIOLATION, "Invalid payload", "bad row");
    let body = serde_json::to_value(&problem).expect("problem serializes");
    assert_eq!(body["code"], "schema_violation");
    assert_eq!(
        body["type"],
        "https://docs.openengage.dev/problems/schema_violation"
    );
}

#[test]
fn receipt_fixtures_distinguish_partial_acceptance_from_invalid_totals() {
    let fixture = fixture();
    let partial = &fixture["receipts"]["partial"];
    let total = partial["accepted"].as_i64().expect("accepted")
        + partial["duplicates"].as_i64().expect("duplicates")
        + partial["rejected"].as_i64().expect("rejected");
    assert_eq!(partial["received"].as_i64(), Some(total));
    assert_eq!(partial["errors"][0]["code"], codes::SCHEMA_VIOLATION);

    let invalid = &fixture["receipts"]["invalid_total"];
    let invalid_total = invalid["accepted"].as_i64().expect("accepted")
        + invalid["duplicates"].as_i64().expect("duplicates")
        + invalid["rejected"].as_i64().expect("rejected");
    assert_ne!(invalid["received"].as_i64(), Some(invalid_total));

    let timestamps = &fixture["timestamps"];
    for key in ["iso_utc", "offset"] {
        let value = timestamps[key].as_str().expect("timestamp");
        assert!(value.contains('T') && value.len() >= 20, "{key}={value}");
    }
}

/// Executable receipt validator shared by the contract tests: returns every
/// problem found; an empty vec means a queued SDK may apply this `202` ACK.
/// Handles a negotiated v2 receipt and the valid v1 fallback (only when both
/// `receipt_version` and `results` are absent).
fn receipt_problems(resp: &Value, submitted_ids: &[&str]) -> Vec<String> {
    let mut problems = Vec::new();
    let Some(object) = resp.as_object() else {
        return vec!["receipt must be a JSON object".to_string()];
    };
    let n = submitted_ids.len();
    let count = |key: &str| -> Option<u64> {
        object
            .get(key)
            .filter(|value| value.is_number())
            .and_then(Value::as_u64)
    };
    let (Some(received), Some(accepted), Some(duplicates), Some(rejected)) = (
        count("received"),
        count("accepted"),
        count("duplicates"),
        count("rejected"),
    ) else {
        return vec!["receipt counts must be non-negative integers".to_string()];
    };
    if received != n as u64 {
        problems.push(format!("received {received} != submitted {n}"));
    }
    let total = accepted
        .checked_add(duplicates)
        .and_then(|sum| sum.checked_add(rejected));
    if total != Some(n as u64) {
        problems.push(format!(
            "accepted+duplicates+rejected {total:?} != submitted {n}"
        ));
    }
    let has_v2 = object.contains_key("receipt_version") || object.contains_key("results");
    let Some(error_values) = object.get("errors").and_then(Value::as_array) else {
        problems.push("errors must be an array".to_string());
        return problems;
    };
    let mut errors_by_index: std::collections::HashMap<usize, Vec<String>> =
        std::collections::HashMap::new();
    for entry in error_values {
        let Some(index) = entry
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|index| *index < n)
        else {
            problems.push(format!("errors[] index out of range: {entry}"));
            continue;
        };
        let Some(code) = entry
            .get("code")
            .and_then(Value::as_str)
            .filter(|code| !code.is_empty())
        else {
            problems.push(format!("errors[] entry missing code: {entry}"));
            continue;
        };
        let message_id = match entry.get("messageId") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) => Some(id.as_str()),
            Some(other) => {
                problems.push(format!("errors[] messageId has bad type: {other}"));
                continue;
            }
        };
        if message_id.is_some_and(|id| id != submitted_ids[index]) {
            problems.push(format!(
                "errors[] index {index} messageId {message_id:?} != submitted {:?}",
                submitted_ids[index]
            ));
            continue;
        }
        if has_v2 && message_id != Some(submitted_ids[index]) {
            problems.push(format!(
                "errors[] v2 index {index} must carry submitted messageId {:?}",
                submitted_ids[index]
            ));
            continue;
        }
        for field in ["field", "message"] {
            if entry
                .get(field)
                .is_some_and(|value| !value.is_null() && !value.is_string())
            {
                problems.push(format!("errors[] {field} has bad type: {entry}"));
            }
        }
        errors_by_index
            .entry(index)
            .or_default()
            .push(code.to_string());
    }
    if !has_v2 {
        // Valid v1 fallback (also covers legacy servers and NULL fingerprints):
        // errors[] may repeat an index for distinct field-level rejections of
        // the same code, and v1 may omit duplicate_event error entries.
        let (mut rejected_items, mut quarantined, mut duplicate_warnings) = (0u64, 0u64, 0u64);
        for codes in errors_by_index.values() {
            let first = codes[0].as_str();
            let is_warning =
                |code: &str| code == codes::DUPLICATE_EVENT || code == codes::IDENTITY_QUARANTINED;
            if codes.iter().any(|code| is_warning(code)) {
                if codes.len() != 1 {
                    problems.push(format!(
                        "v1 index has contradictory warning entries: {codes:?}"
                    ));
                } else if first == codes::DUPLICATE_EVENT {
                    duplicate_warnings += 1;
                } else {
                    quarantined += 1;
                }
                continue;
            }
            if codes.iter().any(|code| code != first) {
                problems.push(format!(
                    "v1 index has contradictory rejection codes: {codes:?}"
                ));
            } else {
                rejected_items += 1;
            }
        }
        if rejected_items != rejected {
            problems.push(format!(
                "v1 unique rejected indexes {rejected_items} != rejected {rejected}"
            ));
        }
        if quarantined > accepted {
            problems.push(format!(
                "v1 identity_quarantined indexes {quarantined} > accepted {accepted}"
            ));
        }
        if duplicate_warnings > duplicates {
            problems.push(format!(
                "v1 duplicate_event indexes {duplicate_warnings} > duplicates {duplicates}"
            ));
        }
        return problems;
    }

    if object.get("receipt_version").and_then(Value::as_u64) != Some(2)
        || !object.get("receipt_version").is_some_and(Value::is_number)
    {
        problems.push("receipt_version must be numeric 2".to_string());
    }
    let Some(results) = object.get("results").and_then(Value::as_array) else {
        problems.push("results must be an array".to_string());
        return problems;
    };
    if results.len() != n {
        problems.push(format!("results len {} != submitted {n}", results.len()));
    }
    let mut seen_indexes = vec![false; n];
    let (mut c_accepted, mut c_duplicates, mut c_rejected) = (0u64, 0u64, 0u64);
    for result in results {
        let Some(index) = result
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|index| *index < n)
        else {
            problems.push(format!("result index out of range: {result}"));
            continue;
        };
        if seen_indexes[index] {
            problems.push(format!("duplicate result index {index}"));
            continue;
        }
        seen_indexes[index] = true;
        let expected_id = submitted_ids[index];
        if result.get("messageId").and_then(Value::as_str) != Some(expected_id) {
            problems.push(format!(
                "index {index} messageId {:?} != submitted {expected_id:?}",
                result.get("messageId")
            ));
        }
        let Some(code_value) = result.get("code") else {
            problems.push(format!("index {index} missing code"));
            continue;
        };
        let code = match code_value {
            Value::Null => None,
            Value::String(code) => Some(code.as_str()),
            other => {
                problems.push(format!("index {index} code has bad type: {other}"));
                continue;
            }
        };
        let error_codes = errors_by_index.get(&index).cloned().unwrap_or_default();
        match result.get("status").and_then(Value::as_str) {
            Some("accepted") => {
                c_accepted += 1;
                match code {
                    None if error_codes.is_empty() => {}
                    Some(codes::IDENTITY_QUARANTINED)
                        if !error_codes.is_empty()
                            && error_codes
                                .iter()
                                .all(|c| c == codes::IDENTITY_QUARANTINED) => {}
                    _ => problems.push(format!(
                        "accepted index {index} has contradictory code/errors: {code:?} {error_codes:?}"
                    )),
                }
            }
            Some("duplicate") => {
                c_duplicates += 1;
                if code != Some(codes::DUPLICATE_EVENT)
                    || error_codes.is_empty()
                    || error_codes.iter().any(|c| c != codes::DUPLICATE_EVENT)
                {
                    problems.push(format!(
                        "duplicate index {index} must agree on duplicate_event: {code:?} {error_codes:?}"
                    ));
                }
            }
            Some("rejected") => {
                c_rejected += 1;
                let Some(code) = code else {
                    problems.push(format!("rejected index {index} must carry a code"));
                    continue;
                };
                if code.is_empty()
                    || code == codes::DUPLICATE_EVENT
                    || code == codes::IDENTITY_QUARANTINED
                {
                    problems.push(format!("rejected index {index} has invalid code {code:?}"));
                } else if error_codes.is_empty() || error_codes.iter().any(|c| c != code) {
                    problems.push(format!(
                        "rejected index {index} errors disagree with code {code:?}: {error_codes:?}"
                    ));
                }
            }
            other => problems.push(format!("index {index} unknown status {other:?}")),
        }
    }
    if seen_indexes.iter().any(|seen| !seen) {
        problems.push(format!(
            "results indexes do not cover exactly 0..{} once each: {seen_indexes:?}",
            n - 1
        ));
    }
    if (c_accepted, c_duplicates, c_rejected) != (accepted, duplicates, rejected) {
        problems.push(format!(
            "status counts {:?} disagree with totals {:?}",
            (c_accepted, c_duplicates, c_rejected),
            (accepted, duplicates, rejected)
        ));
    }
    problems
}

#[test]
fn v1_receipt_fixture_stays_v1_compatible() {
    let fixture = fixture();
    let v1 = &fixture["receipts"]["partial"];
    assert!(
        v1.get("receipt_version").is_none(),
        "v1 fixture must not grow v2 fields"
    );
    assert!(
        v1.get("results").is_none(),
        "v1 fixture must not grow v2 fields"
    );
    assert!(
        v1["errors"]
            .as_array()
            .is_some_and(|errors| errors.iter().all(|e| e["code"] != codes::DUPLICATE_EVENT)),
        "v1 fixture deliberately has no duplicate_event error entry"
    );
    assert_eq!(RECEIPT_VERSION_HEADER, "X-OpenEngage-Receipt-Version");
    assert_eq!(RECEIPT_VERSION, "2");
    assert_eq!(codes::IDENTITY_QUARANTINED, "identity_quarantined");
    assert_eq!(codes::ID_CONFLICT, "id_conflict");
}

#[test]
fn receipts_v2_partial_is_a_valid_negotiated_receipt() {
    let fixture = fixture();
    let v2 = &fixture["receipts_v2"];
    let ids: Vec<&str> = v2["message_ids"]
        .as_array()
        .expect("message_ids is an array")
        .iter()
        .map(|v| v.as_str().expect("message_ids entries are strings"))
        .collect();
    assert_eq!(ids, ["m-100", "m-101", "m-100", "m-103"]);

    let partial = &v2["partial"];
    assert_eq!(partial["receipt_version"], 2);
    assert!(
        partial["receipt_version"].is_number(),
        "receipt_version is numeric, not a string"
    );
    assert_eq!(
        receipt_problems(partial, &ids),
        Vec::<String>::new(),
        "partial v2 receipt must validate against submitted ids"
    );
    // identity_quarantined is an accepted warning, never a rejection.
    let quarantined = &partial["results"][1];
    assert_eq!(quarantined["status"], "accepted");
    assert_eq!(quarantined["code"], codes::IDENTITY_QUARANTINED);
    // v1 counts/errors ride along unchanged alongside results[].
    assert_eq!(partial["received"].as_u64().unwrap(), ids.len() as u64);
    assert!(partial["errors"].as_array().is_some_and(|e| {
        e.iter()
            .any(|x| x["code"] == codes::IDENTITY_QUARANTINED && x["index"] == 1)
    }));
}

#[test]
fn receipts_v2_invalid_examples_fail_validation() {
    let fixture = fixture();
    let v2 = &fixture["receipts_v2"];
    let ids: Vec<&str> = v2["message_ids"]
        .as_array()
        .expect("message_ids")
        .iter()
        .map(|v| v.as_str().expect("string id"))
        .collect();
    for key in ["invalid_index", "invalid_id"] {
        let resp = &v2[key];
        assert!(resp.is_object(), "{key} is a response object");
        let problems = receipt_problems(resp, &ids);
        assert!(
            !problems.is_empty(),
            "{key} must be rejected as a malformed ACK"
        );
    }
    let index_problems = receipt_problems(&v2["invalid_index"], &ids).join(";");
    assert!(
        index_problems.contains("indexes"),
        "invalid_index: {index_problems}"
    );
    let id_problems = receipt_problems(&v2["invalid_id"], &ids).join(";");
    assert!(
        id_problems.contains("messageId"),
        "invalid_id: {id_problems}"
    );
}

#[test]
fn receipts_v2_id_conflict_and_multi_field_examples_validate() {
    let fixture = fixture();
    let v2 = &fixture["receipts_v2"];
    let ids: Vec<&str> = v2["message_ids"]
        .as_array()
        .expect("message_ids")
        .iter()
        .map(|v| v.as_str().expect("string id"))
        .collect();
    let conflict = &v2["id_conflict"];
    assert_eq!(receipt_problems(conflict, &ids), Vec::<String>::new());
    assert_eq!(conflict["results"][3]["status"], "rejected");
    assert_eq!(conflict["results"][3]["code"], codes::ID_CONFLICT);
    assert_eq!(conflict["rejected"], 1);
    assert_eq!(conflict["duplicates"], 1);
    assert!(conflict["errors"].as_array().is_some_and(|errors| {
        errors
            .iter()
            .any(|e| e["code"] == codes::ID_CONFLICT && e["index"] == 3)
    }));

    let multi = &v2["multi_field"];
    assert_eq!(receipt_problems(multi, &ids), Vec::<String>::new());
    // Two field-level errors at one index count as one rejected item.
    let repeated: Vec<&Value> = multi["errors"]
        .as_array()
        .expect("errors")
        .iter()
        .filter(|e| e["index"] == 3)
        .collect();
    assert_eq!(repeated.len(), 2);
    assert!(repeated
        .iter()
        .all(|e| e["code"] == codes::SCHEMA_VIOLATION));
    assert_eq!(multi["rejected"], 1);

    let mut contradictory = multi.clone();
    contradictory["errors"][2]["code"] = Value::String(codes::INVALID_PAYLOAD.into());
    assert!(!receipt_problems(&contradictory, &ids).is_empty());
    let mut wrong_id = multi.clone();
    wrong_id["errors"][2]["messageId"] = Value::String("m-other".into());
    assert!(!receipt_problems(&wrong_id, &ids).is_empty());
}

#[test]
fn v2_receipt_validation_allows_v1_fallback_only_when_both_v2_fields_absent() {
    let fixture = fixture();
    let v1_ids = ["p0", "p1", "p2"];
    let v1 = &fixture["receipts"]["partial"];
    assert_eq!(
        receipt_problems(v1, &v1_ids),
        Vec::<String>::new(),
        "valid v1 fallback must be accepted (and may omit duplicate errors)"
    );
    assert!(!receipt_problems(&fixture["receipts"]["invalid_total"], &["x", "y"]).is_empty());

    let mut version_only = v1.clone();
    version_only["receipt_version"] = serde_json::json!(2);
    assert!(!receipt_problems(&version_only, &v1_ids).is_empty());
    let mut results_only = v1.clone();
    results_only["results"] = serde_json::json!([]);
    assert!(!receipt_problems(&results_only, &v1_ids).is_empty());
    let mut wrong_version = v1.clone();
    wrong_version["receipt_version"] = serde_json::json!("2");
    wrong_version["results"] = serde_json::json!([]);
    assert!(!receipt_problems(&wrong_version, &v1_ids).is_empty());

    let v1_multi = serde_json::json!({
        "request_id": "req-v1-multi",
        "received": 2,
        "accepted": 1,
        "duplicates": 0,
        "rejected": 1,
        "errors": [
            {"index": 0, "messageId": "m-1", "field": "properties.order_id", "code": "schema_violation", "message": "expected string"},
            {"index": 0, "messageId": "m-1", "field": "properties.total", "code": "schema_violation", "message": "expected number"}
        ]
    });
    assert_eq!(
        receipt_problems(&v1_multi, &["m-1", "m-2"]),
        Vec::<String>::new()
    );
    let mut v1_conflict = v1_multi.clone();
    v1_conflict["errors"][1]["code"] = Value::String(codes::INVALID_PAYLOAD.into());
    assert!(!receipt_problems(&v1_conflict, &["m-1", "m-2"]).is_empty());
    let mut v1_bad_id = v1_multi.clone();
    v1_bad_id["errors"][1]["messageId"] = Value::String("m-other".into());
    assert!(!receipt_problems(&v1_bad_id, &["m-1", "m-2"]).is_empty());
}

fn catalog() -> Value {
    serde_json::from_str(CATALOG_FIXTURE).expect("event catalog must be valid JSON")
}

#[test]
fn event_catalog_covers_the_five_canonical_events() {
    let catalog = catalog();
    let embedded: Value =
        serde_json::from_str(EVENT_CATALOG_JSON).expect("embedded catalog parses");
    assert_eq!(catalog, embedded);
    assert_eq!(catalog["catalog_version"], 1);
    assert_eq!(catalog["enforcement"]["status"], "conditional_source_only");
    assert_eq!(
        catalog["enforcement"]["source"]["status"], "conditional_opt_in_allowlist",
        "source enforcement is conditional and opt-in, not blanket enforcement"
    );
    assert_eq!(
        catalog["enforcement"]["source"]["env"],
        "OPENENGAGE_FINANCIAL_EVENT_KEY_IDS"
    );
    assert_eq!(
        catalog["enforcement"]["source"]["rejected"]["code"],
        "financial_source_untrusted"
    );
    assert_eq!(
        catalog["enforcement"]["source"]["rejected"]["http_status"],
        403
    );
    assert_eq!(
        catalog["enforcement"]["schema"]["status"], "not_enforced",
        "source enforcement must not claim catalog schema validation"
    );
    assert_eq!(
        catalog["enforcement"]["source"]["events"],
        serde_json::json!(["order_completed", "order_refunded"])
    );
    assert!(catalog["versioning"]["additive_changes"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert!(catalog["versioning"]["breaking_changes"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert!(catalog["client_operations"].as_array().is_some_and(|ops| {
        ops.iter()
            .any(|o| o["unsupported_result"] == "requires_backend")
    }));

    let events = catalog["events"].as_array().expect("events array");
    let names: Vec<&str> = events
        .iter()
        .map(|e| e["name"].as_str().expect("name"))
        .collect();
    assert_eq!(
        names,
        [
            "product_viewed",
            "checkout_started",
            "order_completed",
            "order_refunded",
            "notification_opened"
        ]
    );

    for event in events {
        let name = event["name"].as_str().expect("name");
        assert!(
            matches!(
                event["support_status"].as_str(),
                Some("supported" | "planned")
            ),
            "{name} support_status"
        );
        for field in [
            "owner",
            "trigger",
            "consent_purpose",
            "identity",
            "migration",
        ] {
            assert!(
                event[field].as_str().is_some_and(|s| !s.is_empty()),
                "{name}.{field} must be a non-empty string"
            );
        }
        assert_eq!(event["schema_version"], 1, "{name} schema_version");
        assert!(
            event["source"]["kind"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "{name} source.kind"
        );
        assert!(
            event["deduplication"]["key"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "{name} deduplication.key"
        );
        assert!(
            event["invalid_example"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "{name} invalid_example"
        );

        let properties = event["properties"].as_array().expect("properties");
        assert!(!properties.is_empty(), "{name} properties");
        let example = &event["example"];
        assert_eq!(
            example["type"], "track",
            "{name} example is a track envelope"
        );
        assert_eq!(example["event"], name, "{name} example event name");
        assert!(
            example["messageId"].as_str().is_some_and(|s| !s.is_empty()),
            "{name} example messageId"
        );
        assert!(
            example["timestamp"]
                .as_str()
                .is_some_and(|s| s.contains('T')),
            "{name} example timestamp"
        );
        for prop in properties {
            let pname = prop["name"].as_str().expect("property name");
            let required = prop["required"]
                .as_bool()
                .expect("property required is bool");
            let value = &example["properties"][pname];
            if required {
                assert!(
                    !value.is_null(),
                    "{name} example must carry required {pname}"
                );
            }
            if !value.is_null() {
                let type_ok = match prop["type"].as_str() {
                    Some("string") => value.is_string(),
                    Some("integer") => value.as_i64().is_some(),
                    Some("number") => value.is_number(),
                    Some("boolean") => value.is_boolean(),
                    Some("object") => value.is_object(),
                    Some("array") => value.is_array(),
                    other => panic!("{name}.{pname} unknown type {other:?}"),
                };
                assert!(
                    type_ok,
                    "{name} example {pname}={value} must match declared type"
                );
            }
        }
    }
}

#[test]
fn financial_catalog_events_require_trusted_backend_source() {
    let catalog = catalog();
    let by_name = |n: &str| {
        catalog["events"]
            .as_array()
            .expect("events")
            .iter()
            .find(|e| e["name"] == n)
            .unwrap_or_else(|| panic!("{n} in catalog"))
            .clone()
    };
    let enforced = catalog["enforcement"]["source"]["events"]
        .as_array()
        .expect("source enforcement event list");
    for name in ["order_completed", "order_refunded"] {
        let event = by_name(name);
        assert_eq!(event["source"]["kind"], "trusted_backend", "{name} source");
        assert_eq!(event["trust"], "financial_backend_required", "{name} trust");
        assert!(
            enforced.iter().any(|v| v == name),
            "{name} must be in the opt-in source enforcement list"
        );
        assert_eq!(
            event["support_status"], "planned",
            "{name} enforcement is planned, not claimed as supported"
        );
        assert_eq!(
            event["example"]["properties"]["amount_minor"]
                .as_i64()
                .map(|v| v >= 0),
            Some(true)
        );
        let currency = event["example"]["properties"]["currency"]
            .as_str()
            .expect("currency");
        assert!(
            currency.len() == 3 && currency.chars().all(|c| c.is_ascii_uppercase()),
            "{name} currency {currency} must be ISO-4217 uppercase"
        );
    }
    for name in ["product_viewed", "checkout_started"] {
        assert_eq!(
            by_name(name)["support_status"],
            "supported",
            "{name} client-emittable today"
        );
    }
}

const V1_ENDPOINT_GROUPS: &[&str] = &[
    "ingest",
    "profiles",
    "segments",
    "journeys",
    "delivery",
    "privacy",
    "admin",
    "workflows",
    "connectors",
    "channels",
    "imports",
    "analytics",
    "search",
];

fn v1_endpoint<'a>(fixture: &'a Value, group: &str, method: &str, path: &str) -> &'a Value {
    fixture["v1_endpoint_groups"][group]["endpoints"]
        .as_array()
        .unwrap_or_else(|| panic!("group {group} endpoints"))
        .iter()
        .find(|ep| ep["method"] == method && ep["path"] == path)
        .unwrap_or_else(|| panic!("missing {group} {method} {path}"))
}

#[test]
fn v1_endpoint_groups_preserve_existing_sections_and_cover_every_operation() {
    let fixture = fixture();
    // Existing frozen sections keep their exact values.
    assert_eq!(
        fixture["scopes"],
        serde_json::json!([
            "ingest:write",
            "admin",
            "import:manage",
            "privacy:erase",
            "read"
        ])
    );
    assert_eq!(fixture["error_codes"].as_array().map(Vec::len), Some(30));
    assert_eq!(fixture["timestamps"]["iso_utc"], "2026-12-28T10:00:00Z");
    assert_eq!(fixture["receipts"]["partial"]["received"], 3);
    assert_eq!(fixture["receipts_v2"]["partial"]["receipt_version"], 2);

    let groups = fixture["v1_endpoint_groups"]
        .as_object()
        .expect("v1_endpoint_groups must be an object");
    let mut group_names: Vec<&str> = groups.keys().map(String::as_str).collect();
    group_names.sort_unstable();
    let mut expected_groups = V1_ENDPOINT_GROUPS.to_vec();
    expected_groups.sort_unstable();
    assert_eq!(group_names, expected_groups);

    let mut covered = std::collections::BTreeSet::new();
    let mut total = 0usize;
    for (name, group) in groups {
        assert_eq!(group["prefix"], "/v1", "{name} prefix");
        let endpoints = group["endpoints"]
            .as_array()
            .unwrap_or_else(|| panic!("{name} endpoints must be an array"));
        assert!(!endpoints.is_empty(), "{name} must list endpoints");
        for endpoint in endpoints {
            total += 1;
            let method = endpoint["method"]
                .as_str()
                .unwrap_or_else(|| panic!("{name} endpoint method"));
            let path = endpoint["path"]
                .as_str()
                .unwrap_or_else(|| panic!("{name} endpoint path"));
            assert!(path.starts_with('/'), "{name} {path} must start with /");
            assert!(
                !path.starts_with("/v1/"),
                "{name} {path} must be relative to the /v1 prefix"
            );
            let full = format!("/v1{path}");
            assert!(
                covered.insert((method.to_string(), full)),
                "{name} duplicates {method} {path}"
            );
        }
    }
    assert_eq!(total, 128, "all registered /v1 routes must be present");

    let spec: Value =
        serde_json::from_str(include_str!("../openapi.json")).expect("openapi.json must parse");
    let paths = spec["paths"].as_object().expect("paths object");
    let mut openapi_ops = 0usize;
    for (path, item) in paths {
        if !path.starts_with("/v1/") {
            continue;
        }
        for method in item.as_object().expect("path item").keys() {
            if !matches!(method.as_str(), "get" | "post" | "put" | "patch" | "delete") {
                continue;
            }
            openapi_ops += 1;
            let key = (method.to_ascii_uppercase(), path.clone());
            assert!(covered.contains(&key), "OpenAPI operation missing: {key:?}");
        }
    }
    assert_eq!(openapi_ops, 73);

    // Registered /v1 routes that are not described in openapi.json.
    for (method, path) in [
        ("DELETE", "/v1/channels/connections/{connection_id}"),
        ("DELETE", "/v1/channels/custom-providers/{provider_key}"),
        ("DELETE", "/v1/connectors/connections/{connection_id}"),
        ("DELETE", "/v1/connectors/flows/{flow_id}"),
        ("DELETE", "/v1/devices/{device_id}"),
        ("GET", "/v1/channels"),
        ("GET", "/v1/channels/connections/{connection_id}"),
        ("GET", "/v1/channels/custom-providers"),
        ("GET", "/v1/channels/custom-providers/{provider_key}"),
        (
            "GET",
            "/v1/channels/custom-providers/{provider_key}/validate",
        ),
        ("GET", "/v1/channels/oauth/callback"),
        ("GET", "/v1/channels/oauth/{provider_key}/start"),
        ("GET", "/v1/channels/{channel}/connections"),
        ("GET", "/v1/channels/{channel}/providers"),
        ("GET", "/v1/channels/{channel}/route"),
        ("GET", "/v1/connectors/catalog"),
        ("GET", "/v1/connectors/connections"),
        ("GET", "/v1/connectors/connections/{connection_id}"),
        ("GET", "/v1/connectors/deliveries"),
        ("GET", "/v1/connectors/deliveries/{delivery_id}"),
        ("GET", "/v1/connectors/flows"),
        ("GET", "/v1/connectors/flows/{flow_id}"),
        ("GET", "/v1/connectors/oauth/{provider}/start"),
        ("GET", "/v1/engagement/summary"),
        ("GET", "/v1/imports/presets"),
        ("GET", "/v1/search/events"),
        ("GET", "/v1/imports/{import_id}/report"),
        ("GET", "/v1/in-app/messages"),
        ("PATCH", "/v1/channels/connections/{connection_id}"),
        ("PATCH", "/v1/channels/custom-providers/{provider_key}"),
        ("PATCH", "/v1/connectors/connections/{connection_id}"),
        ("PATCH", "/v1/connectors/flows/{flow_id}"),
        ("POST", "/v1/channels/connections/{connection_id}/disable"),
        ("POST", "/v1/channels/connections/{connection_id}/enable"),
        ("POST", "/v1/channels/connections/{connection_id}/test"),
        ("POST", "/v1/channels/custom-providers"),
        ("POST", "/v1/channels/custom-providers/validate"),
        (
            "POST",
            "/v1/channels/custom-providers/{provider_key}/validate",
        ),
        ("POST", "/v1/channels/{channel}/connections"),
        ("POST", "/v1/connectors/connections"),
        ("POST", "/v1/connectors/connections/{connection_id}/test"),
        ("POST", "/v1/connectors/deliveries/replay-batch"),
        ("POST", "/v1/connectors/deliveries/{delivery_id}/replay"),
        ("POST", "/v1/connectors/flows"),
        ("POST", "/v1/connectors/flows/{flow_id}/sync"),
        ("POST", "/v1/connectors/flows/{flow_id}/test"),
        ("POST", "/v1/delivery-logs/discard"),
        ("POST", "/v1/devices"),
        ("POST", "/v1/devices/unregister"),
        ("POST", "/v1/engagement"),
        ("POST", "/v1/imports/preview"),
        ("POST", "/v1/in-app/messages/{message_id}/read"),
        (
            "POST",
            "/v1/profiles/by-external-id/{external_user_id}/consents",
        ),
        ("POST", "/v1/profiles/{user_id}/tags"),
        ("PUT", "/v1/channels/{channel}/route"),
    ] {
        assert!(
            covered.contains(&(method.to_string(), path.to_string())),
            "registered route missing: {method} {path}"
        );
    }
}

#[test]
fn v1_endpoint_entries_are_well_formed_and_keep_representative_wire_shapes() {
    let fixture = fixture();
    let frozen_codes: std::collections::BTreeSet<String> = fixture["error_codes"]
        .as_array()
        .expect("error_codes")
        .iter()
        .map(|code| code.as_str().expect("code").to_string())
        .collect();

    for (group, entry) in fixture["v1_endpoint_groups"]
        .as_object()
        .expect("v1_endpoint_groups")
    {
        for endpoint in entry["endpoints"].as_array().expect("endpoints") {
            let method = endpoint["method"].as_str().expect("method");
            assert!(
                matches!(method, "GET" | "POST" | "PUT" | "PATCH" | "DELETE"),
                "unknown method {method}"
            );
            assert!(endpoint["path"]
                .as_str()
                .is_some_and(|p| p.starts_with('/')));
            let status = endpoint["status"].as_u64().expect("status");
            assert!((200..=599).contains(&status), "invalid status {status}");
            assert!(
                endpoint["response"].is_object() || endpoint["response"].is_array(),
                "{group} {method} {} response must be JSON",
                endpoint["path"]
            );
            if let Some(errors) = endpoint.get("errors") {
                let errors = errors.as_array().expect("errors array");
                for error in errors {
                    let code = error["code"].as_str().expect("error code");
                    assert!(
                        frozen_codes.contains(code),
                        "{group} error code {code} must be in frozen error_codes"
                    );
                }
            }
        }
    }

    let identify = v1_endpoint(&fixture, "ingest", "POST", "/identify");
    assert_eq!(identify["status"], 202);
    for key in [
        "accepted",
        "duplicate",
        "quarantined",
        "event_id",
        "message_id",
        "user_id",
        "received_at",
    ] {
        assert!(identify["response"].get(key).is_some(), "identify.{key}");
    }
    let batch = v1_endpoint(&fixture, "ingest", "POST", "/batch");
    assert_eq!(batch["status"], 202);
    for key in [
        "request_id",
        "received",
        "accepted",
        "duplicates",
        "rejected",
        "errors",
    ] {
        assert!(batch["response"].get(key).is_some(), "batch.{key}");
    }

    let profile = v1_endpoint(&fixture, "profiles", "GET", "/profiles/{user_id}");
    assert_eq!(profile["status"], 200);
    for key in [
        "user_id",
        "anonymous_id",
        "identifiers",
        "attributes",
        "status",
        "suppressed",
        "suppression_reasons",
    ] {
        assert!(profile["response"].get(key).is_some(), "profile.{key}");
    }

    let segment = v1_endpoint(&fixture, "segments", "POST", "/segments");
    assert_eq!(segment["status"], 201);
    for key in [
        "segment_id",
        "name",
        "kind",
        "rule_version",
        "mode",
        "status",
    ] {
        assert!(segment["response"].get(key).is_some(), "segment.{key}");
    }

    let journey = v1_endpoint(&fixture, "journeys", "POST", "/journeys");
    assert_eq!(journey["status"], 201);
    for key in ["journey_id", "name", "status", "version", "nodes", "edges"] {
        assert!(journey["response"].get(key).is_some(), "journey.{key}");
    }

    let template = v1_endpoint(&fixture, "delivery", "POST", "/templates");
    assert_eq!(template["status"], 201);
    for key in [
        "template_id",
        "name",
        "channel",
        "version",
        "status",
        "body",
    ] {
        assert!(template["response"].get(key).is_some(), "template.{key}");
    }

    let erasure = v1_endpoint(&fixture, "privacy", "GET", "/privacy/erasure/{request_id}");
    assert_eq!(erasure["status"], 200);
    for key in ["request_id", "user_id", "status", "canary_result", "steps"] {
        assert!(erasure["response"].get(key).is_some(), "erasure.{key}");
    }

    let usage = v1_endpoint(&fixture, "admin", "GET", "/usage");
    assert_eq!(usage["status"], 200);
    for key in ["counters", "profiles_total", "events_total"] {
        assert!(usage["response"].get(key).is_some(), "usage.{key}");
    }

    let device = v1_endpoint(&fixture, "workflows", "POST", "/devices");
    assert_eq!(device["status"], 201);
    for key in [
        "device_id",
        "user_id",
        "platform",
        "provider",
        "status",
        "token_prefix",
        "token_redacted",
    ] {
        assert!(device["response"].get(key).is_some(), "device.{key}");
    }

    let catalog = v1_endpoint(&fixture, "connectors", "GET", "/connectors/catalog");
    assert_eq!(catalog["status"], 200);
    assert!(catalog["response"]["data"].is_array());
    assert!(catalog["response"]["env"].is_object());

    let channels = v1_endpoint(&fixture, "channels", "GET", "/channels");
    assert_eq!(channels["status"], 200);
    assert!(channels["response"]["data"].is_array());
    assert!(channels["response"]["summary"].is_object());

    let import = v1_endpoint(&fixture, "imports", "POST", "/imports");
    assert_eq!(import["status"], 201);
    for key in [
        "import_id",
        "state",
        "rows_read",
        "events_ingested",
        "percent_complete",
        "error_summary",
    ] {
        assert!(import["response"].get(key).is_some(), "import.{key}");
    }

    let analytics = v1_endpoint(&fixture, "analytics", "GET", "/analytics/event-volume");
    assert_eq!(analytics["status"], 200);
    for key in ["start", "end", "hours", "buckets"] {
        assert!(analytics["response"].get(key).is_some(), "analytics.{key}");
    }
    let query = v1_endpoint(&fixture, "analytics", "POST", "/analytics/query");
    assert_eq!(query["status"], 200);
    for key in ["columns", "rows", "row_count", "meta"] {
        assert!(query["response"].get(key).is_some(), "analytics.query.{key}");
    }
}

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_contracts::{codes, ProblemDetails, Role, Scope};
use serde_json::Value;

const FIXTURE: &str = include_str!("../fixtures/wire.json");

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

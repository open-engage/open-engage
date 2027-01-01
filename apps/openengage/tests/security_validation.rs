//! SEC-001 security validation guard: authz matrix coverage, OAuth state
//! verification, PII/redaction marker scan and limit/abuse fixture integrity.

use std::collections::BTreeSet;

use serde_json::Value;

const FIXTURE: &str = include_str!("fixtures/security_validation.json");

fn fixture() -> Value {
    serde_json::from_str(FIXTURE).expect("security fixture valid json")
}

#[test]
fn authz_matrix_covers_all_compat_capabilities_and_roles() {
    let value = fixture();
    let matrix = value["authz_matrix"].as_array().expect("matrix");
    let mut capabilities = BTreeSet::new();
    for entry in matrix {
        let capability = entry["capability"].as_str().expect("capability");
        capabilities.insert(capability.to_string());
        assert!(!entry["path"].as_str().unwrap_or("").is_empty());
        let scope = entry["required_scope"].as_str().expect("scope");
        assert!(matches!(scope, "read" | "write" | "admin"));
        assert_eq!(entry["anonymous_status"].as_u64(), Some(401));
        let read_status = entry["read_only_status"].as_u64().expect("read status");
        if scope == "read" {
            assert_eq!(read_status, 200);
        } else {
            assert_eq!(read_status, 403, "{capability} must deny read-only actor");
        }
        assert_eq!(entry["wrong_scope_status"].as_u64(), Some(403));
    }
    for capability in open_engage_app_marker::CAPABILITIES {
        assert!(
            capabilities.contains(capability.as_str()),
            "authz matrix missing capability {}",
            capability.as_str()
        );
    }
}

// Keep the test decoupled from app internals: mirror capability vocabulary.
mod open_engage_app_marker {
    pub struct Cap(&'static str);
    impl Cap {
        pub fn as_str(&self) -> &'static str {
            self.0
        }
    }
    pub const CAPABILITIES: [Cap; 13] = [
        Cap("ingest"),
        Cap("profiles"),
        Cap("segments"),
        Cap("journeys"),
        Cap("delivery"),
        Cap("connectors"),
        Cap("privacy"),
        Cap("imports"),
        Cap("analytics"),
        Cap("search"),
        Cap("workflows"),
        Cap("channels"),
        Cap("admin"),
    ];
}

#[test]
fn oauth_state_single_use_and_redirect_checks_cover_required_cases() {
    let value = fixture();
    let cases: BTreeSet<String> = value["oauth_checks"]
        .as_array()
        .expect("oauth checks")
        .iter()
        .map(|case| case["case"].as_str().unwrap().to_string())
        .collect();
    for required in [
        "missing_state",
        "tampered_signature",
        "expired_state",
        "reused_state_second_callback",
        "redirect_base_mismatch",
        "valid_state_first_callback",
    ] {
        assert!(cases.contains(required), "missing oauth case {required}");
    }
    // State token signature/expiry verification is unit-tested by connectors
    // oauth tests; handler single-use consumption is covered by storage
    // consume_oauth_state_once insert-once semantics.
    let connector_oauth =
        std::fs::read_to_string("../../crates/connectors/src/channels/oauth.rs").expect("oauth");
    assert!(connector_oauth.contains("OAUTH_STATE_TTL_SECS"));
    assert!(connector_oauth.contains("verify_oauth_state"));
    let handler = std::fs::read_to_string(
        "../../apps/openengage/src/http/handlers/channels/oauth.rs",
    )
    .expect("channels oauth handler");
    assert!(handler.contains("consume_oauth_state_once"));
    assert!(handler.contains("OPENENGAGE_PUBLIC_URL"));
}

#[test]
fn pii_redaction_and_limit_cases_are_declared_without_real_secrets() {
    let value = fixture();
    let markers: Vec<String> = value["pii_markers"]
        .as_array()
        .expect("markers")
        .iter()
        .map(|m| m.as_str().unwrap().to_string())
        .collect();
    assert!(markers.iter().any(|m| m.contains("pii-marker")));
    // Redaction helpers must remove synthetic email/token markers.
    let redacted = open_engage_storage::redaction::redact_text(
        "contact pii-marker@example.test token=pii-marker-token-sk-test",
    );
    for marker in &markers {
        assert!(
            !redacted.contains(marker),
            "redaction leaked marker {marker}: {redacted}"
        );
    }
    let limits = value["limit_cases"].as_array().expect("limits");
    let statuses: BTreeSet<u64> = limits
        .iter()
        .map(|case| case["expected_status"].as_u64().unwrap())
        .collect();
    for required in [413u64, 429, 504] {
        assert!(statuses.contains(&required), "missing limit status {required}");
    }
    let findings = value["findings"].as_array().expect("findings");
    for finding in findings {
        assert!(matches!(
            finding["severity"].as_str(),
            Some("critical" | "high" | "medium" | "low")
        ));
        assert!(!finding["owner"].as_str().unwrap_or("").is_empty());
    }
}

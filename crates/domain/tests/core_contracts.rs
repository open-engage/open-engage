//! RED tests for CORE-001 canonical event and rule contracts.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chrono::{TimeZone, Utc};
use open_engage_domain::{
    canonicalize, content_hash, AttributeOp, AttributePath, CanonicalJson, ConsentChannel,
    ConsentPurpose, ConsentStatus, CustomerId, EventDraft, EventEnvelope, EventId, EventSource,
    EventType, FilterOp, IngestSeq, MessageId, ProducerSubject, PropertyFilter, RollingWindow,
    RuleAst, SchemaVersion, ServerFields, SubjectRef,
};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

fn object(entries: &[(&str, Value)]) -> Value {
    let mut map = Map::new();
    for (key, value) in entries {
        map.insert((*key).to_string(), value.clone());
    }
    Value::Object(map)
}

fn sample_envelope() -> EventEnvelope {
    let properties = canonicalize(&object(&[
        ("z", Value::String("last".into())),
        ("a", Value::String("first".into())),
        (
            "nested",
            object(&[("β", Value::from(1)), ("α", Value::from(2))]),
        ),
        ("unicode", Value::String("İstanbul 🚀".into())),
    ]))
    .expect("canonical properties");
    EventEnvelope {
        event_id: EventId::new_v7(),
        occurred_at: Utc
            .with_ymd_and_hms(2026, 12, 31, 10, 0, 0)
            .single()
            .expect("timestamp"),
        received_at: Utc
            .with_ymd_and_hms(2026, 12, 31, 10, 0, 1)
            .single()
            .expect("timestamp"),
        event_type: EventType::try_new("order_completed").expect("event type"),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new("usr_1").expect("customer id")),
            external_id: Some("ext-1".into()),
            anonymous_id: Some("anon-1".into()),
        },
        message_id: Some(MessageId::try_new("msg-1").expect("message id")),
        schema_version: 0,
        format_version: 1,
        properties,
        source: EventSource::Http,
        ingest_seq: Some(IngestSeq(42)),
    }
}

#[test]
fn canonical_json_sorts_keys_and_normalizes_numbers_and_escapes() {
    let value = serde_json::json!({
        "z": 1.0,
        "a": -0.0,
        "esc": "line\n\"quote\"\\slash/\u{0001}",
        "unicode": "é🚀",
        "arr": [1, 2.5, false, null]
    });
    let canonical = canonicalize(&value).expect("canonicalize");
    assert_eq!(
        canonical.as_str(),
        r#"{"a":0,"arr":[1,2.5,false,null],"esc":"line\n\"quote\"\\slash/\u0001","unicode":"é🚀","z":1}"#
    );
    assert_eq!(canonical.as_bytes(), canonical.as_str().as_bytes());
}

#[test]
fn canonical_json_is_order_independent() {
    let a = object(&[
        ("b", object(&[("y", Value::from(2)), ("x", Value::from(1))])),
        ("a", Value::from(true)),
    ]);
    let b = object(&[
        ("a", Value::from(true)),
        ("b", object(&[("x", Value::from(1)), ("y", Value::from(2))])),
    ]);
    assert_eq!(
        canonicalize(&a).expect("a").as_bytes(),
        canonicalize(&b).expect("b").as_bytes()
    );
}

#[test]
fn canonical_json_rejects_duplicate_keys_on_decode() {
    let err = CanonicalJson::parse_json(r#"{"a":1,"a":2}"#).expect_err("duplicate key must fail");
    assert!(err.to_string().contains("duplicate key"), "{err}");
}

#[test]
fn properties_bounds_are_enforced() {
    assert!(CanonicalJson::from_properties(&Value::Array(vec![])).is_err());

    let mut deep = Value::from(1);
    for _ in 0..10 {
        deep = object(&[("n", deep)]);
    }
    assert!(CanonicalJson::from_properties(&deep).is_err());
    assert!(CanonicalJson::from_properties(&object(&[(
        "a",
        Value::Array((0..1001).map(Value::from).collect())
    )]))
    .is_err());
    assert!(
        CanonicalJson::from_properties(&object(&[(&"k".repeat(129), Value::from(1))])).is_err()
    );
    let oversized = object(&[("blob", Value::String("x".repeat(33_000)))]);
    assert!(CanonicalJson::from_properties(&oversized).is_err());
}

#[test]
fn content_hash_is_stable_and_versioned() {
    let mut env = sample_envelope();
    let expected: [u8; 32] =
        Sha256::digest([b"v1|".as_slice(), env.properties.as_bytes()].concat()).into();
    assert_eq!(content_hash(&env), expected);

    let mut reordered = env.properties.clone();
    reordered = canonicalize(
        &serde_json::from_str::<Value>(reordered.as_str()).expect("parse canonical json"),
    )
    .expect("recanonicalize");
    env.properties = reordered;
    assert_eq!(content_hash(&env), expected);
}

#[test]
fn envelope_round_trips_and_preserves_properties() -> Result<(), serde_json::Error> {
    let env = sample_envelope();
    let json = serde_json::to_value(&env)?;
    let decoded: EventEnvelope = serde_json::from_value(json)?;
    assert_eq!(decoded, env);
    assert_eq!(decoded.format_version, 1);
    assert_eq!(decoded.schema_version, 0);
    assert_eq!(
        decoded.properties.as_str(),
        r#"{"a":"first","nested":{"α":2,"β":1},"unicode":"İstanbul 🚀","z":"last"}"#
    );
    Ok(())
}

#[test]
fn producer_payload_cannot_inject_server_owned_fields() {
    let base = serde_json::json!({
        "event_id": null,
        "occurred_at": "2026-12-31T10:00:00Z",
        "event_type": "order_completed",
        "subject": { "external_id": "ext-1", "anonymous_id": "anon-1" },
        "message_id": "msg-1",
        "schema_version": 0,
        "properties": { "total": 10 },
        "source": "sdk"
    });
    let draft: EventDraft = serde_json::from_value(base.clone()).expect("valid draft");
    let server = ServerFields {
        received_at: Utc
            .with_ymd_and_hms(2026, 12, 31, 10, 0, 1)
            .single()
            .expect("timestamp"),
        ingest_seq: Some(IngestSeq(7)),
        customer_id: Some(CustomerId::try_new("usr_1").expect("customer id")),
    };
    let envelope = draft.accept(server);
    assert_eq!(
        envelope.received_at,
        Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, 1)
            .single()
            .expect("timestamp")
    );
    assert_eq!(envelope.ingest_seq, Some(IngestSeq(7)));
    assert_eq!(
        envelope
            .subject
            .customer_id
            .as_ref()
            .map(CustomerId::as_str),
        Some("usr_1")
    );

    for (field, value) in [
        ("received_at", serde_json::json!("2020-01-01T00:00:00Z")),
        ("ingest_seq", serde_json::json!(999)),
        ("tenant_id", serde_json::json!("org-evil")),
        ("tenantId", serde_json::json!("org-evil")),
        ("organization_id", serde_json::json!("org-evil")),
        ("dedupe_disposition", serde_json::json!("inserted")),
        ("quarantine_state", serde_json::json!("clean")),
    ] {
        let mut payload = base.clone();
        payload
            .as_object_mut()
            .expect("payload object")
            .insert(field.to_string(), value);
        assert!(
            serde_json::from_value::<EventDraft>(payload).is_err(),
            "producer payload must reject server-owned field {field}"
        );
    }

    let mut with_customer = base.clone();
    with_customer["subject"]["customer_id"] = serde_json::json!("usr_evil");
    assert!(serde_json::from_value::<EventDraft>(with_customer).is_err());
}

#[test]
fn rule_ast_round_trips_existing_json_shapes() {
    let attribute = serde_json::json!({
        "type": "attribute", "attribute": "profile.country", "op": "in", "value": ["TR", "US"]
    });
    let event = serde_json::json!({
        "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 2,
        "filters": [
            {"property": "currency", "op": "eq", "value": "USD"},
            {"property": "total", "op": "gte", "value": 100}
        ]
    });
    let consent = serde_json::json!({
        "type": "consent", "channel": "email", "purpose": "marketing", "status": "granted"
    });
    let rule_value = serde_json::json!({
        "type": "and",
        "children": [
            attribute,
            {"type": "or", "children": [
                event,
                {"type": "not", "child": consent}
            ]}
        ]
    });

    let parsed: RuleAst = serde_json::from_value(rule_value.clone()).expect("parse rule AST");
    let round_tripped = serde_json::to_value(&parsed).expect("serialize rule AST");
    assert_eq!(round_tripped, rule_value);

    let RuleAst::And { children } = parsed else {
        unreachable!("root is and");
    };
    assert!(matches!(children[0], RuleAst::Attribute { .. }));
    assert!(matches!(children[1], RuleAst::Or { .. }));

    // Explicit constructors keep the public type usable without JSON.
    let leaf = RuleAst::Event {
        event: EventType::try_new("page_viewed").expect("event type"),
        window: RollingWindow::try_new("P7D").expect("window"),
        op: open_engage_domain::EventCountOp::Gte,
        count: 1,
        filters: Some(vec![PropertyFilter {
            property: AttributePath::try_new("country").expect("path"),
            op: FilterOp::Eq,
            value: Value::String("TR".into()),
        }]),
    };
    let rebuilt = RuleAst::Not {
        child: Box::new(RuleAst::And {
            children: vec![
                leaf,
                RuleAst::Attribute {
                    attribute: AttributePath::try_new("country").expect("path"),
                    op: AttributeOp::Exists,
                    value: Value::Bool(true),
                },
                RuleAst::Consent {
                    channel: ConsentChannel::Email,
                    purpose: ConsentPurpose::try_new("marketing").expect("purpose"),
                    status: ConsentStatus::Granted,
                },
            ],
        }),
    };
    let json = serde_json::to_value(&rebuilt).expect("serialize built rule");
    let back: RuleAst = serde_json::from_value(json).expect("deserialize built rule");
    assert_eq!(back, rebuilt);
}

#[test]
fn canonical_json_serialization_preserves_canonical_numbers() {
    let canonical = canonicalize(&serde_json::json!({"x": 1e20})).expect("canonicalize");
    assert_eq!(canonical.as_str(), r#"{"x":100000000000000000000}"#);
    assert_eq!(
        serde_json::to_string(&canonical).expect("serialize"),
        r#"{"x":100000000000000000000}"#
    );
    let envelope = sample_envelope();
    let envelope_json = serde_json::to_string(&envelope).expect("serialize envelope");
    assert!(envelope_json.contains(r#""properties":{"a":"first""#));
}

#[test]
fn canonical_json_direct_decode_enforces_property_bounds() {
    assert!(CanonicalJson::parse_json("[]").is_err());
    assert!(serde_json::from_str::<CanonicalJson>("[]").is_err());
    let oversized = format!(r#"{{"blob":"{}"}}"#, "x".repeat(33_000));
    assert!(serde_json::from_str::<CanonicalJson>(&oversized).is_err());
}

#[test]
fn envelope_decode_rejects_unknown_format_version() {
    let mut value = serde_json::to_value(sample_envelope()).expect("envelope value");
    value["format_version"] = serde_json::json!(2);
    let err = serde_json::from_value::<EventEnvelope>(value)
        .expect_err("unknown envelope format version must fail");
    assert!(
        err.to_string().contains("unsupported format version"),
        "{err}"
    );
}

#[test]
fn rule_ast_rejects_shapes_the_engine_rejects() {
    let consent = serde_json::json!({
        "type": "consent", "channel": "email", "purpose": "marketing", "status": "granted"
    });
    let attribute = serde_json::json!({
        "type": "attribute", "attribute": "country", "op": "eq", "value": "TR"
    });
    let event = serde_json::json!({
        "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 2
    });

    let invalid = vec![
        serde_json::json!({"type": "and", "children": []}),
        serde_json::json!({"type": "or", "children": [consent.clone()], "extra": 1}),
        serde_json::json!({"type": "attribute", "attribute": "country", "op": "eq", "value": "TR", "extra": 1}),
        serde_json::json!({"type": "event", "event": "e", "window": "P1D", "op": "gte", "count": 1_000_001}),
        serde_json::json!({"type": "event", "event": "e", "window": "P1D", "op": "gte", "count": 1, "filters": []}),
        serde_json::json!({"type": "event", "event": "e", "window": "P1D", "op": "gte", "count": 1, "filters": null}),
        serde_json::json!({"type": "event", "event": "e", "window": "P1D", "op": "gte", "count": 1, "filters": [{"property": "a", "op": "eq", "value": null}]}),
        serde_json::json!({"type": "event", "event": "e", "window": "P1D", "op": "gte", "count": 1, "filters": [
            {"property": "a", "op": "eq", "value": "1"},
            {"property": "a", "op": "eq", "value": "2"},
            {"property": "a", "op": "eq", "value": "3"},
            {"property": "a", "op": "eq", "value": "4"},
            {"property": "a", "op": "eq", "value": "5"},
            {"property": "a", "op": "eq", "value": "6"}
        ]}),
        serde_json::json!({"type": "attribute", "attribute": "country", "op": "in", "value": (0..101).map(|i| serde_json::json!(i)).collect::<Vec<_>>()}),
        serde_json::json!({"type": "attribute", "attribute": "country", "op": "gt", "value": "not-a-number"}),
        {
            let mut deep = consent.clone();
            for _ in 0..9 {
                deep = serde_json::json!({"type": "not", "child": deep});
            }
            deep
        },
    ];
    for value in invalid {
        assert!(
            serde_json::from_value::<RuleAst>(value.clone()).is_err(),
            "invalid rule must be rejected: {value}"
        );
    }

    let valid_unknown_fields_free = serde_json::json!({
        "type": "and",
        "children": [
            attribute,
            event,
            consent
        ]
    });
    assert!(serde_json::from_value::<RuleAst>(valid_unknown_fields_free).is_ok());
}

#[test]
fn schema_version_contract_is_u16_compatible() {
    let v: SchemaVersion = 2;
    assert_eq!(v, 2);
    let subject = ProducerSubject {
        external_id: Some("ext".into()),
        anonymous_id: None,
    };
    assert_eq!(subject.external_id.as_deref(), Some("ext"));
}

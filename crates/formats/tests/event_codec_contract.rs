//! RED tests for FMT-001 canonical event encoding.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chrono::{DateTime, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, content_hash, CanonicalJson, CustomerId, EventEnvelope, EventId, EventSource,
    EventType, IngestSeq, MessageId, SubjectRef,
};
use open_engage_formats::{
    CodecError, EventCodec, EventCodecV1, EventFormatVersion, EVENT_V1_HEADER_LEN, EVENT_V1_MAGIC,
    MAX_ENCODED_EVENT_BYTES,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

fn ts(sec: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, sec)
        .single()
        .unwrap()
}

fn properties(entries: &[(&str, Value)]) -> CanonicalJson {
    let mut map = Map::new();
    for (key, value) in entries {
        map.insert((*key).to_string(), value.clone());
    }
    canonicalize(&Value::Object(map)).unwrap()
}

fn sample_envelope() -> EventEnvelope {
    EventEnvelope {
        event_id: EventId::try_new("019b7f4e-2f3a-7c8b-9a10-112233445566").unwrap(),
        occurred_at: ts(0),
        received_at: ts(1),
        event_type: EventType::try_new("order_completed").unwrap(),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new("cust-1").unwrap()),
            external_id: Some("ext-1".into()),
            anonymous_id: Some("anon-1".into()),
        },
        message_id: Some(MessageId::try_new("msg-1").unwrap()),
        schema_version: 2,
        format_version: 1,
        properties: properties(&[
            ("a", Value::String("first".into())),
            ("nested", json!({"β": 1, "α": 2})),
            ("unicode", Value::String("İstanbul 🚀".into())),
        ]),
        source: EventSource::Http,
        ingest_seq: Some(IngestSeq(7)),
    }
}

fn payload_bytes(env: &EventEnvelope) -> Vec<u8> {
    serde_json::to_vec(env).unwrap()
}

fn craft(version: u16, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(EVENT_V1_HEADER_LEN + payload.len());
    out.extend_from_slice(&EVENT_V1_MAGIC);
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&Sha256::digest(payload));
    out.extend_from_slice(payload);
    out
}

fn payload_with_raw_properties(env: &EventEnvelope, raw_properties: &str) -> String {
    let original = serde_json::to_string(env).unwrap();
    let needle = format!("\"properties\":{}", env.properties.as_str());
    assert!(original.contains(&needle), "payload shape: {original}");
    original.replacen(&needle, &format!("\"properties\":{raw_properties}"), 1)
}

fn envelope_json_with_extra_field(env: &EventEnvelope, extra: &str) -> String {
    let payload = serde_json::to_string(env).unwrap();
    format!("{},\"{extra}\"}}", payload.strip_suffix('}').unwrap())
}

fn assert_invalid_code<T: std::fmt::Debug>(result: Result<T, CodecError>, expected: &str) {
    match result {
        Err(CodecError::InvalidEnvelope { code, .. }) => assert_eq!(code, expected),
        other => panic!("expected InvalidEnvelope code {expected}, got {other:?}"),
    }
}

#[test]
fn v1_round_trips_and_preserves_canonical_properties_bytes() {
    let codec = EventCodecV1;
    let env = sample_envelope();
    let encoded = codec.encode(&env).unwrap();
    assert_eq!(encoded.format_version(), EventFormatVersion::V1);
    assert!(encoded.as_bytes().len() <= MAX_ENCODED_EVENT_BYTES);
    assert!(encoded
        .as_bytes()
        .windows(env.properties.as_bytes().len())
        .any(|window| window == env.properties.as_bytes()));

    let decoded = codec.decode(encoded.as_bytes()).unwrap();
    assert_eq!(decoded, env);
    assert_eq!(decoded.properties.as_bytes(), env.properties.as_bytes());
    assert_eq!(
        codec.encode(&decoded).unwrap().as_bytes(),
        encoded.as_bytes()
    );
    assert_eq!(content_hash(&decoded), content_hash(&env));
}

#[test]
fn format_version_dispatch_rejects_unknown_versions() {
    assert_eq!(
        EventFormatVersion::from_wire(1).unwrap(),
        EventFormatVersion::V1
    );
    assert_eq!(EventFormatVersion::V1.as_u16(), 1);
    assert_eq!(EventFormatVersion::CURRENT, EventFormatVersion::V1);
    assert_eq!(
        EventFormatVersion::from_wire(2),
        Err(CodecError::UnsupportedFormatVersion { found: 2 })
    );
    assert_eq!(
        EventFormatVersion::from_wire(0),
        Err(CodecError::UnsupportedFormatVersion { found: 0 })
    );

    let codec = EventCodecV1;
    let env = sample_envelope();
    let encoded = codec.encode(&env).unwrap();

    let mut future_header = encoded.as_bytes().to_vec();
    future_header[4..6].copy_from_slice(&2u16.to_be_bytes());
    assert_eq!(
        codec.decode(&future_header),
        Err(CodecError::UnsupportedFormatVersion { found: 2 })
    );

    let payload = payload_bytes(&env);
    let future_payload = String::from_utf8(payload.clone()).unwrap().replacen(
        "\"format_version\":1",
        "\"format_version\":2",
        1,
    );
    assert_eq!(
        codec.decode(&craft(1, future_payload.as_bytes())),
        Err(CodecError::UnsupportedFormatVersion { found: 2 })
    );

    let mut unsupported_env = env;
    unsupported_env.format_version = 2;
    assert_eq!(
        codec.encode(&unsupported_env),
        Err(CodecError::UnsupportedFormatVersion { found: 2 })
    );
}

#[test]
fn checksum_and_corruption_failures_are_loud() {
    let codec = EventCodecV1;
    let env = sample_envelope();
    let encoded = codec.encode(&env).unwrap();
    let bytes = encoded.as_bytes();

    let mut bad_payload = bytes.to_vec();
    let last = bad_payload.len() - 2;
    bad_payload[last] ^= 0x01;
    assert_eq!(
        codec.decode(&bad_payload),
        Err(CodecError::ChecksumMismatch)
    );

    let mut bad_checksum = bytes.to_vec();
    bad_checksum[10] ^= 0xff;
    assert_eq!(
        codec.decode(&bad_checksum),
        Err(CodecError::ChecksumMismatch)
    );

    assert!(matches!(
        codec.decode(&[]),
        Err(CodecError::CorruptEncoding(_))
    ));
    assert!(matches!(
        codec.decode(&bytes[..EVENT_V1_HEADER_LEN - 1]),
        Err(CodecError::CorruptEncoding(_))
    ));

    let mut bad_magic = bytes.to_vec();
    bad_magic[0] = b'X';
    assert!(matches!(
        codec.decode(&bad_magic),
        Err(CodecError::CorruptEncoding(_))
    ));

    let payload = payload_bytes(&env);
    let mut truncated = craft(1, &payload);
    truncated.pop();
    assert!(matches!(
        codec.decode(&truncated),
        Err(CodecError::CorruptEncoding(_))
    ));

    let mut trailing = craft(1, &payload);
    trailing.push(0);
    assert!(matches!(
        codec.decode(&trailing),
        Err(CodecError::CorruptEncoding(_))
    ));

    let mut huge = bytes.to_vec();
    huge[6..10].copy_from_slice(&(u32::MAX).to_be_bytes());
    assert!(matches!(
        codec.decode(&huge),
        Err(CodecError::TooLarge { .. }) | Err(CodecError::CorruptEncoding(_))
    ));

    assert_invalid_code(
        codec.decode(&craft(1, &[0xff, 0xfe, 0xfd])),
        "validation_failed",
    );
}

#[test]
fn decode_rejects_duplicate_keys_and_non_canonical_payloads() {
    let codec = EventCodecV1;
    let env = sample_envelope();

    let duplicate_property = payload_with_raw_properties(&env, r#"{"a":1,"a":2}"#);
    assert_invalid_code(
        codec.decode(&craft(1, duplicate_property.as_bytes())),
        "duplicate_key",
    );

    let duplicate_top_level = format!(
        "{},\"event_type\":\"other\"}}",
        serde_json::to_string(&env)
            .unwrap()
            .strip_suffix('}')
            .unwrap()
    );
    assert_invalid_code(
        codec.decode(&craft(1, duplicate_top_level.as_bytes())),
        "duplicate_key",
    );

    let whitespace = serde_json::to_string(&env).unwrap().replacen('{', "{ ", 1);
    assert_invalid_code(
        codec.decode(&craft(1, whitespace.as_bytes())),
        "validation_failed",
    );

    let unsorted = payload_with_raw_properties(&env, r#"{"b":1,"a":2}"#);
    assert_invalid_code(
        codec.decode(&craft(1, unsorted.as_bytes())),
        "validation_failed",
    );

    let non_numeric = payload_with_raw_properties(&env, r#"{"a":1e20}"#);
    assert_invalid_code(
        codec.decode(&craft(1, non_numeric.as_bytes())),
        "validation_failed",
    );
}

#[test]
fn decode_and_encode_enforce_property_and_record_bounds() {
    let codec = EventCodecV1;
    let env = sample_envelope();

    let oversized = format!(r#"{{"blob":"{}"}}"#, "x".repeat(33_000));
    let payload = payload_with_raw_properties(&env, &oversized);
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "payload_too_large",
    );

    let mut nested = json!("leaf");
    for _ in 0..9 {
        nested = json!({"n": nested});
    }
    let payload = payload_with_raw_properties(&env, &serde_json::to_string(&nested).unwrap());
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "validation_failed",
    );

    let long_key = format!(r#"{{"{}":1}}"#, "k".repeat(129));
    let payload = payload_with_raw_properties(&env, &long_key);
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "validation_failed",
    );

    let long_array = serde_json::to_string(&json!({"arr": vec![0u8; 1001]})).unwrap();
    let payload = payload_with_raw_properties(&env, &long_array);
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "validation_failed",
    );

    let mut big = env.clone();
    big.subject.external_id = Some("x".repeat(70_000));
    assert_eq!(
        codec.encode(&big),
        Err(CodecError::TooLarge {
            max: MAX_ENCODED_EVENT_BYTES
        })
    );

    let oversized_payload = vec![b' '; MAX_ENCODED_EVENT_BYTES + 1];
    assert_eq!(
        codec.decode(&oversized_payload),
        Err(CodecError::TooLarge {
            max: MAX_ENCODED_EVENT_BYTES
        })
    );
}

#[test]
fn encode_enforces_property_bounds_before_emitting_bytes() {
    let codec = EventCodecV1;
    let oversized = canonicalize(&json!({"blob": "x".repeat(33_000)})).unwrap();
    let mut nested = json!("leaf");
    for _ in 0..9 {
        nested = json!({"n": nested});
    }
    let too_deep = canonicalize(&nested).unwrap();
    let mut long_key_map = Map::new();
    long_key_map.insert("k".repeat(129), json!(1));
    let long_key = canonicalize(&Value::Object(long_key_map)).unwrap();
    let long_array = canonicalize(&json!({"arr": vec![0u8; 1001]})).unwrap();

    assert_invalid_code(
        codec.encode(&EventEnvelope {
            properties: oversized,
            ..sample_envelope()
        }),
        "payload_too_large",
    );
    for properties in [too_deep, long_key, long_array] {
        assert_invalid_code(
            codec.encode(&EventEnvelope {
                properties,
                ..sample_envelope()
            }),
            "validation_failed",
        );
    }
}

#[test]
fn decode_enforces_envelope_fields_and_server_owned_tenant_safety() {
    let codec = EventCodecV1;
    let env = sample_envelope();
    let canonical = serde_json::to_string(&env).unwrap();

    let missing_received = format!(
        "\"received_at\":{},",
        serde_json::to_string(&env.received_at).unwrap()
    );
    assert!(canonical.contains(&missing_received));
    let payload = canonical.replacen(&missing_received, "", 1);
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "validation_failed",
    );

    let occurred = format!(
        "\"occurred_at\":{}",
        serde_json::to_string(&env.occurred_at).unwrap()
    );
    let payload = canonical.replacen(&occurred, "\"occurred_at\":\"not-a-timestamp\"", 1);
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "invalid_timestamp",
    );

    let event_id = format!(
        "\"event_id\":{}",
        serde_json::to_string(&env.event_id).unwrap()
    );
    let payload = canonical.replacen(&event_id, "\"event_id\":\"not-a-uuid\"", 1);
    assert_invalid_code(
        codec.decode(&craft(1, payload.as_bytes())),
        "validation_failed",
    );

    let missing_version = canonical.replacen("\"format_version\":1,", "", 1);
    assert_invalid_code(
        codec.decode(&craft(1, missing_version.as_bytes())),
        "validation_failed",
    );

    for field in [
        "tenant_id",
        "tenantId",
        "organization_id",
        "dedupe_disposition",
        "quarantine_state",
    ] {
        let payload = envelope_json_with_extra_field(&env, &format!("{field}:\"evil\""));
        assert_invalid_code(
            codec.decode(&craft(1, payload.as_bytes())),
            "validation_failed",
        );
    }

    let mut without_optional = env;
    without_optional.message_id = None;
    without_optional.ingest_seq = None;
    let encoded = codec.encode(&without_optional).unwrap();
    assert_eq!(codec.decode(encoded.as_bytes()).unwrap(), without_optional);
}

#[test]
fn unicode_numbers_and_unknown_properties_round_trip() {
    let codec = EventCodecV1;
    let env = EventEnvelope {
        event_type: EventType::try_new("support_ticket_updated").unwrap(),
        message_id: None,
        subject: SubjectRef {
            customer_id: None,
            external_id: None,
            anonymous_id: Some("anon-✓-🚀".into()),
        },
        properties: properties(&[
            ("big_integral", json!(1e20)),
            ("big_int", Value::from(9_007_199_254_740_993u64)),
            ("u64_max", Value::from(u64::MAX)),
            ("i64_min", Value::from(i64::MIN)),
            ("tiny", json!(1e-7)),
            ("negative", json!(-2.25)),
            ("zero", json!(-0.0)),
            (
                "esc",
                Value::String("line\n\"quote\"\\slash/\u{0001}".into()),
            ),
            ("unicode", Value::String("İstanbul 🚀 中文".into())),
            (
                "unknown_field",
                json!({"nested": [1, true, null, {"β": "值"}]}),
            ),
        ]),
        ..sample_envelope()
    };
    assert_eq!(
        env.properties.as_str(),
        r#"{"big_int":9007199254740993,"big_integral":100000000000000000000,"esc":"line\n\"quote\"\\slash/\u0001","i64_min":-9223372036854775808,"negative":-2.25,"tiny":1e-7,"u64_max":18446744073709551615,"unicode":"İstanbul 🚀 中文","unknown_field":{"nested":[1,true,null,{"β":"值"}]},"zero":0}"#
    );
    let encoded = codec.encode(&env).unwrap();
    let decoded = codec.decode(encoded.as_bytes()).unwrap();
    assert_eq!(decoded, env);
    assert_eq!(decoded.properties.as_bytes(), env.properties.as_bytes());
    assert_eq!(
        codec.encode(&decoded).unwrap().as_bytes(),
        encoded.as_bytes()
    );
}

#[test]
fn extreme_finite_floats_round_trip_through_canonical_json_and_codec() {
    let codec = EventCodecV1;
    for value in [
        1e21_f64,
        1.7e308,
        f64::MAX,
        -f64::MAX,
        f64::MIN_POSITIVE,
        5e-324,
    ] {
        let props = canonicalize(&json!({"x": value})).unwrap();
        assert_eq!(
            CanonicalJson::parse_json(props.as_str()).unwrap(),
            props,
            "canonical bytes must re-parse and re-canonicalize identically for {value:e}"
        );
        let env = EventEnvelope {
            properties: props,
            ..sample_envelope()
        };
        let encoded = codec.encode(&env).unwrap();
        let decoded = codec.decode(encoded.as_bytes()).unwrap();
        assert_eq!(decoded, env);
        assert_eq!(decoded.properties.as_bytes(), env.properties.as_bytes());
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn choose<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[(self.next() as usize) % items.len()]
    }
}

fn gen_string(rng: &mut Rng) -> String {
    const CHARS: &[char] = &[
        'a', 'Z', '0', '_', '-', 'é', 'İ', 'β', '中', '🚀', ' ', '"', '\\', '\n', '\u{0001}',
    ];
    let len = rng.below(12) as usize;
    (0..len).map(|_| *rng.choose(CHARS)).collect()
}

fn gen_object(rng: &mut Rng, depth: usize) -> Value {
    let mut map = Map::new();
    let entries = rng.below(6);
    for _ in 0..entries {
        map.insert(gen_string(rng), gen_value(rng, depth + 1));
    }
    Value::Object(map)
}

fn gen_value(rng: &mut Rng, depth: usize) -> Value {
    if depth >= 4 {
        return gen_scalar(rng);
    }
    match rng.below(8) {
        0 => Value::Null,
        1 => Value::Bool(rng.below(2) == 0),
        2 => Value::from(rng.next() as i64),
        3 => Value::from(*rng.choose(&[
            0.0,
            1.5,
            -2.25,
            1e20,
            1e-7,
            123_456.789,
            5e-324,
            1e21,
            1.7e308,
            1.797_693_134_862_315_7e308,
        ])),
        4 => Value::String(gen_string(rng)),
        5 | 6 => Value::Array(
            (0..rng.below(6))
                .map(|_| gen_value(rng, depth + 1))
                .collect(),
        ),
        _ => gen_object(rng, depth),
    }
}

fn gen_scalar(rng: &mut Rng) -> Value {
    match rng.below(5) {
        0 => Value::Null,
        1 => Value::Bool(rng.below(2) == 0),
        2 => Value::from(rng.next() as i64),
        3 => Value::from(*rng.choose(&[0.0, 1.5, -2.25, 1e20, 1e-7, 2.5])),
        _ => Value::String(gen_string(rng)),
    }
}

#[test]
fn generated_valid_envelopes_round_trip_deterministically() {
    let codec = EventCodecV1;
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let sources = [
        EventSource::Http,
        EventSource::Batch,
        EventSource::Sdk,
        EventSource::Import,
        EventSource::Internal,
    ];
    let ids = [
        "019b7f4e-2f3a-7c8b-9a10-112233445566",
        "f47ac10b-58cc-4372-a567-0e02b2c3d479",
        "00000000-0000-0000-0000-000000000000",
    ];
    let types = [
        "event",
        "order_completed",
        "page_view",
        "a1_b2_c3",
        "x",
        "z9",
        "consent_updated",
    ];
    for _ in 0..200 {
        let root = match gen_object(&mut rng, 1) {
            Value::Object(map) => map,
            other => panic!("expected object, got {other:?}"),
        };
        let props = canonicalize(&Value::Object(root)).unwrap();
        let env = EventEnvelope {
            event_id: EventId::try_new(rng.choose(&ids)).unwrap(),
            occurred_at: ts(rng.below(60) as u32),
            received_at: ts(rng.below(60) as u32),
            event_type: EventType::try_new(*rng.choose(&types)).unwrap(),
            subject: SubjectRef {
                customer_id: (rng.below(2) == 0).then(|| CustomerId::try_new("cust_1").unwrap()),
                external_id: (rng.below(2) == 0).then(|| gen_string(&mut rng)),
                anonymous_id: (rng.below(2) == 0).then(|| gen_string(&mut rng)),
            },
            message_id: (rng.below(2) == 0).then(|| MessageId::try_new("msg-1").unwrap()),
            schema_version: rng.below(4) as u16,
            format_version: 1,
            properties: props,
            source: *rng.choose(&sources),
            ingest_seq: (rng.below(2) == 0).then(|| IngestSeq(rng.next() as i64 >> 1)),
        };
        let encoded = codec.encode(&env).unwrap();
        let decoded = codec.decode(encoded.as_bytes()).unwrap();
        assert_eq!(decoded, env);
        assert_eq!(decoded.properties.as_bytes(), env.properties.as_bytes());
        assert_eq!(
            codec.encode(&decoded).unwrap().as_bytes(),
            encoded.as_bytes()
        );
        assert_eq!(content_hash(&decoded), content_hash(&env));
    }
}

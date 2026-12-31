#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;
use crate::identity::IdentityError;
use open_engage_storage::event_log::{AppendError, AppendLimits};
use serde_json::json;

fn ctx() -> RequestCtx {
    RequestCtx {
        now: Utc::now(),
        retention_days: 30,
    }
}

fn validated_event() -> open_engage_storage::event_log::PreparedEvent {
    open_engage_storage::event_log::PreparedEvent {
        occurred_at: Utc::now() - chrono::Duration::minutes(1),
        event_id: uuid::Uuid::now_v7(),
        user_id: "usr_valid".to_string(),
        event_type: "order_completed".to_string(),
        properties: json!({"order_id": "o_1"}),
        message_id: Some("msg-1".to_string()),
        anonymous_id: None,
        source: "batch".to_string(),
        content_version: 1,
        content_hash: [7u8; 32],
    }
}

#[test]
fn chunk_plan_splits_by_rows_and_bytes_and_covers_every_index() {
    let limits = AppendLimits::default();
    assert_eq!(limits.max_rows(), 250);
    assert_eq!(limits.max_bytes(), 512_000);

    let small: Vec<serde_json::Value> = (0..251)
        .map(|i| json!({"type": "track", "userId": "u", "event": "x_y", "messageId": format!("m-{i}")}))
        .collect();
    let plan = ChunkPlan::plan(&small, limits);
    assert_eq!(plan.max_records, 250);
    assert_eq!(plan.max_bytes, 512_000);
    assert_eq!(plan.chunks.len(), 2);
    assert_eq!(plan.chunks[0].len(), 250);
    assert_eq!(plan.chunks[1], vec![250]);
    let mut all: Vec<usize> = plan.chunks.iter().flatten().copied().collect();
    all.sort_unstable();
    assert_eq!(all, (0..251).collect::<Vec<_>>());

    let empty = ChunkPlan::plan(&[], limits);
    assert!(empty.chunks.is_empty());

    // Byte bound: each padded record alone exceeds a 500-byte chunk cost, so
    // every record gets its own bounded chunk.
    let padded: Vec<serde_json::Value> = (0..8)
        .map(|i| json!({"type": "track", "userId": "u", "event": "x_y", "messageId": format!("m-{i}"), "pad": "x".repeat(400)}))
        .collect();
    let byte_plan = ChunkPlan::plan(&padded, AppendLimits::new(250, 500).expect("valid limits"));
    assert_eq!(byte_plan.chunks.len(), 8);
    assert!(byte_plan.chunks.iter().all(|chunk| chunk.len() == 1));
    let mut all: Vec<usize> = byte_plan.chunks.iter().flatten().copied().collect();
    all.sort_unstable();
    assert_eq!(all, (0..8).collect::<Vec<_>>());
}

#[test]
fn fast_path_eligible_predicate_covers_unsupported_cases() {
    let now = Utc::now();
    let eligible = parse_call(
        &json!({"type": "track", "userId": "ext_1", "event": "cart_item_added", "properties": {"sku": "S"}}),
        None,
        now,
    )
    .expect("valid track");
    assert!(fast_path_eligible(&eligible));

    let mut identify = eligible.clone();
    identify.call_type = CallType::Identify;
    assert!(!fast_path_eligible(&identify));

    let mut anonymous = eligible.clone();
    anonymous.anonymous_id = Some("anon_1".to_string());
    assert!(!fast_path_eligible(&anonymous));

    let mut missing_user = eligible.clone();
    missing_user.user_id = None;
    assert!(!fast_path_eligible(&missing_user));

    let mut missing_event = eligible.clone();
    missing_event.event = None;
    assert!(!fast_path_eligible(&missing_event));

    let pii_props = parse_call(
        &json!({"type": "track", "userId": "ext_1", "event": "cart_item_added", "properties": {"buyer": {"email": "a@b.org"}}}),
        None,
        now,
    )
    .expect("valid track");
    assert!(!fast_path_eligible(&pii_props));

    let pii_traits = parse_call(
        &json!({"type": "track", "userId": "ext_1", "event": "cart_item_added", "traits": {"phone": "+100"}}),
        None,
        now,
    )
    .expect("valid track");
    assert!(!fast_path_eligible(&pii_traits));

    let pii_context = parse_call(
        &json!({"type": "track", "userId": "ext_1", "event": "cart_item_added", "context": {"ip_address": "1.2.3.4"}}),
        None,
        now,
    )
    .expect("valid track");
    assert!(!fast_path_eligible(&pii_context));
}

#[test]
fn prepared_event_validation_rejects_db_constraint_violations_per_field() {
    let context = ctx();
    assert!(validate_prepared_event(&validated_event(), &context).is_ok());

    let mut bad_user = validated_event();
    bad_user.user_id = "has space".to_string();
    let error = validate_prepared_event(&bad_user, &context).expect_err("whitespace user rejected");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "userId");

    let mut empty_user = validated_event();
    empty_user.user_id = String::new();
    assert_eq!(
        validate_prepared_event(&empty_user, &context)
            .expect_err("empty user rejected")
            .field,
        "userId"
    );

    let mut long_user = validated_event();
    long_user.user_id = "u".repeat(129);
    assert_eq!(
        validate_prepared_event(&long_user, &context)
            .expect_err("long user rejected")
            .field,
        "userId"
    );

    let mut bad_type = validated_event();
    bad_type.event_type = "NotSnake".to_string();
    let error = validate_prepared_event(&bad_type, &context).expect_err("bad type rejected");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "event");

    let mut long_type = validated_event();
    long_type.event_type = "a".repeat(101);
    assert_eq!(
        validate_prepared_event(&long_type, &context)
            .expect_err("long type rejected")
            .field,
        "event"
    );

    let mut bad_props = validated_event();
    bad_props.properties = json!([1, 2, 3]);
    let error =
        validate_prepared_event(&bad_props, &context).expect_err("non-object props rejected");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "properties");

    let mut long_mid = validated_event();
    long_mid.message_id = Some("m".repeat(101));
    assert_eq!(
        validate_prepared_event(&long_mid, &context)
            .expect_err("long message id rejected")
            .field,
        "messageId"
    );

    let mut long_anon = validated_event();
    long_anon.anonymous_id = Some("a".repeat(256));
    assert_eq!(
        validate_prepared_event(&long_anon, &context)
            .expect_err("long anonymous id rejected")
            .field,
        "anonymousId"
    );

    let mut bad_source = validated_event();
    bad_source.source = "webhook".to_string();
    assert_eq!(
        validate_prepared_event(&bad_source, &context)
            .expect_err("bad source rejected")
            .field,
        "source"
    );

    let mut future = validated_event();
    future.occurred_at = context.now + chrono::Duration::seconds(FUTURE_SKEW_SECONDS + 1);
    let error = validate_prepared_event(&future, &context).expect_err("future rejected");
    assert_eq!(error.code, "invalid_timestamp");
    assert_eq!(error.field, "timestamp");

    let mut stale = validated_event();
    stale.occurred_at = context.now - chrono::Duration::days(context.retention_days + 1);
    let error = validate_prepared_event(&stale, &context).expect_err("stale rejected");
    assert_eq!(error.code, "event_out_of_retention");
    assert_eq!(error.field, "timestamp");
}

#[test]
fn parsed_record_prevalidation_rejects_fields_the_db_would_refuse() {
    let context = ctx();
    let valid = parse_call(
        &json!({"type": "track", "userId": "u_ok", "event": "x_y"}),
        None,
        context.now,
    )
    .expect("valid");
    assert!(validate_parsed_record(&valid, "batch", &context).is_ok());

    let long_anon = parse_call(
        &json!({"type": "track", "userId": "u_ok", "anonymousId": "a".repeat(256), "event": "x_y"}),
        None,
        context.now,
    )
    .expect("parser allows 256 chars");
    let error = validate_parsed_record(&long_anon, "batch", &context)
        .expect_err("anonymous id over DB bound rejected");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "anonymousId");

    let blank_user = parse_call(
        &json!({"type": "track", "userId": "   ", "event": "x_y"}),
        None,
        context.now,
    )
    .expect("raw whitespace passes parser");
    let error =
        validate_parsed_record(&blank_user, "batch", &context).expect_err("blank user rejected");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "userId");

    let long_user = parse_call(
        &json!({"type": "track", "userId": "u".repeat(256), "event": "x_y"}),
        None,
        context.now,
    )
    .expect("parser allows 256 chars");
    let error = validate_parsed_record(&long_user, "batch", &context)
        .expect_err("user over identity bound rejected");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "userId");

    let mut bad_source = valid.clone();
    bad_source.call_type = CallType::Track;
    let error = validate_parsed_record(&bad_source, "webhook", &context)
        .expect_err("source allowlist enforced");
    assert_eq!(error.code, "invalid_payload");
    assert_eq!(error.field, "source");
}

#[test]
fn routing_flag_parser_accepts_endpoint_list_case_insensitively() {
    let parsed = parse_endpoint_flags(" batch, Track ,, BATCH ");
    assert!(parsed.contains("batch"));
    assert!(parsed.contains("track"));
    assert!(!parsed.contains("identify"));
    assert!(endpoint_enabled_in(" batch, track ", "BATCH"));
    assert!(endpoint_enabled_in(" batch, track ", " track "));
    assert!(!endpoint_enabled_in("identify", "batch"));
    assert!(!endpoint_enabled_in("", "batch"));
}

#[test]
fn ingest_errors_are_sanitized_and_keep_retryability() {
    let protocol = IngestError::from(sqlx::Error::Protocol("SECRET_LEAK".into()));
    assert!(!protocol.is_retryable());
    assert!(!protocol.to_string().contains("SECRET_LEAK"));

    let storage = IngestError::from(open_engage_storage::StorageError::Conflict(
        "SECRET_STORAGE_LEAK".into(),
    ));
    assert!(!storage.is_retryable());
    assert!(!storage.to_string().contains("SECRET_STORAGE_LEAK"));

    let retryable = IngestError::from(AppendError::Database {
        code: "append_retryable",
        sqlstate: Some("40001".into()),
        constraint: None,
        retryable: true,
    });
    assert!(retryable.is_retryable());
    assert!(!retryable.to_string().contains("SECRET"));

    let fatal = IngestError::from(AppendError::Database {
        code: "append_database_error",
        sqlstate: None,
        constraint: Some("SECRET_CONSTRAINT".into()),
        retryable: false,
    });
    assert!(!fatal.is_retryable());
    assert!(!fatal.to_string().contains("SECRET_CONSTRAINT"));
}

#[test]
fn receipt_v2_converts_to_legacy_batch_outcome_without_losing_details() {
    let receipt = ReceiptV2 {
        results: vec![
            RecordResult {
                index: 0,
                message_id: Some("m-ok".to_string()),
                status: RecordStatus::Accepted,
                code: Some("identity_quarantined".to_string()),
                event_id: Some(uuid::Uuid::nil()),
                errors: vec![RecordErrorDetail {
                    field: String::new(),
                    code: "identity_quarantined".to_string(),
                    message:
                        "identifier conflict quarantined; record accepted under its own profile"
                            .to_string(),
                }],
            },
            RecordResult {
                index: 1,
                message_id: Some("m-dup".to_string()),
                status: RecordStatus::Duplicate,
                code: Some("duplicate_event".to_string()),
                event_id: Some(uuid::Uuid::nil()),
                errors: vec![RecordErrorDetail {
                    field: "messageId".to_string(),
                    code: "duplicate_event".to_string(),
                    message: "event already accepted within the dedupe window".to_string(),
                }],
            },
            RecordResult {
                index: 2,
                message_id: None,
                status: RecordStatus::Rejected,
                code: Some("invalid_payload".to_string()),
                event_id: None,
                errors: vec![
                    RecordErrorDetail {
                        field: "properties.order_id".to_string(),
                        code: "schema_violation".to_string(),
                        message: "expected type string, got number".to_string(),
                    },
                    RecordErrorDetail {
                        field: "properties.total".to_string(),
                        code: "schema_violation".to_string(),
                        message: "expected type number, got string".to_string(),
                    },
                ],
            },
        ],
        committed: 1,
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
    assert_eq!(outcome.received, 3);
    assert_eq!(
        (outcome.accepted, outcome.duplicates, outcome.rejected),
        (1, 1, 1)
    );
    assert_eq!(outcome.results.len(), 3);
    assert_eq!(outcome.results[0].status, "accepted");
    assert_eq!(
        outcome.results[0].code.as_deref(),
        Some("identity_quarantined")
    );
    assert_eq!(outcome.results[1].status, "duplicate");
    assert_eq!(outcome.results[2].status, "rejected");
    assert_eq!(outcome.results[2].code.as_deref(), Some("invalid_payload"));
    assert_eq!(outcome.errors.len(), 4);
    assert_eq!(outcome.errors[0].code, "identity_quarantined");
    assert_eq!(outcome.errors[1].index, 1);
    assert_eq!(outcome.errors[2].field, "properties.order_id");
    assert_eq!(outcome.errors[3].field, "properties.total");
    assert_eq!(outcome.rate.limit, 10);
}

#[test]
fn retryability_covers_sqlstate_pool_io_worker_and_flattened_storage() {
    for state in [
        "40001", "40P01", "55P03", "57014", "57P01", "57P02", "57P03", "08006", "08001", "53300",
        "53200",
    ] {
        assert!(
            crate::ingestion::types::is_retryable_sqlstate(state),
            "SQLSTATE {state} must be retryable"
        );
    }
    assert!(!crate::ingestion::types::is_retryable_sqlstate("23514"));
    assert!(!crate::ingestion::types::is_retryable_sqlstate("P0001"));

    assert!(IngestError::from(sqlx::Error::PoolTimedOut).is_retryable());
    assert!(IngestError::from(sqlx::Error::PoolClosed).is_retryable());
    assert!(
        IngestError::from(sqlx::Error::Io(std::io::Error::other("database io"))).is_retryable()
    );
    assert!(IngestError::from(sqlx::Error::WorkerCrashed).is_retryable());

    assert!(IngestError::from(IdentityError::Storage(
        "pool timed out while waiting for an open connection".into()
    ))
    .is_retryable());
    assert!(IngestError::from(IdentityError::Storage(
        "attempted to acquire a connection on a closed pool".into()
    ))
    .is_retryable());
    assert!(IngestError::from(IdentityError::Storage(
        "error communicating with database: connection reset".into()
    ))
    .is_retryable());
    assert!(IngestError::from(IdentityError::Storage("worker crashed".into())).is_retryable());
    assert!(!IngestError::from(IdentityError::Storage("constraint failed".into())).is_retryable());

    let validation = IngestError::Validation(RecordError::new(422, "invalid_payload", "f", "m"));
    assert_eq!(validation.code(), "invalid_payload");
    assert_eq!(
        IngestError::Internal {
            message: "ingest_retryable".into(),
            retryable: true,
        }
        .code(),
        "ingest_retryable"
    );
}

#[test]
fn batch_request_caps_are_shared_and_enforced_before_admission() {
    assert!(validate_batch_request_caps(BATCH_MAX_EVENTS, BATCH_MAX_BYTES).is_ok());
    let error = validate_batch_request_caps(BATCH_MAX_EVENTS + 1, 1)
        .expect_err("too many events must be rejected");
    match error {
        IngestError::Validation(rec) => {
            assert_eq!(rec.status, 422);
            assert_eq!(rec.code, "invalid_payload");
            assert_eq!(rec.field, "batch");
        }
        other => panic!("unexpected error: {other}"),
    }
    let error = validate_batch_request_caps(1, BATCH_MAX_BYTES + 1)
        .expect_err("oversized batch bytes must be rejected");
    match error {
        IngestError::Validation(rec) => {
            assert_eq!(rec.status, 413);
            assert_eq!(rec.code, "payload_too_large");
            assert_eq!(rec.field, "batch");
        }
        other => panic!("unexpected error: {other}"),
    }
}

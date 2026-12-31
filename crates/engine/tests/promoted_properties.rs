#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! FMT-004 promoted property registry integration tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test promoted_properties -- --test-threads=1

use std::future::Future;

use arrow_array::{Array, RecordBatch, StringArray};
use chrono::{DateTime, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, CanonicalJson, CustomerId, EventEnvelope, EventId, EventSource, EventType,
    IngestSeq, MessageId, SubjectRef,
};
use open_engage_formats::{
    BlockCodec, BlockCodecV1, BlockWriteOptions, ColumnProjection, PromotedPropertyDef,
    PromotedType, MAX_PROMOTED_VERSION,
};
use open_engage_storage::promoted::{PromotedError, PromotedProperties};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;

type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn with_db<F, Fut>(test: F) -> TestResult
where
    F: FnOnce(PgPool) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let db = TestDb::fresh().await?;
    let result = test(db.pool.clone()).await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

fn def(
    event_type: &str,
    name: &str,
    path: &[&str],
    data_type: PromotedType,
    version: u32,
    position: u32,
    active: bool,
) -> PromotedPropertyDef {
    PromotedPropertyDef {
        event_type: event_type.to_string(),
        name: name.to_string(),
        path: path.iter().map(|segment| segment.to_string()).collect(),
        data_type,
        version,
        position,
        active,
    }
}

fn event_id_for(index: u64) -> EventId {
    EventId::try_new(&format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}")).unwrap()
}

fn ts(sec: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 31, 10, 0, 0)
        .single()
        .unwrap()
        + chrono::Duration::seconds(i64::from(sec))
}

fn props(value: Value) -> CanonicalJson {
    canonicalize(&value).unwrap()
}

fn event_at(event_type: &str, index: u64, properties: Value) -> EventEnvelope {
    EventEnvelope {
        event_id: event_id_for(index),
        occurred_at: ts(index as u32),
        received_at: ts(index as u32 + 100),
        event_type: EventType::try_new(event_type).unwrap(),
        subject: SubjectRef {
            customer_id: Some(CustomerId::try_new(format!("cust-{index}")).unwrap()),
            external_id: None,
            anonymous_id: None,
        },
        message_id: Some(MessageId::try_new(format!("msg-{index}")).unwrap()),
        schema_version: 1,
        format_version: 1,
        properties: props(properties),
        source: EventSource::Http,
        ingest_seq: Some(IngestSeq(index as i64)),
    }
}

fn collect_batches(stream: open_engage_formats::BlockStream) -> Vec<RecordBatch> {
    stream.map(|batch| batch.unwrap()).collect()
}

fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
    let index = batch
        .schema()
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .unwrap_or_else(|| panic!("missing column {name}"));
    batch
        .column(index)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap_or_else(|| panic!("column {name} is not a string column"))
}

fn column_strings(batches: &[RecordBatch], name: &str) -> Vec<Option<String>> {
    batches
        .iter()
        .flat_map(|batch| {
            let array = string_column(batch, name);
            (0..batch.num_rows())
                .map(|row| {
                    if array.is_null(row) {
                        None
                    } else {
                        Some(array.value(row).to_string())
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn raw_properties(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    batches
        .iter()
        .flat_map(|batch| {
            let array = string_column(batch, "properties");
            (0..batch.num_rows())
                .map(|row| array.value(row).as_bytes().to_vec())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn repository_validates_registers_lists_resolves_and_activates() -> TestResult {
    with_db(async move |pool| {
        let repo = PromotedProperties::new(pool.clone());

        let invalid = def(
            "OrderCompleted",
            "not_promoted",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        );
        let error = repo.register(&invalid).await.unwrap_err();
        assert!(matches!(
            error,
            PromotedError::InvalidInput {
                field: "event_type",
                code: "promoted.invalid_event_type",
                ..
            }
        ));
        assert_eq!(error.code(), "promoted.invalid_event_type");
        assert!(!error.retryable());
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM events.promoted_properties")
            .fetch_one(&pool)
            .await?;
        assert_eq!(rows, 0);

        let bad_name = def("*", "plan", &["plan"], PromotedType::Utf8, 1, 0, true);
        let error = repo.register(&bad_name).await.unwrap_err();
        assert_eq!(error.code(), "promoted.invalid_column_name");
        assert!(matches!(
            error,
            PromotedError::InvalidInput {
                field: "column_name",
                ..
            }
        ));

        let plan = def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        );
        let amount = def(
            "order_completed",
            "promoted_amount",
            &["order", "amount"],
            PromotedType::Int64,
            2,
            1,
            true,
        );
        let ratio = def(
            "order_completed",
            "promoted_ratio",
            &["ratio"],
            PromotedType::Float64,
            2,
            2,
            true,
        );
        let flag = def(
            "order_completed",
            "promoted_flag",
            &["flag"],
            PromotedType::Bool,
            3,
            3,
            true,
        );
        let seen = def(
            "order_completed",
            "promoted_seen",
            &["seen"],
            PromotedType::TimestampMicrosUtc,
            2,
            4,
            true,
        );
        for candidate in [&plan, &amount, &ratio, &flag, &seen] {
            assert_eq!(repo.register(candidate).await.unwrap(), *candidate);
        }

        let duplicate = repo.register(&plan).await.unwrap_err();
        assert_eq!(duplicate.code(), "promoted.conflict");
        assert!(!duplicate.retryable());
        assert!(matches!(
            duplicate,
            PromotedError::Conflict {
                field: "column_name"
            }
        ));
        let duplicate_path = repo
            .register(&def(
                "order_completed",
                "promoted_amount_2",
                &["order", "amount"],
                PromotedType::Int64,
                2,
                5,
                true,
            ))
            .await
            .unwrap_err();
        assert_eq!(duplicate_path.code(), "promoted.conflict");
        assert!(matches!(
            duplicate_path,
            PromotedError::Conflict {
                field: "property_path"
            }
        ));

        for invalid_limit in [0, 1001] {
            let error = repo.list(invalid_limit).await.unwrap_err();
            assert!(matches!(
                error,
                PromotedError::InvalidInput {
                    field: "limit",
                    code: "promoted.invalid_limit",
                    ..
                }
            ));
            assert!(!error.retryable());
            let error = repo
                .list_for_event_type("order_completed", invalid_limit)
                .await
                .unwrap_err();
            assert_eq!(error.code(), "promoted.invalid_limit");
        }
        let error = repo.list_for_event_type("Bad-Type", 10).await.unwrap_err();
        assert!(matches!(
            error,
            PromotedError::InvalidInput {
                field: "event_type",
                code: "promoted.invalid_event_type",
                ..
            }
        ));

        let all = repo.list(1000).await.unwrap();
        assert_eq!(
            all.iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "promoted_plan",
                "promoted_amount",
                "promoted_ratio",
                "promoted_flag",
                "promoted_seen"
            ]
        );
        assert_eq!(repo.list(2).await.unwrap().len(), 2);
        let scoped = repo
            .list_for_event_type("order_completed", 100)
            .await
            .unwrap();
        assert_eq!(
            scoped
                .iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            all.iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>()
        );
        let page_view = repo.list_for_event_type("page_view", 100).await.unwrap();
        assert_eq!(
            page_view
                .iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            vec!["promoted_plan"]
        );

        let latest = repo.resolve_schema("order_completed", None).await.unwrap();
        assert_eq!(latest.version, 3);
        assert_eq!(
            latest
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "promoted_plan",
                "promoted_amount",
                "promoted_ratio",
                "promoted_flag",
                "promoted_seen"
            ]
        );
        assert_eq!(
            latest.columns[4].data_type,
            PromotedType::TimestampMicrosUtc
        );
        let v2 = repo
            .resolve_schema("order_completed", Some(2))
            .await
            .unwrap();
        assert_eq!(v2.version, 2);
        assert_eq!(
            v2.columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "promoted_plan",
                "promoted_amount",
                "promoted_ratio",
                "promoted_seen"
            ]
        );
        assert_eq!(
            repo.resolve_schema("order_completed", Some(0))
                .await
                .unwrap(),
            open_engage_formats::PromotedSchema::default()
        );
        let wildcard = repo.resolve_schema("page_view", None).await.unwrap();
        assert_eq!(wildcard.version, 1);
        assert_eq!(wildcard.columns.len(), 1);
        assert_eq!(
            repo.resolve_schema("order_completed", Some(3))
                .await
                .unwrap()
                .version,
            3
        );
        for invalid_version in [MAX_PROMOTED_VERSION + 1, u32::MAX] {
            let error = repo
                .resolve_schema("order_completed", Some(invalid_version))
                .await
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    PromotedError::InvalidInput {
                        field: "version",
                        code: "promoted.invalid_version",
                        ..
                    }
                ),
                "{error:?}"
            );
            assert_eq!(error.code(), "promoted.invalid_version");
            assert!(!error.retryable());
        }
        let error = repo.resolve_schema("Bad-Type", None).await.unwrap_err();
        assert_eq!(error.code(), "promoted.invalid_event_type");

        let deactivated = repo.set_active("promoted_flag", false).await.unwrap();
        assert!(!deactivated.active);
        let after = repo.resolve_schema("order_completed", None).await.unwrap();
        assert_eq!(after.version, 2);
        assert!(!after
            .columns
            .iter()
            .any(|column| column.name == "promoted_flag"));
        assert!(repo
            .list(100)
            .await
            .unwrap()
            .iter()
            .any(|item| item.name == "promoted_flag" && !item.active));

        let missing = repo.set_active("promoted_missing", true).await.unwrap_err();
        assert!(matches!(
            missing,
            PromotedError::NotFound {
                field: "column_name"
            }
        ));
        assert_eq!(missing.code(), "promoted.not_found");
        assert!(!missing.retryable());
        let bad_name = repo.set_active("plan", true).await.unwrap_err();
        assert_eq!(bad_name.code(), "promoted.invalid_column_name");

        Ok(())
    })
    .await
}

#[tokio::test]
async fn repository_errors_are_sanitized_and_classified() -> TestResult {
    with_db(async move |pool| {
        let repo = PromotedProperties::new(pool.clone());
        sqlx::query("DROP TABLE events.promoted_properties")
            .execute(&pool)
            .await?;
        let error = repo.list(10).await.unwrap_err();
        assert!(matches!(error, PromotedError::Db { retryable: false }));
        assert_eq!(error.code(), "promoted.db_error");
        assert_eq!(error.to_string(), "database error");
        assert!(!error.to_string().contains("promoted_properties"));
        assert!(!error.retryable());

        sqlx::query("CREATE TABLE events.promoted_properties (id integer)")
            .execute(&pool)
            .await?;
        let error = repo
            .register(&def(
                "*",
                "promoted_plan",
                &["plan"],
                PromotedType::Utf8,
                1,
                0,
                true,
            ))
            .await
            .unwrap_err();
        assert!(matches!(error, PromotedError::Db { retryable: false }));
        assert_eq!(error.to_string(), "database error");

        pool.close().await;
        let error = repo.list(10).await.unwrap_err();
        assert!(
            matches!(error, PromotedError::Db { retryable: true }),
            "{error:?}"
        );
        assert_eq!(error.code(), "promoted.db_error");
        assert_eq!(error.to_string(), "database error");
        assert!(error.retryable());
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_registration_resolution_and_activation_are_safe() -> TestResult {
    with_db(async move |pool| {
        let repo = PromotedProperties::new(pool.clone());
        repo.register(&def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        ))
        .await?;

        let mut handles = Vec::new();
        for index in 0..8u32 {
            let repo = repo.clone();
            handles.push(tokio::spawn(async move {
                repo.register(&def(
                    "order_completed",
                    &format!("promoted_conc_{index}"),
                    &[&format!("p{index}")],
                    PromotedType::Int64,
                    1 + index,
                    index + 1,
                    true,
                ))
                .await
                .map(|_| ())
                .map_err(|error| format!("{}: {}", error.code(), error))
            }));
        }
        for _ in 0..2 {
            let repo = repo.clone();
            handles.push(tokio::spawn(async move {
                repo.register(&def(
                    "*",
                    "promoted_duplicate",
                    &["dupe"],
                    PromotedType::Utf8,
                    2,
                    20,
                    true,
                ))
                .await
                .map(|_| ())
                .map_err(|error| error.code().to_string())
            }));
        }
        for _ in 0..2 {
            let repo = repo.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..20 {
                    let schema = repo
                        .resolve_schema("order_completed", None)
                        .await
                        .map_err(|error| error.code().to_string())?;
                    let names: std::collections::BTreeSet<&str> = schema
                        .columns
                        .iter()
                        .map(|column| column.name.as_str())
                        .collect();
                    assert_eq!(
                        names.len(),
                        schema.columns.len(),
                        "resolved columns must be unique"
                    );
                }
                Ok::<(), String>(())
            }));
        }

        let mut successes = 0usize;
        let mut duplicate_conflicts = 0usize;
        for (index, handle) in handles.into_iter().enumerate() {
            let outcome = handle.await.expect("task join");
            if index < 8 {
                outcome.expect("distinct registration");
                successes += 1;
            } else if index < 10 {
                match outcome {
                    Ok(()) => successes += 1,
                    Err(code) if code == "promoted.conflict" => duplicate_conflicts += 1,
                    Err(other) => panic!("unexpected duplicate outcome: {other}"),
                }
            } else {
                outcome.expect("concurrent resolve");
            }
        }
        assert_eq!(successes, 9);
        assert_eq!(duplicate_conflicts, 1);

        let schema = repo.resolve_schema("order_completed", None).await.unwrap();
        assert_eq!(schema.columns.len(), 10);
        let mut names: Vec<&str> = schema
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        names.sort_unstable();
        assert!(names.contains(&"promoted_duplicate"));
        for index in 0..8u32 {
            assert!(names.contains(&format!("promoted_conc_{index}").as_str()));
        }

        let mut activation_handles = Vec::new();
        for _ in 0..4 {
            let repo = repo.clone();
            activation_handles.push(tokio::spawn(async move {
                for round in 0..5 {
                    repo.set_active("promoted_plan", round % 2 == 0)
                        .await
                        .map_err(|error| error.code().to_string())?;
                    let schema = repo
                        .resolve_schema("order_completed", Some(1))
                        .await
                        .map_err(|error| error.code().to_string())?;
                    assert!(schema.version <= 1);
                }
                Ok::<(), String>(())
            }));
        }
        for handle in activation_handles {
            handle.await.expect("task join").expect("activation reader");
        }
        repo.set_active("promoted_plan", true).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn registry_rejects_overlapping_active_paths_and_rolls_back() -> TestResult {
    with_db(async move |pool| {
        let repo = PromotedProperties::new(pool.clone());

        let wildcard = def(
            "*",
            "promoted_shared_wildcard",
            &["shared"],
            PromotedType::Utf8,
            1,
            0,
            true,
        );
        assert_eq!(repo.register(&wildcard).await?, wildcard);

        // Active wildcard and specific scopes cannot hold the same path.
        let overlap_specific = def(
            "order_completed",
            "promoted_shared_order",
            &["shared"],
            PromotedType::Utf8,
            1,
            1,
            true,
        );
        let error = repo.register(&overlap_specific).await.unwrap_err();
        assert!(
            matches!(
                error,
                PromotedError::Conflict {
                    field: "property_path"
                }
            ),
            "{error:?}"
        );
        assert_eq!(error.code(), "promoted.conflict");
        assert!(!error.retryable());
        let rejected_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.promoted_properties WHERE column_name = $1",
        )
        .bind(&overlap_specific.name)
        .fetch_one(&pool)
        .await?;
        assert_eq!(rejected_rows, 0, "conflicting registration must roll back");

        let order_specific = def(
            "order_completed",
            "promoted_order_specific",
            &["order_path"],
            PromotedType::Int64,
            1,
            2,
            true,
        );
        repo.register(&order_specific).await?;

        // Registering a wildcard over an active specific definition conflicts.
        let overlap_wildcard = def(
            "*",
            "promoted_wildcard_overlap",
            &["order_path"],
            PromotedType::Int64,
            1,
            3,
            true,
        );
        let error = repo.register(&overlap_wildcard).await.unwrap_err();
        assert!(matches!(
            error,
            PromotedError::Conflict {
                field: "property_path"
            }
        ));

        // Disjoint specific scopes may share a path and resolve independently.
        let page_specific = def(
            "page_view",
            "promoted_page_order_specific",
            &["order_path"],
            PromotedType::Int64,
            1,
            4,
            true,
        );
        repo.register(&page_specific).await?;
        assert_eq!(
            repo.resolve_schema("order_completed", None)
                .await?
                .columns
                .len(),
            2
        );
        assert_eq!(
            repo.resolve_schema("page_view", None).await?.columns.len(),
            2
        );

        // Inactive cross-scope definitions are allowed, but activation must
        // reject and roll back overlap with active definitions.
        let inactive = def(
            "order_completed",
            "promoted_inactive_order",
            &["shared"],
            PromotedType::Utf8,
            1,
            5,
            false,
        );
        assert_eq!(repo.register(&inactive).await?, inactive);
        let error = repo.set_active("promoted_inactive_order", true).await.unwrap_err();
        assert!(matches!(
            error,
            PromotedError::Conflict {
                field: "property_path"
            }
        ));
        let still_inactive: bool = sqlx::query_scalar(
            "SELECT active FROM events.promoted_properties WHERE column_name = 'promoted_inactive_order'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(!still_inactive, "conflicting activation must roll back");

        repo.set_active("promoted_shared_wildcard", false)
            .await?;
        let activated = repo.set_active("promoted_inactive_order", true).await?;
        assert!(activated.active);
        let error = repo
            .set_active("promoted_shared_wildcard", true)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PromotedError::Conflict {
                field: "property_path"
            }
        ));
        let still_inactive: bool = sqlx::query_scalar(
            "SELECT active FROM events.promoted_properties WHERE column_name = 'promoted_shared_wildcard'",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            !still_inactive,
            "conflicting wildcard activation must roll back"
        );

        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_overlapping_registrations_cannot_both_commit() -> TestResult {
    with_db(async move |pool| {
        let repo = PromotedProperties::new(pool.clone());
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let first = def(
            "*",
            "promoted_race_wildcard",
            &["race"],
            PromotedType::Utf8,
            1,
            0,
            true,
        );
        let second = def(
            "order_completed",
            "promoted_race_specific",
            &["race"],
            PromotedType::Utf8,
            1,
            1,
            true,
        );
        let mut handles = Vec::new();
        for candidate in [first, second] {
            let repo = repo.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                repo.register(&candidate).await
            }));
        }
        let mut successes = 0usize;
        let mut conflicts = 0usize;
        for handle in handles {
            match handle.await.expect("task join") {
                Ok(_) => successes += 1,
                Err(PromotedError::Conflict {
                    field: "property_path",
                }) => {
                    conflicts += 1;
                }
                Err(other) => panic!("unexpected overlapping registration error: {other:?}"),
            }
        }
        assert_eq!(successes, 1);
        assert_eq!(conflicts, 1);
        let schema = repo.resolve_schema("order_completed", None).await?;
        assert_eq!(schema.columns.len(), 1);
        let stored: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.promoted_properties \
             WHERE property_path = ARRAY['race']::text[]",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(stored, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn registry_drives_seal_and_reader_schema_evolution() -> TestResult {
    with_db(async move |pool| {
        let repo = PromotedProperties::new(pool.clone());
        repo.register(&def(
            "*",
            "promoted_plan",
            &["plan"],
            PromotedType::Utf8,
            1,
            0,
            true,
        ))
        .await?;
        repo.register(&def(
            "order_completed",
            "promoted_amount",
            &["order", "amount"],
            PromotedType::Int64,
            1,
            1,
            true,
        ))
        .await?;
        repo.register(&def(
            "order_completed",
            "promoted_inactive",
            &["inactive"],
            PromotedType::Bool,
            1,
            2,
            false,
        ))
        .await?;

        let events = vec![
            event_at(
                "order_completed",
                0,
                json!({"plan": "pro", "order": {"amount": 42}, "region": "eu", "note": "İstanbul 🚀"}),
            ),
            event_at(
                "order_completed",
                1,
                json!({"plan": "free", "order": "not-an-object"}),
            ),
            event_at(
                "order_completed",
                2,
                json!({"plan": null, "order": {"amount": 7}, "region": 9}),
            ),
        ];
        let expected_properties: Vec<Vec<u8>> = events
            .iter()
            .map(|event| event.properties.as_bytes().to_vec())
            .collect();

        let defs_v1 = repo.list_for_event_type("order_completed", 100).await?;
        assert_eq!(
            defs_v1
                .iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            vec!["promoted_plan", "promoted_amount", "promoted_inactive"]
        );
        let schema_v1 = repo.resolve_schema("order_completed", None).await?;
        assert_eq!(schema_v1.version, 1);
        assert_eq!(
            schema_v1
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["promoted_plan", "promoted_amount"]
        );
        let active_defs_v1: Vec<PromotedPropertyDef> = defs_v1
            .iter()
            .filter(|item| item.active)
            .cloned()
            .collect();
        let result_v1 = BlockCodecV1.write(
            events.clone().into_iter().map(Ok),
            &BlockWriteOptions {
                row_group_rows: 2,
                promoted_definitions: active_defs_v1,
                ..BlockWriteOptions::default()
            },
        )?;
        let meta_v1 = BlockCodecV1.inspect(&result_v1.bytes)?;
        assert_eq!(meta_v1.promoted_schema, schema_v1);
        assert_eq!(meta_v1.promoted_version, 1);
        assert_eq!(
            result_v1.stats.promoted_invalid_counts,
            std::collections::BTreeMap::from([
                ("promoted_plan".to_string(), 0),
                ("promoted_amount".to_string(), 1),
            ])
        );

        let region = repo
            .register(&def(
                "*",
                "promoted_region",
                &["region"],
                PromotedType::Utf8,
                2,
                2,
                true,
            ))
            .await?;
        let schema_v2 = repo.resolve_schema("order_completed", None).await?;
        assert_eq!(schema_v2.version, 2);
        assert_eq!(
            schema_v2
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec![
                "promoted_plan",
                "promoted_amount",
                "promoted_region"
            ]
        );

        // Old block + new reader schema: the new column reads as typed nulls,
        // raw properties stay lossless, and the old projection is unchanged.
        let evolved_old = collect_batches(BlockCodecV1.read_evolved(
            &result_v1.bytes,
            &schema_v2,
            &ColumnProjection::columns(["promoted_plan", "promoted_region", "properties"]),
            None,
        )?);
        assert_eq!(
            evolved_old[0]
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["promoted_plan", "promoted_region", "properties"]
        );
        assert_eq!(
            column_strings(&evolved_old, "promoted_plan"),
            vec![
                Some("pro".to_string()),
                Some("free".to_string()),
                None
            ]
        );
        assert_eq!(
            column_strings(&evolved_old, "promoted_region"),
            vec![None, None, None]
        );
        assert_eq!(raw_properties(&evolved_old), expected_properties);

        // New block written with the extended definitions extracts the new
        // column and old readers can still project the v1 subset.
        let mut defs_v2 = defs_v1;
        defs_v2.push(region);
        let result_v2 = BlockCodecV1.write(
            events.clone().into_iter().map(Ok),
            &BlockWriteOptions {
                row_group_rows: 1,
                promoted_definitions: defs_v2,
                ..BlockWriteOptions::default()
            },
        )?;
        let meta_v2 = BlockCodecV1.inspect(&result_v2.bytes)?;
        assert_eq!(meta_v2.promoted_version, 2);
        assert_eq!(meta_v2.promoted_schema, schema_v2);
        assert_eq!(
            result_v2.stats.promoted_invalid_counts,
            std::collections::BTreeMap::from([
                ("promoted_plan".to_string(), 0),
                ("promoted_amount".to_string(), 1),
                ("promoted_region".to_string(), 2),
            ])
        );
        assert_eq!(
            column_strings(
                &collect_batches(BlockCodecV1.read_evolved(
                    &result_v2.bytes,
                    &schema_v2,
                    &ColumnProjection::columns(["promoted_region", "properties"]),
                    None,
                )?),
                "promoted_region"
            ),
            vec![Some("eu".to_string()), None, None]
        );
        let old_projection = collect_batches(BlockCodecV1.read_evolved(
            &result_v2.bytes,
            &schema_v1,
            &ColumnProjection::columns(["promoted_plan", "properties"]),
            None,
        )?);
        assert_eq!(
            column_strings(&old_projection, "promoted_plan"),
            vec![
                Some("pro".to_string()),
                Some("free".to_string()),
                None
            ]
        );
        assert_eq!(raw_properties(&old_projection), expected_properties);
        Ok(())
    })
    .await
}

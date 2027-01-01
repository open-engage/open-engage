#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Pure validation tests for the hybrid event reader (no database required).
//! DB-backed behavior lives in `crates/engine/tests/hybrid_reader.rs`.

use std::time::Duration;

use open_engage_formats::ColumnProjection;
use open_engage_storage::hybrid::{
    CancellationToken, EventQuery, EventReader, FilterExpr, HybridError, HybridEventReader,
    HybridReaderOptions, MAX_BLOCK_BATCH_ROWS, MAX_RESULT_BYTES, MAX_SCANNED_ROWS_PER_SOURCE,
    MAX_SCAN_LIMIT, MAX_UNCOMPRESSED_BLOCK_BYTES,
};
use serde_json::json;

fn lazy_pool() -> sqlx::PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://openengage:oe_test_pass@127.0.0.1:1/postgres")
        .expect("lazy pool")
}

fn lazy_reader() -> HybridEventReader {
    HybridEventReader::new(lazy_pool())
}

fn lazy_reader_with(options: HybridReaderOptions) -> HybridEventReader {
    HybridEventReader::with_options(lazy_pool(), options)
}

async fn scan_error(query: EventQuery) -> HybridError {
    lazy_reader()
        .scan(query)
        .await
        .expect_err("query must be rejected before database access")
}

#[tokio::test]
async fn query_validation_rejects_out_of_range_limits() {
    let zero = EventQuery {
        limit: Some(0),
        ..EventQuery::default()
    };
    let error = scan_error(zero).await;
    assert_eq!(error.code(), "hybrid.invalid_limit");
    assert!(!error.is_retryable());

    let too_large = EventQuery {
        limit: Some(MAX_SCAN_LIMIT + 1),
        ..EventQuery::default()
    };
    let error = scan_error(too_large).await;
    assert_eq!(error.code(), "hybrid.invalid_limit");
    assert!(!error.is_retryable());
}

#[tokio::test]
async fn query_validation_rejects_unknown_or_empty_projection_columns() {
    let unknown = EventQuery {
        projection: ColumnProjection::columns(["event_type", "not_a_column"]),
        ..EventQuery::default()
    };
    let error = scan_error(unknown).await;
    assert_eq!(error.code(), "hybrid.unknown_column");

    let empty = EventQuery {
        projection: ColumnProjection::Columns(Vec::new()),
        ..EventQuery::default()
    };
    let error = scan_error(empty).await;
    assert_eq!(error.code(), "hybrid.invalid_projection");
}

#[tokio::test]
async fn query_validation_rejects_invalid_time_ranges_and_filters() {
    use chrono::{TimeZone, Utc};

    let start = Utc.timestamp_opt(1_800_000_000, 0).single().unwrap();
    let end = start + chrono::Duration::hours(1);

    let reversed = EventQuery {
        time_range: Some((end, start)),
        ..EventQuery::default()
    };
    let error = scan_error(reversed).await;
    assert_eq!(error.code(), "hybrid.invalid_time_range");

    let bad_filter = EventQuery {
        filter: Some(FilterExpr::Eq {
            column: "no_such_column".to_string(),
            value: json!("x"),
        }),
        ..EventQuery::default()
    };
    let error = scan_error(bad_filter).await;
    assert_eq!(error.code(), "hybrid.unknown_column");

    let bad_range = EventQuery {
        filter: Some(FilterExpr::Range {
            column: "occurred_at".to_string(),
            min: Some(json!("2026-01-01T00:00:00Z")),
            max: Some(json!("2025-01-01T00:00:00Z")),
        }),
        ..EventQuery::default()
    };
    let error = scan_error(bad_range).await;
    assert_eq!(error.code(), "hybrid.invalid_filter");
}

#[tokio::test]
async fn count_estimate_validates_the_same_query_bounds() {
    let query = EventQuery {
        limit: Some(MAX_SCAN_LIMIT + 1),
        ..EventQuery::default()
    };
    let error = lazy_reader()
        .count_estimate(&query)
        .await
        .expect_err("invalid limit must be rejected");
    assert_eq!(error.code(), "hybrid.invalid_limit");

    let query = EventQuery {
        snapshot: Some(open_engage_storage::blocks::ReadSnapshot::latest("dataset")),
        projection: ColumnProjection::columns(["bogus"]),
        ..EventQuery::default()
    };
    let error = EventReader::count_estimate(&lazy_reader(), &query)
        .await
        .expect_err("invalid projection must be rejected");
    assert_eq!(error.code(), "hybrid.unknown_column");
}

#[tokio::test]
async fn options_validation_rejects_out_of_range_budgets() {
    let cases = [
        (
            "zero scanned rows",
            HybridReaderOptions {
                max_scanned_rows_per_source: 0,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "scanned rows above hard cap",
            HybridReaderOptions {
                max_scanned_rows_per_source: MAX_SCANNED_ROWS_PER_SOURCE + 1,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "zero block bytes",
            HybridReaderOptions {
                max_block_bytes: 0,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "block bytes above hard cap",
            HybridReaderOptions {
                max_block_bytes: open_engage_storage::blocks::MAX_BLOCK_BYTES + 1,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "zero uncompressed bytes",
            HybridReaderOptions {
                max_uncompressed_block_bytes: 0,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "uncompressed bytes above hard cap",
            HybridReaderOptions {
                max_uncompressed_block_bytes: MAX_UNCOMPRESSED_BLOCK_BYTES + 1,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "zero result bytes",
            HybridReaderOptions {
                max_result_bytes: 0,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "result bytes above hard cap",
            HybridReaderOptions {
                max_result_bytes: MAX_RESULT_BYTES + 1,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "zero batch rows",
            HybridReaderOptions {
                block_batch_rows: 0,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "batch rows above hard cap",
            HybridReaderOptions {
                block_batch_rows: MAX_BLOCK_BATCH_ROWS + 1,
                ..HybridReaderOptions::default()
            },
        ),
        (
            "zero timeout",
            HybridReaderOptions {
                timeout: Some(Duration::ZERO),
                ..HybridReaderOptions::default()
            },
        ),
    ];
    for (label, options) in cases {
        let error = lazy_reader_with(options.clone())
            .scan(EventQuery::default())
            .await
            .expect_err(label);
        assert_eq!(error.code(), "hybrid.invalid_options", "{label}");
        assert!(matches!(error, HybridError::Validation { .. }), "{label}");
        assert!(!error.is_retryable(), "{label}");

        let error = lazy_reader_with(options)
            .count_estimate(&EventQuery::default())
            .await
            .expect_err(label);
        assert_eq!(error.code(), "hybrid.invalid_options", "{label}");
        assert!(matches!(error, HybridError::Validation { .. }), "{label}");
    }
}

#[tokio::test]
async fn pre_cancelled_token_fails_before_database_access() {
    let token = CancellationToken::new();
    token.cancel();
    let reader = lazy_reader_with(HybridReaderOptions {
        cancellation: token,
        ..HybridReaderOptions::default()
    });

    let error = reader
        .scan(EventQuery::default())
        .await
        .expect_err("cancelled scan must fail without a database");
    assert_eq!(error.code(), "hybrid.cancelled");
    assert!(matches!(error, HybridError::Cancelled { .. }));
    assert!(!error.is_retryable());

    let error = reader
        .count_estimate(&EventQuery::default())
        .await
        .expect_err("cancelled count must fail without a database");
    assert_eq!(error.code(), "hybrid.cancelled");
    assert!(matches!(error, HybridError::Cancelled { .. }));
}

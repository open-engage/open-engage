#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Reproducible baseline smoke workload referenced by bench/v0.1/README.md.
use std::time::Instant;

use open_engage_engine::identity::{IdentityError, IdentityKeys};
use open_engage_engine::segments;
use open_engage_testkit::TestDb;
use serde_json::json;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const SEED: &str = include_str!("../../../bench/v0.1/seed.sql");

async fn reset_and_seed(db: &TestDb) -> TestResult {
    sqlx::raw_sql(SEED).execute(&db.pool).await?;
    Ok(())
}

#[tokio::test]
async fn smoke_seed_empty_duplicate_and_missing_record_contracts() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        // Empty fixture: every count is zero and required reads are exact.
        let profiles: i64 = sqlx::query_scalar("SELECT count(*) FROM identity.profiles")
            .fetch_one(&db.pool)
            .await?;
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events.events")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!((profiles, events), (0, 0));

        reset_and_seed(&db).await?;
        let first: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM identity.profiles), (SELECT count(*) FROM events.events)",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(first, (100, 150));

        // Repeated seed: idempotent fixture, no duplicate rows.
        reset_and_seed(&db).await?;
        let second: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM identity.profiles), (SELECT count(*) FROM events.events)",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(first, second);

        let rule = json!({
            "type": "and",
            "children": [
                {"type": "attribute", "attribute": "plan", "op": "eq", "value": "pro"},
                {"type": "event", "event": "order_completed", "op": "gte", "window": "P7D", "count": 1}
            ]
        });
        let started = Instant::now();
        let keys = IdentityKeys {
            pii_hash_key: vec![7; 32],
            master_key: vec![9; 32],
            kdl: db.pool.clone(),
        };
        let preview = segments::preview_rule(&db.pool, &keys, &rule, 1_000).await?;
        let elapsed_ms = started.elapsed().as_millis();
        assert_eq!(preview["count"], 25, "exact fixture audience total");
        assert_eq!(preview["profiles_evaluated"], 100);
        println!("bench_smoke preview_ms={elapsed_ms} audience={}", preview["count"]);

        // A missing profile is an explicit not-found error, not an empty page.
        let missing = open_engage_engine::identity::get_profile_view(
            &db.pool,
            &keys,
            "usr_missing",
            false,
            None,
        )
        .await;
        assert!(matches!(missing, Err(IdentityError::ProfileNotFound)));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

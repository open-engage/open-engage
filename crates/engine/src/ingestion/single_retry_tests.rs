use super::*;
use serde_json::json;

type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

fn test_keys(kdl: sqlx::PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3u8; 32],
        master_key: vec![7u8; 32],
        kdl,
    }
}

async fn install_fail_once_trigger(pool: &sqlx::PgPool) -> BoxErr {
    for sql in [
        "CREATE SEQUENCE public.oe_single_retry_seq",
        "CREATE FUNCTION public.oe_single_retry_fail_once() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF nextval('public.oe_single_retry_seq') = 1 THEN \
             RAISE EXCEPTION 'forced serialization failure' USING ERRCODE = '40001'; \
           END IF; \
           RETURN NEW; \
         END \
         $$",
        "CREATE TRIGGER oe_single_retry_fail_once BEFORE INSERT ON events.events \
         FOR EACH ROW EXECUTE FUNCTION public.oe_single_retry_fail_once()",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    Ok(())
}

async fn usage_totals(
    pool: &sqlx::PgPool,
) -> std::result::Result<Vec<(String, String, i64)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT counter_key, bucket_kind, COALESCE(SUM(value), 0)::bigint \
         FROM app.usage_counters \
         GROUP BY counter_key, bucket_kind \
         ORDER BY counter_key, bucket_kind",
    )
    .fetch_all(pool)
    .await
}

#[tokio::test]
async fn retryable_record_failure_charges_quota_once() -> BoxErr {
    let db = open_engage_testkit::TestDb::fresh().await?;
    let keys = test_keys(db.pool.clone());
    install_fail_once_trigger(&db.pool).await?;

    let raw = json!({
        "userId": "u_retry",
        "event": "order_completed",
        "messageId": "m-retry-1",
        "properties": {"sku": "SKU-1"}
    });
    let ack = ingest_single(&db.pool, &keys, CallType::Track, &raw).await?;
    assert_eq!(ack.status, 200);
    assert!(ack.accepted);

    let (events,): (i64,) =
        sqlx::query_as("SELECT count(*)::bigint FROM events.events WHERE message_id = 'm-retry-1'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(events, 1);

    let totals = usage_totals(&db.pool).await?;
    let expected: Vec<(String, String, i64)> = vec![
        ("ingest.bytes".to_string(), "1s".to_string(), 99),
        ("ingest.events".to_string(), "1h".to_string(), 1),
        ("ingest.events".to_string(), "1m".to_string(), 1),
        ("ingest.events".to_string(), "1s".to_string(), 1),
        ("ingest.events.committed".to_string(), "1m".to_string(), 1),
        ("rl.ingest.single".to_string(), "1m".to_string(), 1),
        ("rl.ingest.single".to_string(), "1s".to_string(), 1),
    ];
    assert_eq!(totals, expected);
    db.teardown().await?;
    Ok(())
}

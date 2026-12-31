#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! STO-001: transactional event-log append repository tests on disposable
//! PostgreSQL 18 (`testkit`).

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use open_engage_storage::event_log::{
    AppendDisposition, AppendLimits, AppendRejectCode, EventLogRepo, PgEventLogRepo, PreparedEvent,
    DEFAULT_MAX_CHUNK_BYTES, DEFAULT_MAX_CHUNK_ROWS,
};
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn prepared(
    event_id: Uuid,
    occurred_at: DateTime<Utc>,
    user_id: &str,
    event_type: &str,
    properties: Value,
    message_id: Option<&str>,
    hash_byte: u8,
) -> PreparedEvent {
    PreparedEvent {
        occurred_at,
        event_id,
        user_id: user_id.to_string(),
        event_type: event_type.to_string(),
        properties,
        message_id: message_id.map(str::to_string),
        anonymous_id: None,
        source: "http".to_string(),
        content_version: 1,
        content_hash: [hash_byte; 32],
    }
}

async fn count(pool: &PgPool, sql: &str, bind: Option<&str>) -> Result<i64, sqlx::Error> {
    match bind {
        Some(value) => sqlx::query_scalar(sql).bind(value).fetch_one(pool).await,
        None => sqlx::query_scalar(sql).fetch_one(pool).await,
    }
}

async fn seed_event_forward_flow(pool: &PgPool) -> TestResult {
    let conn_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_connections \
           (provider, name, credentials_ciphertext, credentials_nonce) \
         VALUES ('meta', 'sto001 meta', $1, $2) RETURNING connection_id",
    )
    .bind(vec![1u8; 16])
    .bind(vec![2u8; 12])
    .fetch_one(pool)
    .await?;
    let flow_id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.connector_flows \
           (connection_id, name, kind, status, target) \
         VALUES ($1, 'sto001 forward', 'event_forward', 'active', $2) \
         RETURNING flow_id",
    )
    .bind(conn_id)
    .bind(json!({"event_names": ["order_completed"]}))
    .fetch_one(pool)
    .await?;
    assert!(!flow_id.is_nil());
    Ok(())
}

#[test]
fn append_limits_are_bounded_and_configurable() {
    let defaults = AppendLimits::default();
    assert_eq!(defaults.max_rows(), DEFAULT_MAX_CHUNK_ROWS);
    assert_eq!(defaults.max_bytes(), DEFAULT_MAX_CHUNK_BYTES);
    assert_eq!(DEFAULT_MAX_CHUNK_ROWS, 250);
    assert_eq!(DEFAULT_MAX_CHUNK_BYTES, 512_000);

    let custom = AppendLimits::new(10, 1000).expect("limits within caps are accepted");
    assert_eq!((custom.max_rows(), custom.max_bytes()), (10, 1000));

    let too_many_rows = AppendLimits::new(0, 1000).expect_err("zero rows rejected");
    assert_eq!(too_many_rows.code(), "chunk_row_limit_out_of_range");
    assert!(!too_many_rows.is_retryable());
    let rows_over_cap = AppendLimits::new(DEFAULT_MAX_CHUNK_ROWS + 1, 1000)
        .expect_err("row limit over cap rejected");
    assert_eq!(rows_over_cap.code(), "chunk_row_limit_out_of_range");

    let zero_bytes = AppendLimits::new(1, 0).expect_err("zero bytes rejected");
    assert_eq!(zero_bytes.code(), "chunk_byte_limit_out_of_range");
    let bytes_over_cap = AppendLimits::new(1, DEFAULT_MAX_CHUNK_BYTES + 1)
        .expect_err("byte limit over cap rejected");
    assert_eq!(bytes_over_cap.code(), "chunk_byte_limit_out_of_range");
}

#[tokio::test]
async fn append_chunk_commits_events_dedupe_signals_outbox_and_dirty_atomically() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_event_forward_flow(&db.pool).await?;
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(5);
        let first_id = Uuid::now_v7();
        let second_id = Uuid::now_v7();
        let events = vec![
            prepared(
                first_id,
                base,
                "usr_sto001",
                "order_completed",
                json!({"order_id": "ord_1"}),
                Some("sto001-msg-1"),
                1,
            ),
            prepared(
                second_id,
                base + Duration::seconds(1),
                "usr_sto001",
                "order_completed",
                json!({"order_id": "ord_2"}),
                Some("sto001-msg-2"),
                2,
            ),
        ];

        let mut tx = db.pool.begin().await?;
        let outcome = repo.append_chunk(&mut tx, &events).await?;
        assert_eq!(outcome.accepted, 2);
        assert_eq!(outcome.duplicates, 0);
        assert_eq!(outcome.rejected, 0);
        assert_eq!(outcome.results.len(), 2);
        assert!(outcome
            .results
            .iter()
            .all(|r| r.disposition == AppendDisposition::Accepted));
        tx.commit().await?;

        let ids = vec![first_id, second_id];
        let event_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(event_count, 2);

        let dedupe_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.ingest_dedupe WHERE event_id = ANY($1::uuid[]) \
             AND content_version = 1 AND octet_length(content_hash) = 32",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(dedupe_count, 2);

        let signal_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE event_id = ANY($1::uuid[]) \
             AND signal_type = 'event' AND dedupe_key = 'event:' || event_id::text",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(signal_count, 2);
        let payload: Value = sqlx::query_scalar(
            "SELECT payload FROM journeys.journey_signals WHERE event_id = $1",
        )
        .bind(first_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            payload,
            json!({"event_type": "order_completed", "properties": {"order_id": "ord_1"}})
        );

        let dirty = count(
            &db.pool,
            "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = $1 AND reason = 'event'",
            Some("usr_sto001"),
        )
        .await?;
        assert_eq!(dirty, 1);

        let deliveries = count(
            &db.pool,
            "SELECT count(*) FROM delivery.connector_deliveries WHERE subject_id = $1",
            Some("usr_sto001"),
        )
        .await?;
        assert_eq!(deliveries, 2);
        let jobs = count(
            &db.pool,
            "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver'",
            None,
        )
        .await?;
        assert_eq!(jobs, 2);

        let outbox_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested' \
             AND dedupe_key = ANY($1::text[])",
        )
        .bind(vec![
            format!("event:{first_id}"),
            format!("event:{second_id}"),
        ])
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(outbox_count, 2);
        let outbox_payload: Value = sqlx::query_scalar(
            "SELECT payload FROM ops.outbox WHERE topic = 'event.ingested' AND dedupe_key = $1",
        )
        .bind(format!("event:{first_id}"))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            outbox_payload["event_id"],
            json!(first_id.to_string())
        );
        assert_eq!(outbox_payload["user_id"], json!("usr_sto001"));
        assert_eq!(outbox_payload["event_type"], json!("order_completed"));
        assert_eq!(outbox_payload["source"], json!("http"));
        let outbox_occurred = DateTime::parse_from_rfc3339(
            outbox_payload["occurred_at"]
                .as_str()
                .expect("outbox occurred_at string"),
        )?
        .with_timezone(&Utc);
        assert_eq!(
            outbox_occurred.timestamp_micros(),
            base.timestamp_micros()
        );
        assert!(outbox_payload.get("properties").is_none());

        // Duplicate replay: same chunk returns Duplicate for every record and
        // writes no second event, dedupe, signal, dirty marker, outbox row or job.
        let mut replay = db.pool.begin().await?;
        let replay_outcome = repo.append_chunk(&mut replay, &events).await?;
        assert_eq!(replay_outcome.accepted, 0);
        assert_eq!(replay_outcome.duplicates, 2);
        assert_eq!(replay_outcome.rejected, 0);
        assert!(replay_outcome
            .results
            .iter()
            .all(|r| r.disposition == AppendDisposition::Duplicate));
        replay.commit().await?;

        let after_event_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(after_event_count, 2);
        let after_signal_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(after_signal_count, 2);
        assert_eq!(deliveries, 2);
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM delivery.connector_deliveries WHERE subject_id = $1",
                Some("usr_sto001"),
            )
            .await?,
            2
        );
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver'",
                None,
            )
            .await?,
            2
        );
        assert_eq!(
            count(
                &db.pool,
                "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested'",
                None,
            )
            .await?,
            2
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn append_chunk_failure_rolls_back_all_rows_and_sanitizes_error() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_event_forward_flow(&db.pool).await?;
        sqlx::raw_sql(
            "CREATE FUNCTION public.sto001_fail_dirty() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected dirty failure'; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::raw_sql(
            "CREATE TRIGGER sto001_fail_dirty BEFORE INSERT ON segments.segment_dirty_users \
             FOR EACH ROW EXECUTE FUNCTION public.sto001_fail_dirty()",
        )
        .execute(&db.pool)
        .await?;

        let repo = PgEventLogRepo::new();
        let event = prepared(
            Uuid::now_v7(),
            Utc::now() - Duration::minutes(3),
            "usr_sto001_fail",
            "order_completed",
            json!({"sentinel": "SECRET_SENTINEL_SHOULD_NOT_LEAK"}),
            Some("sto001-fail-msg"),
            5,
        );

        let mut tx = db.pool.begin().await?;
        let error = repo
            .append_chunk(&mut tx, std::slice::from_ref(&event))
            .await
            .err()
            .ok_or("injected failure must surface an error")?;
        assert_eq!(error.code(), "append_database_error");
        assert!(!error.is_retryable());
        let rendered = error.to_string();
        assert!(!rendered.contains("SECRET_SENTINEL_SHOULD_NOT_LEAK"));
        assert!(!rendered.contains("injected dirty failure"));

        // Savepoint rollback removed every write made by the failed append and
        // leaves the caller's transaction usable.
        let events_inside: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&mut *tx)
                .await?;
        assert_eq!(events_inside, 0);
        let dedupe_inside: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&mut *tx)
                .await?;
        assert_eq!(dedupe_inside, 0);
        let signals_inside: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_signals WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&mut *tx)
                .await?;
        assert_eq!(signals_inside, 0);
        let deliveries_inside: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.connector_deliveries WHERE subject_id = $1",
        )
        .bind("usr_sto001_fail")
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(deliveries_inside, 0);
        let jobs_inside: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver'",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(jobs_inside, 0);
        let outbox_inside: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested'")
                .fetch_one(&mut *tx)
                .await?;
        assert_eq!(outbox_inside, 0);
        tx.commit().await?;

        sqlx::raw_sql("DROP TRIGGER sto001_fail_dirty ON segments.segment_dirty_users")
            .execute(&db.pool)
            .await?;
        sqlx::raw_sql("DROP FUNCTION public.sto001_fail_dirty()")
            .execute(&db.pool)
            .await?;

        let mut retry = db.pool.begin().await?;
        let outcome = repo
            .append_chunk(&mut retry, std::slice::from_ref(&event))
            .await?;
        assert_eq!(outcome.accepted, 1);
        retry.commit().await?;
        let deliveries_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.connector_deliveries WHERE subject_id = $1",
        )
        .bind("usr_sto001_fail")
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(deliveries_after, 1);
        let outbox_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested' AND dedupe_key = $1",
        )
        .bind(format!("event:{}", event.event_id))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(outbox_after, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn append_chunk_has_no_side_effects_before_commit() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgEventLogRepo::new();
        let event = prepared(
            Uuid::now_v7(),
            Utc::now() - Duration::minutes(2),
            "usr_sto001_uncommitted",
            "page_viewed",
            json!({"path": "/pricing"}),
            None,
            9,
        );
        let mut tx = db.pool.begin().await?;
        let outcome = repo
            .append_chunk(&mut tx, std::slice::from_ref(&event))
            .await?;
        assert_eq!(outcome.accepted, 1);

        let inside: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&mut *tx)
                .await?;
        assert_eq!(inside, 1);
        let outbox_inside: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested' AND dedupe_key = $1",
        )
        .bind(format!("event:{}", event.event_id))
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(outbox_inside, 1);

        tx.rollback().await?;
        let events_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&db.pool)
                .await?;
        let dedupe_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&db.pool)
                .await?;
        let signals_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_signals WHERE event_id = $1")
                .bind(event.event_id)
                .fetch_one(&db.pool)
                .await?;
        let dirty_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = $1",
        )
        .bind("usr_sto001_uncommitted")
        .fetch_one(&db.pool)
        .await?;
        let outbox_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested' AND dedupe_key = $1",
        )
        .bind(format!("event:{}", event.event_id))
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            (
                events_after,
                dedupe_after,
                signals_after,
                dirty_after,
                outbox_after
            ),
            (0, 0, 0, 0, 0)
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn append_chunk_enforces_row_and_byte_bounds_with_stable_codes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(1);

        // Empty chunks are a valid no-op.
        let mut empty_tx = db.pool.begin().await?;
        let empty = repo.append_chunk(&mut empty_tx, &[]).await?;
        assert_eq!(empty, Default::default());
        empty_tx.commit().await?;

        // Row bound: default 250 rows.
        let too_many: Vec<PreparedEvent> = (0..=DEFAULT_MAX_CHUNK_ROWS)
            .map(|index| {
                prepared(
                    Uuid::now_v7(),
                    base + Duration::milliseconds(index as i64),
                    "usr_sto001_bounds",
                    "page_viewed",
                    json!({}),
                    None,
                    (index % 250) as u8,
                )
            })
            .collect();
        let mut tx = db.pool.begin().await?;
        let error = repo
            .append_chunk(&mut tx, &too_many)
            .await
            .err()
            .ok_or("row bound must fail")?;
        assert_eq!(error.code(), "chunk_row_limit_exceeded");
        assert!(!error.is_retryable());
        let count_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE user_id = 'usr_sto001_bounds'",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(count_after, 0);
        // Validation failure touches no SQL, so the transaction stays usable.
        let ok_event = prepared(
            Uuid::now_v7(),
            base,
            "usr_sto001_bounds",
            "page_viewed",
            json!({}),
            None,
            1,
        );
        assert_eq!(repo.append_chunk(&mut tx, &[ok_event]).await?.accepted, 1);
        tx.commit().await?;

        // Byte bound: configurable below the default 512 KB cap.
        let small_repo = PgEventLogRepo::with_limits(
            AppendLimits::new(10, 200).expect("valid custom byte limit"),
        );
        let large = prepared(
            Uuid::now_v7(),
            base,
            "usr_sto001_bytes",
            "page_viewed",
            json!({"pad": "x".repeat(200)}),
            None,
            2,
        );
        let mut tx = db.pool.begin().await?;
        let error = small_repo
            .append_chunk(&mut tx, &[large])
            .await
            .err()
            .ok_or("byte bound must fail")?;
        assert_eq!(error.code(), "chunk_byte_limit_exceeded");
        assert!(!error.is_retryable());
        let count_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE user_id = 'usr_sto001_bytes'",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(count_after, 0);
        let small = prepared(
            Uuid::now_v7(),
            base,
            "usr_sto001_bytes",
            "page_viewed",
            json!({"n": 1}),
            None,
            3,
        );
        assert_eq!(
            small_repo.append_chunk(&mut tx, &[small]).await?.accepted,
            1
        );
        tx.commit().await?;
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn append_chunk_processes_in_deterministic_occurred_at_event_id_order() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        sqlx::raw_sql(
            "CREATE TABLE public.sto001_signal_order (seq bigserial PRIMARY KEY, event_id uuid NOT NULL)",
        )
        .execute(&db.pool)
        .await?;
        sqlx::raw_sql(
            "CREATE FUNCTION public.sto001_record_signal_order() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN INSERT INTO public.sto001_signal_order(event_id) VALUES (NEW.event_id); \
                RETURN NEW; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::raw_sql(
            "CREATE TRIGGER sto001_record_signal_order AFTER INSERT ON journeys.journey_signals \
             FOR EACH ROW EXECUTE FUNCTION public.sto001_record_signal_order()",
        )
        .execute(&db.pool)
        .await?;

        let base = Utc::now() - Duration::minutes(1);
        let id_a = Uuid::from_u128(1);
        let id_c = Uuid::from_u128(3);
        let id_b = Uuid::from_u128(2);
        let events = vec![
            prepared(
                id_b,
                base + Duration::seconds(2),
                "usr_sto001_order",
                "ordered",
                json!({}),
                None,
                1,
            ),
            prepared(
                id_c,
                base,
                "usr_sto001_order",
                "ordered",
                json!({}),
                None,
                2,
            ),
            prepared(
                id_a,
                base,
                "usr_sto001_order",
                "ordered",
                json!({}),
                None,
                3,
            ),
        ];

        let repo = PgEventLogRepo::new();
        let mut tx = db.pool.begin().await?;
        let outcome = repo.append_chunk(&mut tx, &events).await?;
        tx.commit().await?;

        assert_eq!(outcome.accepted, 3);
        let sorted_ids: Vec<Uuid> = outcome.results.iter().map(|r| r.event_id).collect();
        let sorted_inputs: Vec<usize> = outcome.results.iter().map(|r| r.input_index).collect();
        assert_eq!(sorted_ids, vec![id_a, id_c, id_b]);
        assert_eq!(sorted_inputs, vec![2, 1, 0]);

        let inserted: Vec<Uuid> =
            sqlx::query_scalar("SELECT event_id FROM public.sto001_signal_order ORDER BY seq")
                .fetch_all(&db.pool)
                .await?;
        assert_eq!(inserted, vec![id_a, id_c, id_b]);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn concurrent_same_event_id_and_message_id_has_exactly_one_winner() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(1);
        for iteration in 0..4u64 {
            let barrier = Arc::new(Barrier::new(2));
            let event_id = Uuid::now_v7();
            let message_id = format!("sto001-race-{iteration}");
            let event = prepared(
                event_id,
                base + Duration::milliseconds(iteration as i64),
                "usr_sto001_race",
                "page_viewed",
                json!({"iteration": iteration}),
                Some(&message_id),
                7,
            );
            let repo = &repo;
            let pool = &db.pool;
            let run = |barrier: Arc<Barrier>, event: PreparedEvent| async move {
                let mut tx = pool.begin().await?;
                barrier.wait().await;
                let outcome = repo
                    .append_chunk(&mut tx, std::slice::from_ref(&event))
                    .await?;
                tx.commit().await?;
                Ok::<_, Box<dyn std::error::Error>>(outcome)
            };
            let (first, second) =
                tokio::join!(run(barrier.clone(), event.clone()), run(barrier, event));
            let first = first?;
            let second = second?;
            let mut accepted = 0;
            let mut duplicates = 0;
            for disposition in [first.results[0].disposition, second.results[0].disposition] {
                match disposition {
                    AppendDisposition::Accepted => accepted += 1,
                    AppendDisposition::Duplicate => duplicates += 1,
                    other => return Err(format!("unexpected disposition: {other:?}").into()),
                }
            }
            assert_eq!((accepted, duplicates), (1, 1));

            let events: i64 =
                sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                    .bind(event_id)
                    .fetch_one(&db.pool)
                    .await?;
            let dedupe: i64 =
                sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe WHERE event_id = $1")
                    .bind(event_id)
                    .fetch_one(&db.pool)
                    .await?;
            let signals: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM journeys.journey_signals WHERE event_id = $1",
            )
            .bind(event_id)
            .fetch_one(&db.pool)
            .await?;
            let outbox: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested' AND dedupe_key = $1",
            )
            .bind(format!("event:{event_id}"))
            .fetch_one(&db.pool)
            .await?;
            assert_eq!((events, dedupe, signals, outbox), (1, 1, 1, 1));
        }
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn concurrent_message_id_race_returns_winner_event_id_to_loser() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(1);
        let barrier = Arc::new(Barrier::new(2));
        let message_id = "sto001-message-race";
        let first_id = Uuid::now_v7();
        let second_id = Uuid::now_v7();
        let first_event = prepared(
            first_id,
            base,
            "usr_sto001_message_race",
            "page_viewed",
            json!({"side": "a"}),
            Some(message_id),
            9,
        );
        let second_event = prepared(
            second_id,
            base + Duration::milliseconds(1),
            "usr_sto001_message_race",
            "page_viewed",
            json!({"side": "a"}),
            Some(message_id),
            9,
        );
        let repo = &repo;
        let pool = &db.pool;
        let run = |barrier: Arc<Barrier>, event: PreparedEvent| async move {
            let mut tx = pool.begin().await?;
            barrier.wait().await;
            let outcome = repo
                .append_chunk(&mut tx, std::slice::from_ref(&event))
                .await?;
            tx.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(outcome)
        };
        let (first, second) = tokio::join!(
            run(barrier.clone(), first_event.clone()),
            run(barrier, second_event.clone())
        );
        let first = first?;
        let second = second?;
        let winner_id = match (first.results[0].disposition, second.results[0].disposition) {
            (AppendDisposition::Accepted, AppendDisposition::Duplicate) => first_id,
            (AppendDisposition::Duplicate, AppendDisposition::Accepted) => second_id,
            (a, b) => return Err(format!("unexpected dispositions: {a:?}, {b:?}").into()),
        };
        let loser_id = if winner_id == first_id {
            second_id
        } else {
            first_id
        };
        for result in [&first.results[0], &second.results[0]] {
            assert_eq!(result.event_id, winner_id);
            assert_eq!(result.input_index, 0);
        }

        let ids = vec![first_id, second_id];
        let events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        let dedupe: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.ingest_dedupe WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        let signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&ids)
        .fetch_one(&db.pool)
        .await?;
        let loser_events: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                .bind(loser_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!((events, dedupe, signals, loser_events), (1, 1, 1, 0));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn concurrent_conflicting_fingerprint_rejects_loser_with_id_conflict() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(1);
        let barrier = Arc::new(Barrier::new(2));
        let event_id = Uuid::now_v7();
        let message_id = "sto001-conflict-race";
        let first_event = prepared(
            event_id,
            base,
            "usr_sto001_conflict",
            "order_completed",
            json!({"version": "a"}),
            Some(message_id),
            11,
        );
        let second_event = prepared(
            event_id,
            base,
            "usr_sto001_conflict",
            "order_completed",
            json!({"version": "b"}),
            Some(message_id),
            22,
        );
        let repo = &repo;
        let pool = &db.pool;
        let run = |barrier: Arc<Barrier>, event: PreparedEvent| async move {
            let mut tx = pool.begin().await?;
            barrier.wait().await;
            let outcome = repo
                .append_chunk(&mut tx, std::slice::from_ref(&event))
                .await?;
            tx.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(outcome)
        };
        let (first, second) = tokio::join!(
            run(barrier.clone(), first_event.clone()),
            run(barrier, second_event.clone())
        );
        let first = first?;
        let second = second?;
        let first_disposition = first.results[0].disposition;
        let second_disposition = second.results[0].disposition;
        let winner_hash = match (first_disposition, second_disposition) {
            (
                AppendDisposition::Accepted,
                AppendDisposition::Rejected(AppendRejectCode::IdConflict),
            ) => [11u8; 32],
            (
                AppendDisposition::Rejected(AppendRejectCode::IdConflict),
                AppendDisposition::Accepted,
            ) => [22u8; 32],
            other => return Err(format!("unexpected dispositions: {other:?}").into()),
        };

        let stored_hash: Vec<u8> =
            sqlx::query_scalar("SELECT content_hash FROM events.ingest_dedupe WHERE event_id = $1")
                .bind(event_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(stored_hash, winner_hash);
        let events: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                .bind(event_id)
                .fetch_one(&db.pool)
                .await?;
        let signals: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_signals WHERE event_id = $1")
                .bind(event_id)
                .fetch_one(&db.pool)
                .await?;
        let dirty: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = $1",
        )
        .bind("usr_sto001_conflict")
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((events, signals, dirty), (1, 1, 1));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn append_chunk_classifies_constraint_and_transient_errors_without_leaking_detail(
) -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(1);
        let invalid = prepared(
            Uuid::now_v7(),
            base,
            "usr_sto001_codes",
            "Bad Type",
            json!({"secret": "SECRET_CODE_SENTINEL"}),
            None,
            1,
        );
        let mut tx = db.pool.begin().await?;
        let error = repo
            .append_chunk(&mut tx, std::slice::from_ref(&invalid))
            .await
            .err()
            .ok_or("check constraint violation must fail")?;
        assert_eq!(error.code(), "append_constraint_violation");
        assert!(!error.is_retryable());
        assert!(!error.to_string().contains("SECRET_CODE_SENTINEL"));
        let invalid_dedupe: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.ingest_dedupe WHERE event_id = $1")
                .bind(invalid.event_id)
                .fetch_one(&mut *tx)
                .await?;
        assert_eq!(invalid_dedupe, 0);

        // Savepoint rollback leaves the caller's transaction usable.
        let valid = prepared(
            Uuid::now_v7(),
            base,
            "usr_sto001_codes",
            "page_viewed",
            json!({}),
            None,
            2,
        );
        let outcome = repo
            .append_chunk(&mut tx, std::slice::from_ref(&valid))
            .await?;
        assert_eq!(outcome.accepted, 1);
        tx.commit().await?;

        sqlx::raw_sql(
            "CREATE TABLE public.sto001_error_code (code text NOT NULL); \
             INSERT INTO public.sto001_error_code (code) VALUES ('40001')",
        )
        .execute(&db.pool)
        .await?;
        sqlx::raw_sql(
            "CREATE FUNCTION public.sto001_raise_configured() RETURNS trigger LANGUAGE plpgsql AS \
             $$ DECLARE err text; \
                BEGIN SELECT code INTO err FROM public.sto001_error_code LIMIT 1; \
                RAISE EXCEPTION 'injected transient failure' USING ERRCODE = err; END $$",
        )
        .execute(&db.pool)
        .await?;
        sqlx::raw_sql(
            "CREATE TRIGGER sto001_raise_configured BEFORE INSERT ON segments.segment_dirty_users \
             FOR EACH ROW EXECUTE FUNCTION public.sto001_raise_configured()",
        )
        .execute(&db.pool)
        .await?;
        for code in ["40001", "08006", "53200", "57P01"] {
            sqlx::query("UPDATE public.sto001_error_code SET code = $1")
                .bind(code)
                .execute(&db.pool)
                .await?;
            let transient = prepared(
                Uuid::now_v7(),
                base,
                "usr_sto001_transient",
                "page_viewed",
                json!({}),
                None,
                3,
            );
            let mut tx = db.pool.begin().await?;
            let error = repo
                .append_chunk(&mut tx, std::slice::from_ref(&transient))
                .await
                .err()
                .ok_or("transient failure must fail")?;
            assert_eq!(error.code(), "append_retryable", "sqlstate {code}");
            assert!(error.is_retryable(), "sqlstate {code}");
            assert!(!error.to_string().contains("injected transient failure"));
            let events_inside: i64 =
                sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = $1")
                    .bind(transient.event_id)
                    .fetch_one(&mut *tx)
                    .await?;
            assert_eq!(events_inside, 0);
            tx.rollback().await?;
        }

        sqlx::raw_sql(
            "DROP TRIGGER sto001_raise_configured ON segments.segment_dirty_users; \
             DROP FUNCTION public.sto001_raise_configured(); \
             DROP TABLE public.sto001_error_code",
        )
        .execute(&db.pool)
        .await?;
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn duplicate_and_conflict_dispositions_follow_event_id_and_message_id_dedupe() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_event_forward_flow(&db.pool).await?;
        let repo = PgEventLogRepo::new();
        let base = Utc::now() - Duration::minutes(1);
        let event_id = Uuid::now_v7();
        let original = prepared(
            event_id,
            base,
            "usr_sto001_dedupe",
            "order_completed",
            json!({"sku": "A"}),
            Some("sto001-dedupe-msg"),
            33,
        );
        let mut tx = db.pool.begin().await?;
        let outcome = repo
            .append_chunk(&mut tx, std::slice::from_ref(&original))
            .await?;
        assert_eq!(outcome.accepted, 1);
        tx.commit().await?;
        let epoch_after_original: i64 = sqlx::query_scalar(
            "SELECT generation FROM segments.segment_user_epochs \
             WHERE user_key=sha256(convert_to($1,'UTF8'))",
        )
        .bind("usr_sto001_dedupe")
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(epoch_after_original, 1);

        let repo = &repo;
        let pool = &db.pool;
        let run = |event: PreparedEvent| async move {
            let mut tx = pool.begin().await?;
            let outcome = repo.append_chunk(&mut tx, &[event]).await?;
            tx.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(outcome)
        };

        // Exact replay -> duplicate, original event_id returned.
        let replay = run(original.clone()).await?;
        assert_eq!(replay.duplicates, 1);
        assert_eq!(replay.results[0].disposition, AppendDisposition::Duplicate);
        assert_eq!(replay.results[0].event_id, event_id);
        assert_eq!(replay.results[0].input_index, 0);

        // Same event_id, different fingerprint -> rejected id_conflict.
        let mut changed = original.clone();
        changed.properties = json!({"sku": "B"});
        changed.content_hash = [44u8; 32];
        let conflict = run(changed).await?;
        assert_eq!(conflict.rejected, 1);
        assert_eq!(
            conflict.results[0].disposition,
            AppendDisposition::Rejected(AppendRejectCode::IdConflict)
        );
        assert_eq!(conflict.results[0].event_id, event_id);
        assert_eq!(conflict.results[0].input_index, 0);
        assert_eq!(AppendRejectCode::IdConflict.as_str(), "id_conflict");

        // Same message_id with a fresh event_id and different content -> rejected
        // with the original committed event_id.
        let message_conflict_id = Uuid::now_v7();
        let mut message_conflict = original.clone();
        message_conflict.event_id = message_conflict_id;
        message_conflict.content_hash = [55u8; 32];
        let conflict = run(message_conflict).await?;
        assert_eq!(conflict.rejected, 1);
        assert_eq!(
            conflict.results[0].disposition,
            AppendDisposition::Rejected(AppendRejectCode::IdConflict)
        );
        assert_eq!(conflict.results[0].event_id, event_id);
        assert_eq!(conflict.results[0].input_index, 0);

        // Same message_id with a fresh event_id and identical fingerprint -> duplicate
        // with the original committed event_id.
        let message_dup_id = Uuid::now_v7();
        let mut message_dup = original.clone();
        message_dup.event_id = message_dup_id;
        let duplicate = run(message_dup).await?;
        assert_eq!(duplicate.duplicates, 1);
        assert_eq!(
            duplicate.results[0].disposition,
            AppendDisposition::Duplicate
        );
        assert_eq!(duplicate.results[0].event_id, event_id);
        assert_eq!(duplicate.results[0].input_index, 0);

        let events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE user_id = 'usr_sto001_dedupe'",
        )
        .fetch_one(&db.pool)
        .await?;
        let dedupe: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.ingest_dedupe WHERE message_id = 'sto001-dedupe-msg'",
        )
        .fetch_one(&db.pool)
        .await?;
        let signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE user_id = 'usr_sto001_dedupe'",
        )
        .fetch_one(&db.pool)
        .await?;
        let dirty: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = 'usr_sto001_dedupe'",
        )
        .fetch_one(&db.pool)
        .await?;
        let outbox: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ops.outbox WHERE topic = 'event.ingested' \
             AND payload->>'user_id' = 'usr_sto001_dedupe'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((events, dedupe, signals, dirty, outbox), (1, 1, 1, 1, 1));
        let losers = vec![message_conflict_id, message_dup_id];
        let loser_events: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id = ANY($1::uuid[])")
                .bind(&losers)
                .fetch_one(&db.pool)
                .await?;
        let loser_signals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&losers)
        .fetch_one(&db.pool)
        .await?;
        let loser_dedupe: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.ingest_dedupe WHERE event_id = ANY($1::uuid[])",
        )
        .bind(&losers)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((loser_events, loser_signals, loser_dedupe), (0, 0, 0));
        let deliveries: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.connector_deliveries WHERE subject_id = 'usr_sto001_dedupe'",
        )
        .fetch_one(&db.pool)
        .await?;
        let jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind = 'connector.deliver'",
        )
        .fetch_one(&db.pool)
        .await?;
        let delivered_event_id: String = sqlx::query_scalar(
            "SELECT payload->>'event_id' FROM delivery.connector_deliveries \
             WHERE subject_id = 'usr_sto001_dedupe'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((deliveries, jobs), (1, 1));
        assert_eq!(delivered_event_id, event_id.to_string());
        let epoch_after_duplicates: i64 = sqlx::query_scalar(
            "SELECT generation FROM segments.segment_user_epochs \
             WHERE user_key=sha256(convert_to($1,'UTF8'))",
        )
        .bind("usr_sto001_dedupe")
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(epoch_after_duplicates, 1);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

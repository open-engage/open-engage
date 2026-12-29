use open_engage_storage::dashboard::{
    CountKind, ProfileFilter, StatusCountKind, count, profiles_index, status_counts,
    usage_projection,
};
use open_engage_testkit::TestDb;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn setup_and_segment_suggestions_follow_live_evidence() -> TestResult {
    use open_engage_engine::ingestion::PII_KEYS;
    use open_engage_storage::dashboard::{segment_catalog, setup_progress};
    use serde_json::json;

    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let pool = &db.pool;
        assert_eq!(
            setup_progress(pool, 30).await?,
            json!({
                "profile":false,"event":false,"segment":false,"audience_ready":false,
                "journey":false,"journey_published":false,"connector_ready":false,
                "destination_ready":false,"first_delivery":false,"activation":false,
                "segment_pending":false,"segment_failed":false
            })
        );
        sqlx::query("INSERT INTO identity.profiles(user_id,attributes) VALUES ('u', $1)")
            .bind(json!({"company":{"tier":"gold","email":"secret"},"invalid-key":1,"Age":12}))
            .execute(pool)
            .await?;
        sqlx::query(
            "INSERT INTO events.events(occurred_at,event_id,user_id,type,properties) VALUES
            (now(),uuidv7(),'u','ordered',$1), (now(),uuidv7(),'u','visited','{}'),
            (now() - interval '31 days',uuidv7(),'u','expired','{}'),
            (now() + interval '1 day',uuidv7(),'u','future','{}')",
        )
        .bind(json!({"item":{"amount":123,"Phone":"secret"},"Email":"private"}))
        .execute(pool)
        .await?;
        assert_eq!(
            segment_catalog(pool, 30, &PII_KEYS).await?,
            json!({
                "attributes":["Age","company.tier"], "events":["ordered","visited"],
                "properties":{"ordered":["item.amount"], "visited":[]}
            })
        );
        assert_eq!(
            setup_progress(pool, 30).await?,
            json!({
                "profile":true,"event":true,"segment":false,"audience_ready":false,
                "journey":false,"journey_published":false,"connector_ready":false,
                "destination_ready":false,"first_delivery":false,"activation":false,
                "segment_pending":false,"segment_failed":false
            })
        );
        let journey_id: Uuid =
            sqlx::query_scalar("INSERT INTO journeys.journey_defs(name) VALUES ('Welcome') RETURNING journey_id")
                .fetch_one(pool)
                .await?;
        sqlx::query(
            "INSERT INTO segments.segment_defs(name,kind,mode,membership_origin,membership_status) \
             VALUES ('Buyers','static','static','list','ready')",
        )
        .execute(pool)
        .await?;
        assert_eq!(
            setup_progress(pool, 30).await?,
            json!({
                "profile":true,"event":true,"segment":true,"audience_ready":false,
                "journey":true,"journey_published":false,"connector_ready":false,
                "destination_ready":false,"first_delivery":false,"activation":false,
                "segment_pending":false,"segment_failed":false
            })
        );
        // A draft journey and empty audience are prepared, not ready/published.
        sqlx::query("UPDATE segments.segment_defs SET member_count=1 WHERE name='Buyers'")
            .execute(pool)
            .await?;
        sqlx::query(
            "INSERT INTO journeys.journey_revisions(journey_id, version, definition, status, validated_at) \
             VALUES ($1, 1, '{}'::jsonb, 'active', now())",
        )
        .bind(journey_id)
        .execute(pool)
        .await?;
        sqlx::query(
            "UPDATE journeys.journey_defs SET status='active', active_version=1 WHERE journey_id=$1",
        )
        .bind(journey_id)
        .execute(pool)
        .await?;
        let ready = setup_progress(pool, 30).await?;
        assert_eq!(ready["audience_ready"], json!(true));
        assert_eq!(ready["journey_published"], json!(true));
        assert_eq!(ready["activation"], json!(false));
        // A successful destination test proves a sending path without forcing a send.
        sqlx::query(
            "INSERT INTO delivery.destinations \
             (name,endpoint_url,signing_secret_ciphertext,signing_secret_nonce,event_types,last_test_status) \
             VALUES ('Hook','https://example.test/hook','\\x00'::bytea,'\\x000000000000000000000000'::bytea,ARRAY['journey.entered'],'delivered')",
        )
        .execute(pool)
        .await?;
        let active = setup_progress(pool, 30).await?;
        assert_eq!(active["destination_ready"], json!(true));
        assert_eq!(active["activation"], json!(true));
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn dashboard_reads_cover_empty_populated_pagination_and_failures() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let counts = open_engage_storage::dashboard::overview_counts(&db.pool).await?;
        assert_eq!(
            (counts.segments, counts.journeys, counts.destinations),
            (0, 0, 0)
        );
        assert!(counts.sends_by_status.is_empty());
        assert!(counts.outbound_by_status.is_empty());

        let empty = profiles_index(
            &db.pool,
            &ProfileFilter {
                limit: 2,
                offset: 0,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(empty.total, 0);
        assert!(empty.rows.is_empty());
        assert!(!empty.has_more);
        assert_eq!(usage_projection(&db.pool).await?.profiles_total, 0);

        let ids: Vec<String> = (0..3)
            .map(|_| format!("usr_{}", Uuid::now_v7().simple()))
            .collect();
        for (i, id) in ids.iter().enumerate() {
            sqlx::query(
                "INSERT INTO identity.profiles(user_id, attributes, last_seen_at) \
                 VALUES ($1, $2, clock_timestamp() - make_interval(secs => $3))",
            )
            .bind(id)
            .bind(serde_json::json!({"plan": if i == 0 { "pro" } else { "free" }}))
            .bind((i as i64) * 10)
            .execute(&db.pool)
            .await?;
        }
        sqlx::query(
            "INSERT INTO identity.identifiers(identifier_type, value, user_id) \
             VALUES ('external_id', 'ext_1', $1)",
        )
        .bind(&ids[0])
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "INSERT INTO identity.consents(user_id, channel, purpose, status, occurred_at) \
             VALUES ($1, 'email', 'marketing', 'granted', clock_timestamp())",
        )
        .bind(&ids[0])
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "INSERT INTO events.events(occurred_at, event_id, user_id, type) \
             VALUES (clock_timestamp(), $1, $2, 'order_completed')",
        )
        .bind(Uuid::now_v7())
        .bind(&ids[0])
        .execute(&db.pool)
        .await?;

        let first = profiles_index(
            &db.pool,
            &ProfileFilter {
                limit: 2,
                offset: 0,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(first.total, 3);
        assert_eq!(first.rows.len(), 2);
        assert!(first.has_more);
        assert_eq!(first.rows[0].user_id, ids[0]);
        assert_eq!(
            first.rows[0].identifier_types,
            vec!["external_id".to_string()]
        );
        assert_eq!(first.rows[0].consents["granted"], 1);
        assert_eq!(first.rows[0].consents["channels"][0], "email");
        assert_eq!(first.rows[0].event_count, 1);

        let second = profiles_index(
            &db.pool,
            &ProfileFilter {
                limit: 2,
                offset: 2,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(second.total, 3);
        assert_eq!(second.rows.len(), 1);
        assert!(!second.has_more);
        assert_eq!(second.rows[0].user_id, ids[2]);

        let filtered = profiles_index(
            &db.pool,
            &ProfileFilter {
                q: Some("pro".to_string()),
                limit: 10,
                offset: 0,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.rows[0].user_id, ids[0]);

        assert_eq!(count(&db.pool, CountKind::OutboundEvents).await?, 0);
        assert!(
            status_counts(&db.pool, StatusCountKind::Sends)
                .await?
                .is_empty()
        );

        sqlx::query("DROP TABLE identity.profiles CASCADE")
            .execute(&db.pool)
            .await?;
        assert!(
            profiles_index(&db.pool, &ProfileFilter::default())
                .await
                .is_err()
        );

        sqlx::query("DROP TABLE app.usage_counters CASCADE")
            .execute(&db.pool)
            .await?;
        assert!(usage_projection(&db.pool).await.is_err());

        sqlx::query("DROP TABLE delivery.send_ledger CASCADE")
            .execute(&db.pool)
            .await?;
        assert!(
            open_engage_storage::dashboard::overview_counts(&db.pool)
                .await
                .is_err()
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

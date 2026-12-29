use open_engage_storage::dashboard::{
    CountKind, ProfileFilter, StatusCountKind, count, profiles_index, status_counts,
    usage_projection,
};
use open_engage_testkit::TestDb;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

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

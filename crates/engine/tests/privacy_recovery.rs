#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_storage::security as store;
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn retention_reclaims_expired_claim_and_fences_completion() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let job_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO delivery.jobs (job_id, kind, payload, due_at, status) \
             VALUES ($1, 'retention.purge', '{}'::jsonb, clock_timestamp(), 'pending')",
        )
        .bind(job_id)
        .execute(&db.pool)
        .await?;

        let first = store::claim_retention_job(&db.pool)
            .await?
            .expect("first claim");
        assert_eq!(first.job_id, job_id);
        assert!(store::claim_retention_job(&db.pool).await?.is_none());
        sqlx::query(
            "UPDATE delivery.jobs SET lease_until = clock_timestamp() - interval '1 second' \
             WHERE job_id = $1",
        )
        .bind(job_id)
        .execute(&db.pool)
        .await?;
        let second = store::claim_retention_job(&db.pool)
            .await?
            .expect("expired claim recovered");
        assert_ne!(first.lease_id, second.lease_id);

        assert!(
            !store::complete_job(&db.pool, job_id, first.lease_id, &json!({"ok": false})).await?
        );
        let status: String =
            sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id = $1")
                .bind(job_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(status, "processing");
        assert!(
            store::complete_job(&db.pool, job_id, second.lease_id, &json!({"ok": true})).await?
        );
        let (status, stored): (String, serde_json::Value) =
            sqlx::query_as("SELECT status, result FROM delivery.jobs WHERE job_id = $1")
                .bind(job_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(status, "completed");
        assert_eq!(stored, json!({"ok": true}));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn interrupted_erasure_step_is_reclaimed_and_saga_completes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_resume', '{}')")
            .execute(&db.pool)
            .await?;
        let (request, _steps) =
            open_engage_engine::security::create_erasure(&db.pool, "api_key:test", "usr_resume", "user_request")
                .await?;
        let first_step = sqlx::query_scalar::<_, String>(
            "SELECT step_name FROM identity.deletion_request_steps \
             WHERE request_id = $1 ORDER BY step_order LIMIT 1",
        )
        .bind(request.request_id)
        .fetch_one(&db.pool)
        .await?;
        // Simulate a crash after the worker marked the step started.
        let mut conn = db.pool.acquire().await?;
        store::mark_step_started(&mut conn, request.request_id, &first_step)
            .await?;
        drop(conn);
        sqlx::query(
            "UPDATE identity.deletion_request_steps SET started_at = clock_timestamp() - interval '2 minutes' \
             WHERE request_id = $1 AND step_name = $2",
        )
        .bind(request.request_id)
        .bind(&first_step)
        .execute(&db.pool)
        .await?;
        assert_eq!(
            store::next_pending_step(&db.pool).await?.map(|(_, step)| step),
            Some(first_step)
        );

        let export_dir = std::env::temp_dir().join(format!("oe-privacy-recovery-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&export_dir)?;
        let cfg = open_engage_contracts::Config {
            database_url: String::new(),
            master_key: vec![7; 32],
            pii_hash_key: vec![9; 32],
            kdl_dsn: None,
            export_dir: export_dir.to_string_lossy().to_string(),
            http_addr: "127.0.0.1:0".to_string(),
            metrics_public: false,
            allow_insecure_webhooks: false,
        };
        for _ in 0..12 {
            open_engage_engine::security::tick(&db.pool, &cfg).await?;
            if let Some(current) = store::get_request(&db.pool, request.request_id).await? {
                if current.0.status == "completed" {
                    break;
                }
            }
        }
        let finished = store::get_request(&db.pool, request.request_id)
            .await?
            .expect("request row");
        assert_eq!(finished.0.status, "completed", "{:?}", finished.0.error);
        assert!(open_engage_engine::security::verify_audit(&db.pool).await?.ok);
        std::fs::remove_dir_all(&export_dir)?;
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

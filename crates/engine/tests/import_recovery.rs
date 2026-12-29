#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use open_engage_engine::identity::IdentityKeys;
use open_engage_engine::import_engine::presets;
use open_engage_engine::import_engine::{
    create_import, sha256_file, tick_with_runtime, CreateImportInput, ImportRuntime, StagedFile,
    TickOutcome,
};
use open_engage_storage::imports as db;
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const CSV: &[u8] = b"external_id,email,phone,first_name,last_name,country,signup_at,event_name,event_at,sku,price\n\
cust_1,jane@example.com,+905551112233,Jane,Doe,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_1,49.90\n\
cust_2,ali@example.com,+905551112244,Ali,Veli,TR,2026-02-01T09:00:00Z,product_viewed,2026-12-27T10:06:00Z,sku_2,19.50\n";

fn runtime(dir: &std::path::Path, db: &TestDb) -> ImportRuntime {
    ImportRuntime {
        import_dir: dir.to_path_buf(),
        keys: IdentityKeys {
            pii_hash_key: vec![7; 32],
            master_key: vec![9; 32],
            kdl: db.pool.clone(),
        },
        retention_days: 30,
        dry_run_validity_hours: 24,
        max_concurrent: 2,
    }
}

async fn create_job(
    db: &TestDb,
    runtime: &ImportRuntime,
    dir: &std::path::Path,
    name: &str,
    options: serde_json::Value,
) -> Result<db::ImportJob, Box<dyn std::error::Error>> {
    let staging = dir.join(format!("staging-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&staging)?;
    let path = staging.join("row.csv");
    std::fs::write(&path, CSV)?;
    let staged = StagedFile {
        file_name: name.to_string(),
        size_bytes: CSV.len() as i64,
        sha256: sha256_file(&path)?,
        staging_path: path,
        declared_sha256: None,
        raw_sha256: None,
        copy_only: false,
    };
    let job = create_import(
        &db.pool,
        runtime,
        CreateImportInput {
            mapping_bytes: presets::get("generic.csv_profiles_events")
                .expect("preset")
                .as_bytes()
                .to_vec(),
            options,
            files: vec![staged],
            idempotency_key: None,
            created_by: None,
        },
    )
    .await?;
    Ok(job)
}

#[tokio::test]
async fn expired_processing_lease_reclaims_and_exhausted_retries_dead_letter() -> TestResult {
    let db = TestDb::fresh().await?;
    let dir = std::env::temp_dir().join(format!("oe-import-recovery-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&dir)?;
    let runtime = runtime(&dir, &db);
    let result: TestResult = async {
        let dry = create_job(
            &db,
            &runtime,
            &dir,
            "recover.csv",
            json!({"dry_run": true, "sample_rows": 1000}),
        )
        .await?;
        assert_eq!(
            tick_with_runtime(&db.pool, &runtime).await?,
            TickOutcome::Completed(dry.import_id)
        );
        let job = create_job(
            &db,
            &runtime,
            &dir,
            "recover.csv",
            json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
        )
        .await?;
        let queue_id = job.queue_job_id.expect("queue job id");
        sqlx::query(
            "UPDATE delivery.jobs SET status='processing', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second', attempt=1 WHERE job_id=$1",
        )
        .bind(queue_id)
        .execute(&db.pool)
        .await?;

        let outcome = tick_with_runtime(&db.pool, &runtime).await?;
        assert_eq!(
            outcome,
            TickOutcome::Completed(job.import_id),
            "reclaimed expired lease"
        );
        let finished = db::get_job(&db.pool, job.import_id)
            .await?
            .expect("job row");
        assert_eq!(finished.state, "completed");
        assert_eq!(finished.rows_ok, 2);
        assert!(finished.rows_read >= 2);
        let queue: (String, i32) =
            sqlx::query_as("SELECT status, attempt FROM delivery.jobs WHERE job_id=$1")
                .bind(queue_id)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(queue, ("completed".to_string(), 2));

        // A live lease must not be stolen.
        let active =
            create_job(&db, &runtime, &dir, "active.csv", json!({"dry_run": true})).await?;
        sqlx::query(
            "UPDATE delivery.jobs SET status='processing', lease_id=uuidv7(), \
             lease_until=clock_timestamp()+interval '60 seconds', attempt=1 WHERE job_id=$1",
        )
        .bind(active.queue_job_id)
        .execute(&db.pool)
        .await?;
        assert!(db::claim_import_job(&db.pool).await?.is_none());
        assert_eq!(
            tick_with_runtime(&db.pool, &runtime).await?,
            TickOutcome::Idle
        );

        // An expired lease at the attempt limit is dead-lettered and fails the job.
        let exhausted = create_job(
            &db,
            &runtime,
            &dir,
            "exhausted.csv",
            json!({"dry_run": true}),
        )
        .await?;
        let exhausted_queue = exhausted.queue_job_id.expect("queue job id");
        sqlx::query(
            "UPDATE delivery.jobs SET status='processing', lease_id=uuidv7(), \
             lease_until=clock_timestamp()-interval '1 second', attempt=max_attempts \
             WHERE job_id=$1",
        )
        .bind(exhausted_queue)
        .execute(&db.pool)
        .await?;
        assert!(db::claim_import_job(&db.pool).await?.is_none());
        let status: String = sqlx::query_scalar("SELECT status FROM delivery.jobs WHERE job_id=$1")
            .bind(exhausted_queue)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(status, "dead");
        let failed = db::get_job(&db.pool, exhausted.import_id)
            .await?
            .expect("job row");
        assert_eq!(failed.state, "failed");
        assert_eq!(
            failed.last_error.as_ref().and_then(|e| e["code"].as_str()),
            Some("import_worker_attempts_exhausted")
        );
        Ok(())
    }
    .await;
    std::fs::remove_dir_all(&dir)?;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

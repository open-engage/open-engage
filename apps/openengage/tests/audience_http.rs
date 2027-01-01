use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::process::Command;

type TestResult<T = ()> = anyhow::Result<T>;

fn command(db: &TestDb, origin: &str) -> Command {
    use base64::Engine;
    let mut command = Command::new(env!("CARGO_BIN_EXE_openengage"));
    command
        .kill_on_drop(true)
        .env("DATABASE_URL", db.url())
        .env("OPENENGAGE_DATABASE_URL", db.url())
        .env("APP_ENV", "local")
        .env("OPENENGAGE_RAW_RETENTION_DAYS", "30")
        .env("APP_URL", origin)
        .env(
            "APP_KEY",
            format!(
                "base64:{}",
                base64::engine::general_purpose::STANDARD.encode([7; 32])
            ),
        )
        .env(
            "OPENENGAGE_MASTER_KEY",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([8; 32]),
        )
        .env(
            "PII_HASH_KEY",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([9; 32]),
        )
        .env("OPENENGAGE_KDL_DSN", "")
        .env("SESSION_DRIVER", "cookie");
    command
}

async fn wait_ready(
    client: &reqwest::Client,
    origin: &str,
    key: &str,
    id: &str,
) -> TestResult<Value> {
    for _ in 0..80 {
        let value: Value = client
            .get(format!("{origin}/v1/segments/{id}"))
            .bearer_auth(key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if value["membership_status"] == "ready" {
            return Ok(value);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(anyhow::anyhow!("segment {id} did not become ready"))
}

#[tokio::test]
async fn previews_are_read_only_and_static_rule_capture_is_frozen() -> TestResult {
    let db = TestDb::empty().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        let status = command(&db, &origin)
            .args(["migrate", "--force"])
            .status()
            .await?;
        anyhow::ensure!(status.success(), "migration failed");
        let owner = accounts::create_user(
            &db.pool,
            "owner@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin = accounts::create_api_key(
            &db.pool,
            "admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;
        let reader = accounts::create_api_key(
            &db.pool,
            "reader",
            &["read".into()],
            owner,
            None,
        )
        .await?;
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
                    && r.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await?;
        for n in 1..=3 {
            sqlx::query(
                "INSERT INTO identity.profiles(user_id,attributes) VALUES ($1,'{\"country\":\"TR\"}'::jsonb)",
            )
            .bind(format!("usr_{n}"))
            .execute(&db.pool)
            .await?;
        }
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});

        // Dynamic preview with estimate=true and rule override must not write.
        let dynamic: Value = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"name":"dynamic","kind":"dynamic","rule":rule}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let dynamic_id = dynamic["segment_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("dynamic segment_id missing"))?
            .to_string();
        let ready = wait_ready(&client, &origin, &reader.raw_key, &dynamic_id).await?;
        assert_eq!(ready["membership_status"], "ready");
        assert_eq!(ready["member_count"], 3);
        assert_eq!(ready["membership_origin"], "dynamic");
        let before = write_counts(&db.pool).await?;
        let preview: Value = client
            .post(format!("{origin}/v1/segments/{dynamic_id}/preview"))
            .bearer_auth(&reader.raw_key)
            .json(&json!({"estimate":true,"limit":2}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(preview["count"], 3);
        assert_eq!(preview["job_id"], Value::Null);
        let overridden: Value = client
            .post(format!("{origin}/v1/segments/{dynamic_id}/preview"))
            .bearer_auth(&reader.raw_key)
            .json(&json!({"rule":rule,"limit":2}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(overridden["count"], 3);
        let draft: Value = client
            .post(format!("{origin}/v1/segments/preview"))
            .bearer_auth(&reader.raw_key)
            .json(&json!({"rule":rule,"limit":2}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(draft["count"], 3);
        assert_eq!(write_counts(&db.pool).await?, before, "preview wrote rows");

        // Static list still accepts CSV.
        let list: Value = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"name":"list","kind":"static"}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(list["membership_origin"], "list");
        assert_eq!(list["membership_status"], "ready");
        let list_id = list["segment_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("list segment_id missing"))?;
        let upload = client
            .post(format!("{origin}/v1/segments/{list_id}/members"))
            .bearer_auth(&admin.raw_key)
            .header("content-type", "text/csv")
            .body("user_id\nusr_1\n")
            .send()
            .await?;
        anyhow::ensure!(upload.status().is_success(), "csv upload status {}", upload.status());

        // Rule-based static creation captures a full frozen snapshot.
        let capture: Value = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"name":"capture","kind":"static","rule":rule}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(capture["kind"], "static");
        assert_eq!(capture["rule"], Value::Null);
        assert_eq!(capture["membership_origin"], "snapshot");
        let capture_id = capture["segment_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("capture segment_id missing"))?
            .to_string();
        let ready_capture = wait_ready(&client, &origin, &reader.raw_key, &capture_id).await?;
        assert_eq!(ready_capture["member_count"], 3);
        assert!(ready_capture["captured_at"].is_string());
        let generated: Value = client
            .post(format!("{origin}/v1/segments/{capture_id}/preview"))
            .bearer_auth(&reader.raw_key)
            .json(&json!({"limit":2}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(generated["count"], 3);
        assert_eq!(generated["count_exact"], true);

        // Frozen snapshot rejects CSV and reconcile.
        let frozen_csv = client
            .post(format!("{origin}/v1/segments/{capture_id}/members"))
            .bearer_auth(&admin.raw_key)
            .header("content-type", "text/csv")
            .body("user_id\nusr_1\n")
            .send()
            .await?;
        let status = frozen_csv.status();
        let body: Value = frozen_csv.json().await?;
        anyhow::ensure!(
            status == 409 && body["code"] == "segment_frozen",
            "frozen csv expected 409 segment_frozen, got {status} {body}"
        );
        let reconcile = client
            .post(format!("{origin}/v1/segments/{capture_id}/reconcile"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({}))
            .send()
            .await?;
        let status = reconcile.status();
        let body: Value = reconcile.json().await?;
        anyhow::ensure!(
            status == 409 && body["code"] == "segment_not_dynamic",
            "static reconcile expected 409 segment_not_dynamic, got {status} {body}"
        );
        server.kill().await?;
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

async fn write_counts(pool: &sqlx::PgPool) -> Result<[i64; 5], sqlx::Error> {
    let mut out = [0i64; 5];
    for (i, sql) in [
        "SELECT count(*) FROM delivery.jobs",
        "SELECT count(*) FROM segments.segment_runs",
        "SELECT count(*) FROM segments.segment_dirty_users",
        "SELECT count(*) FROM journeys.journey_signals",
        "SELECT count(*) FROM segments.segment_membership",
    ]
    .iter()
    .enumerate()
    {
        out[i] = sqlx::query_scalar(sql).fetch_one(pool).await?;
    }
    Ok(out)
}

#[tokio::test]
async fn upgrade_backfills_snapshot_immutability_and_survives_source_delete() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let pool = &db.pool;
        // Simulate a pre-audience-upgrade database by removing the additive
        // columns/tables/trigger, then inserting legacy rows.
        sqlx::query("DROP TRIGGER IF EXISTS profiles_sync_static_identity_move ON identity.profiles")
            .execute(pool)
            .await?;
        sqlx::query("DROP FUNCTION IF EXISTS segments.sync_static_identity_move()")
            .execute(pool)
            .await?;
        sqlx::raw_sql(
            "DROP TABLE segments.segment_user_epochs; \
             DROP TABLE segments.segment_identity_moves; \
             ALTER TABLE segments.segment_snapshots DROP COLUMN capture_kind, DROP COLUMN source_rule; \
             ALTER TABLE segments.segment_defs DROP COLUMN membership_origin, \
               DROP COLUMN membership_status, DROP COLUMN captured_at, DROP COLUMN capture_error;",
        )
        .execute(pool)
        .await?;
        sqlx::query("DELETE FROM app.schema_migrations WHERE version >= 9")
            .execute(pool)
            .await?;
        sqlx::query(
            "INSERT INTO identity.profiles(user_id,attributes) VALUES ('usr_a','{}'::jsonb)",
        )
        .execute(pool)
        .await?;
        let source: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO segments.segment_defs(name,kind,rule,mode,reconciled_at) \
             VALUES ('legacy dynamic','dynamic','{\"type\":\"attribute\",\"attribute\":\"x\",\"op\":\"exists\",\"value\":true}'::jsonb,'incremental',now()) RETURNING segment_id",
        )
        .fetch_one(pool)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_runs(segment_id,run_type,status,rule_version,completed_at) \
             VALUES ($1,'reconcile','completed',1,now())",
        )
        .bind(source)
        .execute(pool)
        .await?;
        let target: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO segments.segment_defs(name,kind,mode) VALUES ('legacy snapshot','static','static') RETURNING segment_id",
        )
        .fetch_one(pool)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_membership(segment_id,user_id,rule_version,source) \
             VALUES ($1,'usr_a',1,'snapshot')",
        )
        .bind(target)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_snapshots(segment_id,target_segment_id,rule_version,status,member_count,completed_at) \
             VALUES ($1,$2,1,'completed',1,now())",
        )
        .bind(source)
        .bind(target)
        .execute(pool)
        .await?;
        let list: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO segments.segment_defs(name,kind,mode) VALUES ('legacy list','static','static') RETURNING segment_id",
        )
        .fetch_one(pool)
        .await?;
        // Legacy orphan snapshot: old source cascade removed the provenance
        // row, but snapshot membership rows survive.
        let orphan: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO segments.segment_defs(name,kind,mode) VALUES ('legacy orphan','static','static') RETURNING segment_id",
        )
        .fetch_one(pool)
        .await?;
        sqlx::query(
            "INSERT INTO segments.segment_membership(segment_id,user_id,rule_version,source) \
             VALUES ($1,'usr_a',1,'snapshot')",
        )
        .bind(orphan)
        .execute(pool)
        .await?;

        // Apply the existing-schema migrator path idempotently twice.
        for _ in 0..2 {
            let _ = open_engage_migrators::up(pool).await?;
        }
        let orphan_seg = open_engage_storage::segments::get_segment(pool, orphan)
            .await?
            .ok_or_else(|| anyhow::anyhow!("orphan snapshot target missing"))?;
        assert_eq!(orphan_seg.membership_origin, "snapshot");
        assert_eq!(orphan_seg.membership_status, "ready");
        assert_eq!(orphan_seg.captured_at, None, "unknown capture time stays unknown");
        assert_eq!(orphan_seg.snapshot_of, None, "unknown source stays unknown");
        assert_eq!(orphan_seg.snapshot_rule_version, None);
        let orphan_csv = open_engage_storage::segments::import_static_members(
            pool,
            orphan,
            1,
            &["usr_a".to_string()],
        )
        .await;
        assert!(orphan_csv
            .err()
            .is_some_and(|e| e.to_string().contains("segment_frozen")));
        let snap = open_engage_storage::segments::get_segment(pool, target)
            .await?
            .ok_or_else(|| anyhow::anyhow!("snapshot target missing"))?;
        assert_eq!(snap.membership_origin, "snapshot");
        assert_eq!(snap.membership_status, "ready");
        assert!(snap.captured_at.is_some());
        assert_eq!(snap.snapshot_of, Some(source));
        let list_seg = open_engage_storage::segments::get_segment(pool, list)
            .await?
            .ok_or_else(|| anyhow::anyhow!("list target missing"))?;
        assert_eq!(list_seg.membership_origin, "list");
        assert_eq!(list_seg.membership_status, "ready");
        let dyn_seg = open_engage_storage::segments::get_segment(pool, source)
            .await?
            .ok_or_else(|| anyhow::anyhow!("dynamic source missing"))?;
        assert_eq!(dyn_seg.membership_origin, "dynamic");
        assert_eq!(dyn_seg.membership_status, "ready");

        // CSV/list compatibility remains, but the backfilled snapshot is frozen.
        let frozen = open_engage_storage::segments::import_static_members(
            pool,
            target,
            1,
            &["usr_a".to_string()],
        )
        .await;
        assert!(frozen
            .err()
            .is_some_and(|e| e.to_string().contains("segment_frozen")));
        open_engage_storage::segments::import_static_members(
            pool,
            list,
            1,
            &["usr_a".to_string()],
        )
        .await?;

        // Deleting the source after upgrade keeps target provenance.
        open_engage_storage::segments::delete_segment(pool, source, "tester").await?;
        let snap = open_engage_storage::segments::get_segment(pool, target)
            .await?
            .ok_or_else(|| anyhow::anyhow!("snapshot after source delete missing"))?;
        assert_eq!(snap.membership_origin, "snapshot");
        assert_eq!(snap.snapshot_of, Some(source));
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn segment_planner_mode_crud_is_validated_and_additive() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        let owner = accounts::create_user(
            &db.pool,
            "owner@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin = accounts::create_api_key(
            &db.pool,
            "admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;
        sqlx::query(
            "INSERT INTO identity.profiles(user_id,attributes) \
             VALUES ('usr_pm_1','{\"country\":\"TR\"}'::jsonb)",
        )
        .execute(&db.pool)
        .await?;
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
                    && r.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});

        let default: Value = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"name":"pm default","kind":"dynamic","rule":rule}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(default["planner_mode"], "inherit");
        let default_id = default["segment_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("default segment_id missing"))?
            .to_string();

        let planned: Value = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({
                "name":"pm planned","kind":"dynamic","rule":rule,"planner_mode":"planned"
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let planned_id = planned["segment_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("planned segment_id missing"))?
            .to_string();
        assert_eq!(planned["planner_mode"], "planned");
        assert_eq!(planned["rule_version"], 1);

        let fetched: Value = client
            .get(format!("{origin}/v1/segments/{planned_id}"))
            .bearer_auth(&admin.raw_key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(fetched["planner_mode"], "planned");
        let listed: Value = client
            .get(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let rows = listed["data"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("segment list data missing"))?;
        assert!(rows.iter().all(|row| row.get("planner_mode").is_some()));
        assert!(rows
            .iter()
            .any(|row| row["segment_id"] == json!(planned_id) && row["planner_mode"] == "planned"));

        let patched: Value = client
            .patch(format!("{origin}/v1/segments/{planned_id}"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"planner_mode":"legacy"}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(patched["planner_mode"], "legacy");
        assert_eq!(
            patched["rule_version"], 1,
            "planner_mode change must not bump rule_version"
        );

        let patched_rule: Value = client
            .patch(format!("{origin}/v1/segments/{planned_id}"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({
                "rule":{"type":"attribute","attribute":"country","op":"eq","value":"US"}
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(patched_rule["planner_mode"], "legacy");
        assert_eq!(patched_rule["rule_version"], 2);

        let bad_create = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({
                "name":"pm bad","kind":"dynamic","rule":rule,"planner_mode":"bogus"
            }))
            .send()
            .await?;
        let bad_status = bad_create.status();
        let bad_body: Value = bad_create.json().await?;
        anyhow::ensure!(
            bad_status == 422
                && bad_body["code"] == "invalid_payload"
                && bad_body["errors"]
                    .as_array()
                    .is_some_and(|errors| errors
                        .iter()
                        .any(|error| error["field"] == "planner_mode")),
            "invalid create planner_mode expected 422 field error, got {bad_status} {bad_body}"
        );

        let bad_patch = client
            .patch(format!("{origin}/v1/segments/{planned_id}"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"planner_mode":"bogus"}))
            .send()
            .await?;
        let bad_patch_status = bad_patch.status();
        let bad_patch_body: Value = bad_patch.json().await?;
        anyhow::ensure!(
            bad_patch_status == 422
                && bad_patch_body["code"] == "invalid_payload"
                && bad_patch_body["errors"]
                    .as_array()
                    .is_some_and(|errors| errors
                        .iter()
                        .any(|error| error["field"] == "planner_mode")),
            "invalid patch planner_mode expected 422 field error, got {bad_patch_status} {bad_patch_body}"
        );

        let preview: Value = client
            .post(format!("{origin}/v1/segments/{planned_id}/preview"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"rule":rule,"limit":2}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(preview["count"], 1);

        let inherited: Value = client
            .patch(format!("{origin}/v1/segments/{default_id}"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"planner_mode":"inherit"}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(inherited["planner_mode"], "inherit");
        server.kill().await?;
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

#[tokio::test]
async fn preview_maps_engine_invalid_input_to_validation_problem() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        let owner = accounts::create_user(
            &db.pool,
            "owner@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin = accounts::create_api_key(
            &db.pool,
            "admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;
        sqlx::query(
            "INSERT INTO identity.profiles(user_id,attributes) \
             VALUES ('usr_pv_err','{\"country\":\"TR\"}'::jsonb)",
        )
        .execute(&db.pool)
        .await?;
        let mut server = command(&db, &origin)
            .env("OPENENGAGE_SEGMENT_PLANNER", "1")
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(r) = client.get(format!("{origin}/readyz")).send().await
                    && r.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});

        let malformed = client
            .post(format!("{origin}/v1/segments/preview"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"rule":{"type":"and","children":[]}}))
            .send()
            .await?;
        let malformed_status = malformed.status();
        let malformed_body: Value = malformed.json().await?;
        anyhow::ensure!(
            malformed_status == 422
                && malformed_body["code"] == "invalid_rule"
                && malformed_body["errors"]
                    .as_array()
                    .is_some_and(|errors| !errors.is_empty()),
            "malformed preview expected 422 invalid_rule, got {malformed_status} {malformed_body}"
        );

        let segment: Value = client
            .post(format!("{origin}/v1/segments"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"name":"preview error mapping","kind":"dynamic","rule":rule}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let segment_id = segment["segment_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("segment_id missing"))?
            .to_string();
        sqlx::query(
            "ALTER TABLE segments.segment_defs DROP CONSTRAINT segment_defs_planner_mode_check",
        )
        .execute(&db.pool)
        .await?;
        sqlx::query("UPDATE segments.segment_defs SET planner_mode='bogus' WHERE segment_id=$1::uuid")
            .bind(&segment_id)
            .execute(&db.pool)
            .await?;

        let preview = client
            .post(format!("{origin}/v1/segments/{segment_id}/preview"))
            .bearer_auth(&admin.raw_key)
            .json(&json!({"rule":rule,"limit":2}))
            .send()
            .await?;
        let preview_status = preview.status();
        let preview_body: Value = preview.json().await?;
        anyhow::ensure!(
            preview_status == 422
                && preview_body["code"] == "invalid_rule"
                && preview_body["title"] == "Invalid Segment Rule"
                && preview_body["errors"].as_array().is_some_and(|errors| errors
                    .iter()
                    .any(|error| error["field"] == "rule" && error["code"] == "invalid_rule")),
            "planned preview invalid mode expected 422 invalid_rule, got {preview_status} {preview_body}"
        );
        server.kill().await?;
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

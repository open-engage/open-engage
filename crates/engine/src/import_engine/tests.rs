use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Acquire, PgPool};
use uuid::Uuid;

use open_engage_storage::imports as db;
use open_engage_storage::imports::ImportJob;

use crate::identity::{IdentKind, IdentityKeys};

use super::*;

use open_engage_testkit::TestDb;

const SAMPLE_CSV: &str = "external_id,email,phone,first_name,last_name,country,signup_at,event_name,event_at,sku,price\n\
cust_1001,Jane.Doe@Example.com,+905551112233,Jane,Doe,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_1,49.90\n\
cust_1002,ali@example.com,+905551112244,Ali,Veli,tr,2026-02-01T09:00:00Z,product_viewed,2026-12-27T10:06:00Z,sku_2,19.50\n\
cust_1003,ayse@example.com,,Ayse,Yilmaz,TR,2026-03-03T10:00:00Z,internal_test_event,2026-12-27T10:07:00Z,,\n\
cust_1004,mehmet@example.com,+905551112266,Mehmet,Kaya,TR,2026-04-04T11:00:00Z,order_completed,2026-12-27T10:08:00Z,sku_3,99.00\n\
cust_1005,zeynep@example.com,+905551112277,Zeynep,Demir,TR,2026-05-05T12:00:00Z,order_completed,not-a-date,sku_4,10.00\n\
,,,Ghost,User,TR,2026-06-06T13:00:00Z,product_viewed,2026-12-27T10:09:00Z,sku_5,5.00\n\
cust_1007,invalid-email,+905551112299,Can,Sever,TR,2026-07-07T14:00:00Z,product_viewed,2026-12-27T10:10:00Z,sku_6,7.50\n\
cust_1008,canan@example.com,+905551112300,Canan,Ozturk,TR,2026-08-08T15:00:00Z,order_completed,2026-12-27T10:11:00Z,sku_7,25.00\n";

fn runtime(dir: &Path, kdl: PgPool) -> ImportRuntime {
    ImportRuntime {
        import_dir: dir.to_path_buf(),
        keys: IdentityKeys {
            pii_hash_key: vec![7u8; 32],
            master_key: vec![9u8; 32],
            kdl,
        },
        retention_days: 30,
        dry_run_validity_hours: 24,
        max_concurrent: 2,
    }
}

struct Fx {
    db: TestDb,
    rt: ImportRuntime,
    dir: PathBuf,
}

async fn fx() -> Fx {
    let db = TestDb::fresh()
        .await
        .expect("create migrated test database");
    let dir = std::env::temp_dir().join(format!("oe-import-test-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let rt = runtime(&dir, db.pool.clone());
    Fx { db, rt, dir }
}

async fn stage(fx: &Fx, files: &[(&str, &[u8])]) -> Vec<StagedFile> {
    let staging = fx.dir.join(format!("staging-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&staging).unwrap();
    let mut out = Vec::new();
    for (i, (name, bytes)) in files.iter().enumerate() {
        let path = staging.join(format!("{i}.bin"));
        std::fs::write(&path, bytes).unwrap();
        out.push(StagedFile {
            file_name: name.to_string(),
            size_bytes: bytes.len() as i64,
            sha256: hex::encode(Sha256::digest(bytes)),
            staging_path: path,
            declared_sha256: None,
            raw_sha256: None,
            copy_only: false,
        });
    }
    out
}

async fn make_job(
    fx: &Fx,
    mapping_yaml: &str,
    files: &[(&str, &[u8])],
    options: Value,
) -> Result<ImportJob, ImportError> {
    let files = stage(fx, files).await;
    create_import(
        &fx.db.pool,
        &fx.rt,
        CreateImportInput {
            mapping_bytes: mapping_yaml.as_bytes().to_vec(),
            options,
            files,
            idempotency_key: None,
            created_by: None,
        },
    )
    .await
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    match sqlx::query_as::<_, (i64,)>(sql).fetch_optional(pool).await {
        Ok(Some((n,))) => n,
        _ => -1,
    }
}

fn generic_csv_mapping() -> &'static str {
    presets::get("generic.csv_profiles_events").unwrap()
}

async fn run_sample_real(fx: &Fx) -> (ImportJob, ImportJob) {
    let dry = make_job(
        fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": true, "sample_rows": 1000}),
    )
    .await
    .unwrap();
    let _ = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    let dry = db::get_job(&fx.db.pool, dry.import_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dry.state, "completed");
    let real = make_job(
        fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
    )
    .await
    .unwrap();
    let _ = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    let real = db::get_job(&fx.db.pool, real.import_id)
        .await
        .unwrap()
        .unwrap();
    (dry, real)
}

// ------------------------------------------------------------------ unit

#[test]
fn worked_example_event_ids_match_spec() {
    assert_eq!(SAMPLE_CSV.len(), 1027);
    assert_eq!(
        hex::encode(Sha256::digest(SAMPLE_CSV.as_bytes())),
        "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f"
    );
    let sha = "20dd760e5a73d0ea3f273b0436afe56b49a19f63256b61e5121370bb74c7470f";
    let cases: [(i64, &str, &str); 4] = [
        (
            1,
            "2026-12-27T10:05:00Z",
            "01a2b6f5-ece0-722a-875c-3a55f0049aba",
        ),
        (
            2,
            "2026-12-27T10:06:00Z",
            "01a2b6f6-d740-7f39-9237-ff8c3ae5d366",
        ),
        (
            4,
            "2026-12-27T10:08:00Z",
            "01a2b6f8-ac00-7da6-be58-9b7c7edb86ef",
        ),
        (
            8,
            "2026-12-27T10:11:00Z",
            "01a2b6fb-6b20-7685-beee-11e99f9a8d0b",
        ),
    ];
    for (row, ts, expected) in cases {
        let material = format!("oe-import-event-v1\ncsv-profiles-and-events\n{sha}\n{row}");
        let occurred = DateTime::parse_from_rfc3339(ts)
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            derive_event_id(occurred, &material).to_string(),
            expected,
            "row {row}"
        );
    }
}

#[test]
fn all_presets_validate() {
    for (name, yaml) in presets::PRESETS {
        let (_json, _m) = parse_and_validate_mapping(yaml.as_bytes())
            .unwrap_or_else(|e| panic!("preset {name} invalid: {e:?}"));
    }
    assert_eq!(presets::names().len(), 3);
    assert!(presets::get("generic/ndjson_identify.yaml").is_some());
}

#[test]
fn dsl_validation_codes() {
    let base = generic_csv_mapping().to_string();
    let check = |yaml: &str, code: &str| {
        let errs = parse_and_validate_mapping(yaml.as_bytes()).unwrap_err();
        assert!(
            errs.iter().any(|e| e.code == code),
            "expected {code} in {errs:?}"
        );
    };
    check(
        &format!("{base}\nbogus_top_key: 1\n"),
        "import_dsl_unknown_field",
    );
    check(
        &base.replace("dsl_version: 1", "dsl_version: 2"),
        "import_dsl_unsupported_version",
    );
    check(
        &base.replace("transforms: [trim]", "transforms: [frobnicate]"),
        "import_dsl_unknown_transform",
    );
    check(
        &base.replace("from: \"$.external_id\"", "from: \"external_id\""),
        "import_dsl_invalid_path",
    );
    check(
        &base.replace("first_name:", "user_id:"),
        "import_dsl_reserved_attribute",
    );
    check(
        &base.replace("type: external_id", "type: carrier_pigeon"),
        "import_dsl_invalid_identifier_type",
    );
    check(
        &base.replace("rows_per_batch: 500", "rows_per_batch: 10"),
        "import_dsl_invalid_chunk_size",
    );
    // PII-in-properties: include * from $ without excluding email.
    let pii_yaml = r#"
dsl_version: 1
source:
  format: ndjson
profile:
  enabled: true
  identifiers:
    - type: email
      from: "$.email"
events:
  enabled: true
  mode: row
  name:
    from: "$.event"
  occurred_at:
    from: "$.ts"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: []
"#;
    check(pii_yaml, "import_dsl_pii_in_properties");
}

#[test]
fn sanitize_and_glob_and_dates() {
    let san = sanitize_file_name("../../etc/passwd");
    assert!(
        !san.contains("..") && !san.starts_with('.') && san.ends_with("etc_passwd"),
        "{san}"
    );
    assert_eq!(sanitize_file_name(""), "file");
    assert!(glob_match("internal_*", "internal_test_event"));
    assert!(!glob_match("internal_*", "order_completed"));
    // auto epoch magnitude rules.
    let v = serde_json::json!(1766841600);
    let dt = parse_date_value(&v, &["auto".into()], None).unwrap();
    assert_eq!(dt.timestamp(), 1766841600);
    let v2 = serde_json::json!(1766841600000i64);
    let dt2 = parse_date_value(&v2, &["auto".into()], None).unwrap();
    assert_eq!(dt2.timestamp(), 1766841600);
    // strptime
    let v3 = Value::String("27/12/2026 10:05".into());
    let dt3 = parse_date_value(&v3, &["strptime".into()], Some("%d/%m/%Y %H:%M")).unwrap();
    assert_eq!(dt3.format("%Y-%m-%d %H:%M").to_string(), "2026-12-27 10:05");
}

// -------------------------------------------------------------------- DB

#[tokio::test]
async fn dry_run_writes_nothing() {
    let fx = fx().await;
    let dry = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": true, "sample_rows": 1000}),
    )
    .await
    .unwrap();
    let out = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    assert_eq!(out, TickOutcome::Completed(dry.import_id));
    let job = db::get_job(&fx.db.pool, dry.import_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "completed");
    assert_eq!(
        job.dry_run_passed,
        Some(true),
        "rows_read={} ok={} err={} filtered={} created={} ing={} errors_by_code={}",
        job.rows_read,
        job.rows_ok,
        job.rows_errored,
        job.events_filtered,
        job.profiles_created,
        job.events_ingested,
        job.errors_by_code
    );
    assert_eq!(job.rows_read, 8);
    assert_eq!(job.rows_ok, 5);
    assert_eq!(job.rows_errored, 3);
    assert_eq!(job.events_filtered, 1);
    assert_eq!(job.profiles_created, 5);
    assert_eq!(job.events_ingested, 4);
    let pool = &fx.db.pool;
    assert_eq!(
        count(pool, "SELECT count(*) FROM identity.profiles").await,
        0
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM identity.identifiers").await,
        0
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM identity.pii_vault").await,
        0
    );
    assert_eq!(count(pool, "SELECT count(*) FROM events.events").await, 0);
    assert_eq!(
        count(pool, "SELECT count(*) FROM events.ingest_dedupe").await,
        0
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM segments.segment_dirty_users").await,
        0
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM app.import_errors").await,
        3
    );
    // DLQ redaction: no raw email anywhere.
    let leaked = count(pool, "SELECT count(*) FROM app.import_errors WHERE raw_row LIKE '%zeynep@example.com%' OR raw_row LIKE '%invalid-email%'").await;
    assert_eq!(leaked, 0);
    let codes: Vec<(String,)> =
        sqlx::query_as("SELECT DISTINCT error_code FROM app.import_errors ORDER BY 1")
            .fetch_all(pool)
            .await
            .unwrap();
    let codes: Vec<String> = codes.into_iter().map(|c| c.0).collect();
    assert_eq!(
        codes,
        vec![
            "import_map_date_parse_failed",
            "import_row_invalid_identifier",
            "import_row_missing_identifier"
        ]
    );
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn real_run_parity_pass_then_delete_fails() {
    let fx = fx().await;
    let (_dry, real) = run_sample_real(&fx).await;
    assert_eq!(real.state, "completed");
    assert_eq!(real.parity_status.as_deref(), Some("pass"));
    assert_eq!(real.events_ingested, 4);
    assert_eq!(real.profiles_created, 5);
    let pool = &fx.db.pool;
    assert_eq!(
        count(
            pool,
            "SELECT count(*) FROM events.events WHERE source='import'"
        )
        .await,
        4
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM segments.segment_dirty_users").await,
        5
    );
    // Backfill suppression: no journey runs/signals/sends.
    assert_eq!(
        count(pool, "SELECT count(*) FROM journeys.journey_runs").await,
        0
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM delivery.send_ledger").await,
        0
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM journeys.journey_signals").await,
        0
    );
    // Vault-only PII: plaintext email nowhere in profiles/identifiers.
    assert_eq!(
        count(
            pool,
            "SELECT count(*) FROM identity.identifiers WHERE value LIKE '%@example.com%'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            pool,
            "SELECT count(*) FROM identity.pii_vault WHERE ciphertext IS NOT NULL"
        )
        .await,
        5
    );

    sqlx::query("DELETE FROM events.events WHERE event_id IN (SELECT event_id FROM events.events WHERE source='import' LIMIT 1)")
            .execute(pool).await.unwrap();
    let report = recompute_and_store_parity(pool, &fx.rt, real.import_id)
        .await
        .unwrap();
    assert_eq!(report["status"], "fail");
    let job = db::get_job(pool, real.import_id).await.unwrap().unwrap();
    assert_eq!(job.parity_status.as_deref(), Some("fail"));
    assert_eq!(job.state, "completed");
    let audit = count(pool, &format!("SELECT count(*) FROM app.audit_log WHERE event_type='import.parity_failed' AND subject_id='{}'", real.import_id)).await;
    assert!(audit >= 1, "parity_failed audit missing");
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn rerun_is_idempotent() {
    let fx = fx().await;
    let (_d1, real1) = run_sample_real(&fx).await;
    assert_eq!(real1.events_ingested, 4);
    let (_d2, real2) = run_sample_real(&fx).await;
    assert_eq!(
        real2.events_ingested, 0,
        "second run must ingest nothing new"
    );
    assert_eq!(real2.events_duplicate, 4);
    assert_eq!(real2.profiles_created, 0);
    assert_eq!(
        real2.profiles_matched, 0,
        "identical rerun rows are unchanged, not matched"
    );
    assert_eq!(real2.rows_skipped, 5);
    assert_eq!(real2.parity_status.as_deref(), Some("pass"));
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
        4
    );
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn pause_resume_checkpoint_no_duplicates() {
    let fx = fx().await;
    let mut nd = String::new();
    for i in 0..300 {
        nd.push_str(&format!(
                "{{\"userId\":\"cust_{i}\",\"event\":\"product_viewed\",\"messageId\":\"msg_{i}\",\"timestamp\":\"2026-12-27T10:05:00Z\",\"properties\":{{\"sku\":\"s{i}\"}}}}\n"
            ));
    }
    let mapping = presets::get("generic.ndjson_track")
        .unwrap()
        .replace("rows_per_batch: 500", "rows_per_batch: 50");
    let job = make_job(
        &fx,
        &mapping,
        &[("events.ndjson", nd.as_bytes())],
        serde_json::json!({"dry_run": false, "allow_errors": true}),
    )
    .await;
    // Real run without dry-run must be rejected; set up via dry-run first.
    assert!(job.is_err());
    let dry = make_job(
        &fx,
        &mapping,
        &[("events.ndjson", nd.as_bytes())],
        serde_json::json!({"dry_run": true, "sample_rows": 1000}),
    )
    .await
    .unwrap();
    tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    // Dry run of 300 rows: error rate 0 → limit 2 batches applies to the real run.
    let real = make_job(
        &fx,
        &mapping,
        &[("events.ndjson", nd.as_bytes())],
        serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
    )
    .await
    .unwrap();
    let out = super::worker::tick_inner(&fx.db.pool, &fx.rt, Some(2))
        .await
        .unwrap();
    assert_eq!(out, TickOutcome::BatchLimit(real.import_id));
    let files = db::get_files(&fx.db.pool, real.import_id).await.unwrap();
    assert_eq!(files[0].row_number, 100, "checkpoint after 2 batches of 50");
    assert!(files[0].byte_offset > 0);
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
        100
    );
    // Pause + resume via storage transitions (routes exercise the same fns).
    {
        let mut conn = fx.db.pool.acquire().await.unwrap();
        assert!(
            db::set_state(&mut conn, real.import_id, &["pending", "running"], "paused")
                .await
                .unwrap()
        );
        let mut tx = conn.begin().await.unwrap();
        db::enqueue_import_job(&mut tx, real.import_id)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let out = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    assert_eq!(out, TickOutcome::Completed(real.import_id));
    let done = db::get_job(&fx.db.pool, real.import_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.rows_read, 300);
    assert_eq!(done.rows_ok, 300);
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
        300
    );
    assert_eq!(
        count(
            &fx.db.pool,
            "SELECT count(DISTINCT event_id) FROM events.events"
        )
        .await,
        300
    );
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn malformed_and_oversize_rows_dlq() {
    let fx = fx().await;
    let mapping = generic_csv_mapping().replace("max_row_bytes: 262144", "max_row_bytes: 1024");
    let mut content: Vec<u8> = Vec::new();
    content.extend_from_slice(b"external_id,email,phone,first_name,last_name,country,signup_at,event_name,event_at,sku,price\n");
    content.extend_from_slice(b"cust_2001,ok@example.com,+905551112233,Ok,User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_1,1.00\n");
    // Invalid UTF-8 in first_name; email must be redacted in DLQ.
    content.extend_from_slice(b"cust_2002,secretmail@x.com,+905551112244,Bad");
    content.push(0xff);
    content.extend_from_slice(
        b"Name,User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_2,2.00\n",
    );
    // Oversize row (>1024 bytes).
    content.extend_from_slice(b"cust_2003,big@example.com,+905551112255,");
    content.extend(std::iter::repeat_n(b'x', 2000));
    content.extend_from_slice(
        b",User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:05:00Z,sku_3,3.00\n",
    );
    // Trailing good row proves the parser resynced after the oversize row.
    content.extend_from_slice(b"cust_2004,after@example.com,+905551112266,After,User,TR,2026-01-15T08:30:00Z,order_completed,2026-12-27T10:06:00Z,sku_4,4.00\n");

    let dry = make_job(
        &fx,
        &mapping,
        &[("mixed.csv", &content)],
        serde_json::json!({"dry_run": true, "sample_rows": 100}),
    )
    .await
    .unwrap();
    tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    let job = db::get_job(&fx.db.pool, dry.import_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.rows_read, 4);
    assert_eq!(job.rows_ok, 2, "rows 1 and 4 must import: {job:?}");
    assert_eq!(job.rows_errored, 2);
    let codes: Vec<(String,)> =
        sqlx::query_as("SELECT error_code FROM app.import_errors ORDER BY row_number")
            .fetch_all(&fx.db.pool)
            .await
            .unwrap();
    let codes: Vec<String> = codes.into_iter().map(|c| c.0).collect();
    assert_eq!(codes, vec!["import_row_malformed", "import_row_too_large"]);
    let leaked = count(
        &fx.db.pool,
        "SELECT count(*) FROM app.import_errors WHERE raw_row LIKE '%secretmail@x.com%'",
    )
    .await;
    assert_eq!(
        leaked, 0,
        "DLQ must redact identifier columns even for malformed rows"
    );
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn checksum_tamper_fails_job() {
    let fx = fx().await;
    let dry = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": true}),
    )
    .await
    .unwrap();
    tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    let real = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
    )
    .await
    .unwrap();
    let files = db::get_files(&fx.db.pool, real.import_id).await.unwrap();
    std::fs::write(&files[0].storage_path, b"tampered").unwrap();
    let out = tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    assert_eq!(out, TickOutcome::Failed(real.import_id));
    let job = db::get_job(&fx.db.pool, real.import_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "failed");
    let code = job
        .last_error
        .as_ref()
        .and_then(|e| e.get("code"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    assert_eq!(code, "import_file_checksum_mismatch");
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
        0
    );
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn dry_run_gate_errors() {
    let fx = fx().await;
    // No dry_run_id.
    let err = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": false}),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "import_dry_run_required");
    // Unknown dry_run_id.
    let err = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": false, "dry_run_id": Uuid::now_v7().to_string()}),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "import_dry_run_not_found");
    // Completed dry-run, different files → mismatch.
    let dry = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", SAMPLE_CSV.as_bytes())],
        serde_json::json!({"dry_run": true}),
    )
    .await
    .unwrap();
    tick_with_runtime(&fx.db.pool, &fx.rt).await.unwrap();
    let other = SAMPLE_CSV.replace("cust_1001", "cust_9999");
    let err = make_job(
        &fx,
        generic_csv_mapping(),
        &[("sample.csv", other.as_bytes())],
        serde_json::json!({"dry_run": false, "dry_run_id": dry.import_id.to_string()}),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "import_dry_run_mismatch");
    fx.db.teardown().await.expect("teardown test database");
}

#[tokio::test]
async fn purge_import_deletes_tagged_events_only() {
    let fx = fx().await;
    let (_dry, real) = run_sample_real(&fx).await;
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
        4
    );
    let deleted = purge_import(&fx.db.pool, real.import_id).await.unwrap();
    assert_eq!(deleted, 4);
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.events").await,
        0
    );
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM events.ingest_dedupe").await,
        0
    );
    assert_eq!(
        count(&fx.db.pool, "SELECT count(*) FROM identity.profiles").await,
        5
    );
    fx.db.teardown().await.expect("teardown test database");
}

#[test]
fn preset_catalog_exposes_generic_presets_with_required_ids() {
    let catalog = presets::catalog();
    assert_eq!(catalog.len(), 3);
    let providers: std::collections::HashSet<_> = catalog
        .iter()
        .filter_map(|entry| entry["provider_label"].as_str())
        .collect();
    assert_eq!(
        providers,
        std::collections::HashSet::from(["Generic formats"])
    );
    let csv = catalog
        .iter()
        .find(|entry| entry["key"] == "generic.csv_profiles_events")
        .expect("generic csv preset");
    assert_eq!(csv["entity"], "csv_profiles_events");
    assert_eq!(csv["source_format"], "csv");
    assert!(csv["required_ids"]
        .as_array()
        .is_some_and(|ids| ids.iter().any(|id| id["type"] == "external_id")));
    assert!(csv["yaml"]
        .as_str()
        .is_some_and(|yaml| yaml.contains("dsl_version")));
}

#[tokio::test]
async fn map_row_strips_classified_keys_at_any_depth() {
    let yaml = r#"
dsl_version: 1
name: nested-pii-check
provider: generic
source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576
profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.userId"
      required: true
      transforms: [trim]
    - type: email
      from: "$.traits.email"
      transforms: [trim, lowercase]
  attributes_from:
    - from: "$.traits"
      pii: []
  on_error: quarantine
events:
  enabled: true
  mode: row
  name:
    from: "$.event"
    map:
      order_completed: order_completed
    on_unmapped: error
  occurred_at:
    from: "$.timestamp"
    formats: ["auto"]
  properties:
    from: "$.properties"
    include: ["*"]
    exclude: []
    rename: {}
  on_error: quarantine
error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.5
  quarantine_raw_truncate_bytes: 512
"#;
    let (_json, mapping) =
        parse_and_validate_mapping(yaml.as_bytes()).expect("mapping should validate");
    let row = serde_json::json!({
        "userId": "imp_1",
        "event": "order_completed",
        "timestamp": "2026-12-28T10:00:00Z",
        "traits": {
            "country": "TR",
            "email": "imp-top@example.org",
            "buyer": {"email": "imp-nested@example.org", "tier": "gold"}
        },
        "properties": {
            "sku": "S1",
            "email": "prop-top@example.org",
            "buyer": {"phone": "+90 555 000 11 22", "tier": "gold"}
        }
    });
    let lazy = sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").expect("lazy pool");
    let keys = IdentityKeys {
        pii_hash_key: Vec::new(),
        master_key: Vec::new(),
        kdl: lazy,
    };
    let ctx = IdentityCtx {
        keys: &keys,
        blocked: &[],
    };
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-28T12:00:00Z")
        .expect("now")
        .with_timezone(&Utc);
    let outcome = map_row(
        &mapping,
        &row,
        &RowVars::default(),
        &ctx,
        Uuid::nil(),
        now,
        30,
    )
    .expect("row should map");
    // Profile attributes: top-level classified trait (email) dropped, nested
    // classified keys inside the buyer object stripped, the rest preserved.
    // (The email identifier itself is retained via identifiers, unchanged.)
    assert!(outcome
        .identifiers
        .iter()
        .any(|i| i.kind == IdentKind::Email));
    assert_eq!(
        outcome.attributes.get("country"),
        Some(&Value::String("TR".into()))
    );
    assert!(!outcome.attributes.contains_key("email"));
    assert_eq!(
        outcome.attributes.get("buyer"),
        Some(&serde_json::json!({"tier": "gold"}))
    );
    // Event properties: classified keys dropped at top level and nested.
    assert_eq!(outcome.events.len(), 1);
    assert_eq!(
        outcome.events[0].properties,
        serde_json::json!({"sku": "S1", "buyer": {"tier": "gold"}})
    );
}

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Executes the DB-backed BASE-002 parity corpus cases against real
//! engine/storage flows on disposable PostgreSQL (`open_engage_testkit::TestDb`).
//! Every actual is fed through `DifferentialOracle` against the frozen golden.

use std::collections::BTreeMap;

use chrono::{Duration, Utc};
use open_engage_contracts::Config;
use open_engage_engine::delivery::{apply_twilio_event, TwilioEventInput};
use open_engage_engine::identity::{
    self, merge_api, suppress_profile, unmerge_api, IdentKind, IdentifierInput, IdentityKeys,
};
use open_engage_engine::ingestion::{ingest_single, CallType};
use open_engage_engine::journeys::{self, validate_journey};
use open_engage_engine::security;
use open_engage_engine::segments;
use open_engage_storage::segments as seg_store;
use open_engage_testkit::parity::{frozen_corpus, DifferentialOracle, ParityCase};
use open_engage_testkit::TestDb;
use serde_json::{json, Map, Value};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn cfg(dir: &std::path::Path) -> Config {
    Config {
        database_url: String::new(),
        master_key: vec![7; 32],
        pii_hash_key: vec![9; 32],
        kdl_dsn: None,
        export_dir: dir.to_string_lossy().to_string(),
        http_addr: "127.0.0.1:0".to_string(),
        metrics_public: false,
        allow_insecure_webhooks: false,
    }
}

fn keys(db: &TestDb) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3; 32],
        master_key: vec![7; 32],
        kdl: db.pool.clone(),
    }
}

fn ext(v: &str) -> IdentifierInput {
    IdentifierInput {
        kind: IdentKind::ExternalId,
        value: v.to_string(),
    }
}
fn anon(v: &str) -> IdentifierInput {
    IdentifierInput {
        kind: IdentKind::AnonymousId,
        value: v.to_string(),
    }
}
fn email(v: &str) -> IdentifierInput {
    IdentifierInput {
        kind: IdentKind::Email,
        value: v.to_string(),
    }
}

async fn resolve(
    db: &TestDb,
    keys: &IdentityKeys,
    inputs: &[IdentifierInput],
) -> Result<identity::Resolution, Box<dyn std::error::Error>> {
    let mut tx = db.pool.begin().await?;
    let out = identity::resolve(&mut tx, keys, inputs, None, &Map::new(), "identify").await?;
    tx.commit().await?;
    Ok(out)
}

async fn seed_profile(db: &TestDb, user: &str, attrs: Value) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES ($1, $2) \
         ON CONFLICT (user_id) DO UPDATE SET attributes = EXCLUDED.attributes",
    )
    .bind(user)
    .bind(attrs)
    .execute(&db.pool)
    .await?;
    Ok(())
}

async fn profile_status(db: &TestDb, user: &str) -> Result<String, Box<dyn std::error::Error>> {
    let status: String =
        sqlx::query_scalar("SELECT status FROM identity.profiles WHERE user_id=$1")
            .bind(user)
            .fetch_one(&db.pool)
            .await?;
    Ok(status)
}

async fn seed_template(db: &TestDb, channel: &str) -> Result<Uuid, Box<dyn std::error::Error>> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.templates (name, channel, subject, body) \
         VALUES ($1, $2, CASE WHEN $2 = 'email' THEN 'Hello' ELSE NULL END, 'Body') \
         RETURNING template_id",
    )
    .bind(format!("tpl_{channel}_{}", Uuid::now_v7()))
    .bind(channel)
    .fetch_one(&db.pool)
    .await?;
    Ok(id)
}

async fn seed_send_ledger(
    db: &TestDb,
    channel: &str,
    provider: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let user = format!("usr_{}", Uuid::now_v7().simple());
    seed_profile(db, &user, json!({"email": format!("{user}@example.com")})).await?;
    let template_id = seed_template(db, channel).await?;
    let cols = open_engage_storage::delivery::NewLedger {
        message_id: format!("{:064x}", Uuid::now_v7().as_u128()),
        user_id: user,
        channel: channel.to_string(),
        origin: "api".into(),
        idempotency_key: format!("idem-{}", Uuid::now_v7()),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash: None,
        provider: provider.to_string(),
        metadata: json!({"purpose": "transactional"}),
    };
    let message_id = cols.message_id.clone();
    let mut tx = db.pool.begin().await?;
    open_engage_storage::delivery::insert_ledger_with_routing(&mut tx, &cols, None, true).await?;
    tx.commit().await?;
    Ok(message_id)
}

fn err_string(error: impl ToString) -> String {
    error.to_string()
}

async fn collect_actuals(
    db: &TestDb,
) -> Result<BTreeMap<String, Value>, Box<dyn std::error::Error>> {
    let mut out = BTreeMap::new();
    let keys = keys(db);
    let tmp = std::env::temp_dir().join(format!("oe-parity-db-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&tmp)?;
    let cfg = cfg(&tmp);

    // ---------------- identity
    {
        let known = resolve(db, &keys, &[ext("parity_known")]).await?.user_id;
        let anon_profile = resolve(db, &keys, &[anon("parity_anon")]).await?.user_id;
        let merged = resolve(db, &keys, &[ext("parity_known"), anon("parity_anon")]).await?;
        let source_status = profile_status(db, &anon_profile).await?;
        let merged_into: Option<String> =
            sqlx::query_scalar("SELECT merged_into FROM identity.profiles WHERE user_id=$1")
                .bind(&anon_profile)
                .fetch_one(&db.pool)
                .await?;
        let anon_owner: String = sqlx::query_scalar(
            "SELECT user_id FROM identity.identifiers WHERE identifier_type='anonymous_id' AND value='parity_anon'",
        )
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "identity.scenario.anonymous_merge".to_string(),
            json!({
                "canonical": merged.user_id == known,
                "quarantined": merged.quarantined,
                "source_status": source_status,
                "source_merged_into_target": merged_into.as_deref() == Some(known.as_str()),
                "identifier_owner_is_target": anon_owner == known,
            }),
        );
    }
    {
        let pa = resolve(db, &keys, &[email("qa@example.com")])
            .await?
            .user_id;
        let pb = resolve(db, &keys, &[email("qb@example.com")])
            .await?
            .user_id;
        let res = resolve(
            db,
            &keys,
            &[email("qa@example.com"), email("qb@example.com")],
        )
        .await?;
        let open_quarantines: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.merge_log WHERE action='quarantine' AND status='open'",
        )
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "identity.scenario.two_identified_quarantine".to_string(),
            json!({
                "quarantined": res.quarantined,
                "profiles_active": {
                    "a": profile_status(db, &pa).await?,
                    "b": profile_status(db, &pb).await?,
                },
                "open_quarantine_log": open_quarantines,
            }),
        );
    }
    {
        let err = resolve(db, &keys, &[email("test@example.com")])
            .await
            .expect_err("blocked");
        out.insert(
            "identity.scenario.blocked_identifier".to_string(),
            json!({ "error": err_string(err) }),
        );
    }
    {
        let err = resolve(db, &keys, &[]).await.expect_err("empty");
        out.insert(
            "identity.scenario.no_identifiers".to_string(),
            json!({ "error": err_string(err) }),
        );
    }
    {
        let source = resolve(db, &keys, &[ext("merge_src")]).await?.user_id;
        let target = resolve(db, &keys, &[ext("merge_tgt")]).await?.user_id;
        let dry = merge_api(
            &db.pool,
            &source,
            &target,
            true,
            Some("api_key:parity"),
            Some("dup"),
        )
        .await?;
        let applied = merge_api(
            &db.pool,
            &source,
            &target,
            false,
            Some("api_key:parity"),
            Some("dup"),
        )
        .await?;
        let merge_id = applied.merge_id.expect("merge id");
        let source_after_merge = profile_status(db, &source).await?;
        let target_after_merge = profile_status(db, &target).await?;
        let merged_into_target = sqlx::query_scalar::<_, Option<String>>(
            "SELECT merged_into FROM identity.profiles WHERE user_id=$1",
        )
        .bind(&source)
        .fetch_one(&db.pool)
        .await?
        .as_deref()
            == Some(target.as_str());
        let audit_payload: Value = sqlx::query_scalar(
            "SELECT payload FROM app.audit_log WHERE event_type='profile.merged' \
             ORDER BY seq DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await?;
        let unmerged =
            unmerge_api(&db.pool, merge_id, Some("api_key:parity"), Some("restore")).await?;
        let src_owner: String = sqlx::query_scalar(
            "SELECT user_id FROM identity.identifiers WHERE identifier_type='external_id' AND value='merge_src'",
        )
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "identity.scenario.merge_unmerge".to_string(),
            json!({
                "dry_run_merge_id_null": dry.merge_id.is_none(),
                "dry_run_identifiers_moved": dry.moved.identifiers,
                "apply_dry_run_false": !applied.dry_run,
                "source_after_merge": source_after_merge,
                "target_after_merge": target_after_merge,
                "merged_into_target": merged_into_target,
                "trigger_type": audit_payload.get("trigger_type"),
                "source_after_unmerge": profile_status(db, &source).await?,
                "target_after_unmerge": profile_status(db, &target).await?,
                "restored_identifier_owner_is_source": src_owner == source,
                "unmerge_same_pair": unmerged.source_user_id == source && unmerged.target_user_id == target,
            }),
        );
    }
    {
        let user = resolve(db, &keys, &[ext("merge_err")]).await?.user_id;
        let same = merge_api(&db.pool, &user, &user, true, None, None)
            .await
            .expect_err("same");
        let missing = merge_api(&db.pool, "usr_missing", &user, true, None, None)
            .await
            .expect_err("missing");
        out.insert(
            "identity.scenario.merge_errors".to_string(),
            json!({
                "same_profile": err_string(same),
                "missing_profile": err_string(missing),
            }),
        );
    }
    {
        let source = resolve(db, &keys, &[ext("unmerge_err_src")]).await?.user_id;
        let target = resolve(db, &keys, &[ext("unmerge_err_tgt")]).await?.user_id;
        let applied = merge_api(&db.pool, &source, &target, false, None, None).await?;
        let merge_id = applied.merge_id.expect("merge id");
        sqlx::query(
            "UPDATE identity.merge_log SET created_at = now() - interval '31 days' WHERE merge_id=$1",
        )
        .bind(merge_id)
        .execute(&db.pool)
        .await?;
        let expired = unmerge_api(&db.pool, merge_id, None, None)
            .await
            .expect_err("expired");
        out.insert(
            "identity.scenario.unmerge_error".to_string(),
            json!({ "error": err_string(expired) }),
        );
    }

    // ---------------- consent
    {
        let uid = resolve(db, &keys, &[ext("consent_user")]).await?.user_id;
        let t0 = Utc::now();
        identity::record_consent(
            &db.pool,
            &uid,
            "email",
            "marketing",
            "granted",
            "api",
            t0,
            Some("api_key:parity"),
            &json!({}),
        )
        .await?;
        identity::record_consent(
            &db.pool,
            &uid,
            "email",
            "marketing",
            "revoked",
            "api",
            t0 + Duration::seconds(1),
            Some("api_key:parity"),
            &json!({}),
        )
        .await?;
        let effective = identity::list_consents_api(&db.pool, &uid, false, 50, 0).await?;
        let history = identity::list_consents_api(&db.pool, &uid, true, 50, 0).await?;
        let audit: Value = sqlx::query_scalar(
            "SELECT payload FROM app.audit_log WHERE event_type='consent.recorded' \
             ORDER BY seq DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await?;
        let dirty: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id=$1",
        )
        .bind(&uid)
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "consent.scenario.effective_and_history".to_string(),
            json!({
                "effective_status": effective.first().map(|r| r.status.clone()),
                "history_statuses": history.iter().map(|r| r.status.clone()).collect::<Vec<_>>(),
                "audit_event": audit.get("channel").zip(audit.get("status")),
                "dirty_row": dirty == 1,
            }),
        );
    }
    {
        let uid = resolve(db, &keys, &[ext("consent_err")]).await?.user_id;
        let missing = identity::record_consent(
            &db.pool,
            "usr_missing",
            "email",
            "marketing",
            "granted",
            "api",
            Utc::now(),
            None,
            &json!({}),
        )
        .await
        .expect_err("missing");
        sqlx::query(
            "UPDATE identity.profiles SET status='erased', erased_at=now() WHERE user_id=$1",
        )
        .bind(&uid)
        .execute(&db.pool)
        .await?;
        let erased = identity::record_consent(
            &db.pool,
            &uid,
            "email",
            "marketing",
            "granted",
            "api",
            Utc::now(),
            None,
            &json!({}),
        )
        .await
        .expect_err("erased");
        out.insert(
            "consent.scenario.errors".to_string(),
            json!({
                "missing": err_string(missing),
                "erased": err_string(erased),
            }),
        );
    }

    // ---------------- suppression
    {
        let uid = resolve(db, &keys, &[email("suppress@example.com")])
            .await?
            .user_id;
        let outcome = suppress_profile(
            &db.pool,
            &keys,
            &uid,
            None,
            "bounce",
            None,
            false,
            Some("api_key:parity"),
        )
        .await?;
        let reasons: Vec<String> = sqlx::query_scalar(
            "SELECT channel FROM delivery.suppressions WHERE reason='bounce' ORDER BY channel",
        )
        .fetch_all(&db.pool)
        .await?;
        let audit: Value = sqlx::query_scalar(
            "SELECT payload FROM app.audit_log WHERE event_type='profile.suppressed' \
             ORDER BY seq DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "suppression.scenario.upsert_audit".to_string(),
            json!({
                "channel": outcome.channel,
                "reason": outcome.reason,
                "suppressed_channels": reasons,
                "audit_channel": audit.get("channel"),
                "audit_reason": audit.get("reason"),
            }),
        );
    }
    {
        let uid = resolve(db, &keys, &[ext("suppress_err")]).await?.user_id;
        let bad_reason = suppress_profile(
            &db.pool,
            &keys,
            &uid,
            Some("email"),
            "partner",
            None,
            false,
            None,
        )
        .await
        .expect_err("reason");
        let bad_channel = suppress_profile(
            &db.pool,
            &keys,
            &uid,
            Some("fax"),
            "manual",
            None,
            false,
            None,
        )
        .await
        .expect_err("channel");
        let missing = suppress_profile(
            &db.pool,
            &keys,
            "usr_missing",
            Some("email"),
            "manual",
            None,
            false,
            None,
        )
        .await
        .expect_err("missing");
        sqlx::query(
            "UPDATE identity.profiles SET status='erased', erased_at=now() WHERE user_id=$1",
        )
        .bind(&uid)
        .execute(&db.pool)
        .await?;
        let erased = suppress_profile(
            &db.pool,
            &keys,
            &uid,
            Some("email"),
            "manual",
            None,
            false,
            None,
        )
        .await
        .expect_err("erased");
        out.insert(
            "suppression.scenario.errors".to_string(),
            json!({
                "bad_reason": err_string(bad_reason),
                "bad_channel": err_string(bad_channel),
                "missing": err_string(missing),
                "erased": err_string(erased),
            }),
        );
    }

    // ---------------- static lists
    {
        seed_profile(db, "usr_csv_1", json!({})).await?;
        seed_profile(db, "usr_csv_2", json!({})).await?;
        seed_profile(db, "usr_csv_erased", json!({})).await?;
        seed_profile(db, "usr_csv_merged", json!({})).await?;
        sqlx::query("UPDATE identity.profiles SET status='erased', erased_at=now() WHERE user_id='usr_csv_erased'")
            .execute(&db.pool)
            .await?;
        sqlx::query("UPDATE identity.profiles SET status='merged', merged_into='usr_csv_1' WHERE user_id='usr_csv_merged'")
            .execute(&db.pool)
            .await?;
        let seg = seg_store::create_segment(&db.pool, "static parity", None, "static", None, None)
            .await?;
        let first = segments::import_static_members(
            &db.pool,
            &seg,
            "user_id\nusr_csv_1\nusr_csv_1\nusr_csv_erased\nusr_csv_missing\nusr_csv_merged\nusr_csv_2\n",
        )
        .await?;
        let second =
            segments::import_static_members(&db.pool, &seg, "user_id\nusr_csv_1\n").await?;
        out.insert(
            "static.import.outcomes".to_string(),
            json!({
                "first": {
                    "received": first.received,
                    "accepted": first.accepted,
                    "duplicates": first.duplicates,
                    "rejected": first.rejected,
                    "errors": first.errors.iter().map(|e| json!({
                        "index": e.index, "field": e.field, "code": e.code,
                    })).collect::<Vec<_>>(),
                },
                "second_duplicates": second.duplicates,
                "second_accepted": second.accepted,
            }),
        );
    }
    {
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let with_rule = seg_store::create_segment(
            &db.pool,
            "cap mode",
            None,
            "static",
            Some(rule.clone()),
            None,
        )
        .await?;
        let list =
            seg_store::create_segment(&db.pool, "list mode", None, "static", None, None).await?;
        let dynamic =
            seg_store::create_segment(&db.pool, "dyn mode", None, "dynamic", Some(rule), None)
                .await?;
        let snapshot_jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.jobs WHERE kind='segment.snapshot' AND payload->>'segment_id'=$1",
        )
        .bind(with_rule.segment_id.to_string())
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "static.segment.creation_modes".to_string(),
            json!({
                "static_with_rule": {
                    "kind": with_rule.kind,
                    "rule_is_null": with_rule.rule.is_none(),
                    "origin": with_rule.membership_origin,
                    "status": with_rule.membership_status,
                    "snapshot_jobs": snapshot_jobs,
                },
                "static_list": {
                    "origin": list.membership_origin,
                    "status": list.membership_status,
                },
                "dynamic": {
                    "origin": dynamic.membership_origin,
                    "status": dynamic.membership_status,
                },
            }),
        );
    }

    // ---------------- snapshots
    {
        for user in ["usr_snap_1", "usr_snap_2", "usr_snap_3"] {
            seed_profile(db, user, json!({"country":"TR"})).await?;
        }
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let target =
            seg_store::create_segment(&db.pool, "capture parity", None, "static", Some(rule), None)
                .await?;
        segments::tick(&db.pool, &cfg).await?;
        let ready = seg_store::get_segment(&db.pool, target.segment_id)
            .await?
            .expect("segment");
        let frozen_before = seg_store::member_ids(&db.pool, target.segment_id).await?;
        let import_err = segments::import_static_members(&db.pool, &ready, "user_id\nusr_snap_1\n")
            .await
            .expect_err("frozen");
        seed_profile(db, "usr_snap_1", json!({"country":"US"})).await?;
        seed_profile(db, "usr_snap_new", json!({"country":"TR"})).await?;
        seg_store::upsert_dirty(&db.pool, "usr_snap_1", &[], "profile").await?;
        seg_store::upsert_dirty(&db.pool, "usr_snap_new", &[], "profile").await?;
        segments::tick(&db.pool, &cfg).await?;
        let frozen_after = seg_store::member_ids(&db.pool, target.segment_id).await?;
        out.insert(
            "snapshots.scenario.capture_and_frozen".to_string(),
            json!({
                "capture": {
                    "status": ready.membership_status,
                    "origin": ready.membership_origin,
                    "member_count": ready.member_count,
                    "evaluated": ready.member_count_exact,
                },
                "import_error_has_segment_frozen": err_string(import_err).contains("segment_frozen"),
                "frozen_unchanged": frozen_before == frozen_after,
                "frozen_count": frozen_after.len(),
            }),
        );
    }
    {
        seed_profile(db, "usr_dyn_1", json!({"country":"TR"})).await?;
        seed_profile(db, "usr_dyn_2", json!({"country":"US"})).await?;
        let rule = json!({"type":"attribute","attribute":"country","op":"eq","value":"TR"});
        let dynamic =
            seg_store::create_segment(&db.pool, "dyn parity", None, "dynamic", Some(rule), None)
                .await?;
        let pending_err = seg_store::snapshot_segment(&db.pool, dynamic.segment_id, "early", None)
            .await
            .expect_err("pending");
        segments::tick(&db.pool, &cfg).await?;
        let snap = seg_store::snapshot_segment(&db.pool, dynamic.segment_id, "frozen parity", None)
            .await?;
        let snapshot_of_source = snap.snapshot_of == Some(dynamic.segment_id);
        let snap_count = snap.member_count;
        seg_store::delete_segment(&db.pool, dynamic.segment_id, "tester").await?;
        let after = seg_store::get_segment(&db.pool, snap.segment_id)
            .await?
            .expect("snapshot survives");
        let static_err = seg_store::snapshot_segment(&db.pool, snap.segment_id, "bad", None)
            .await
            .expect_err("not dynamic");
        out.insert(
            "snapshots.scenario.segment_copy_and_errors".to_string(),
            json!({
                "pending_error": err_string(pending_err),
                "not_dynamic_error": err_string(static_err),
                "target": {
                    "kind": snap.kind,
                    "origin": snap.membership_origin,
                    "status": snap.membership_status,
                    "rule_is_null": snap.rule.is_none(),
                    "snapshot_rule_version": snap.snapshot_rule_version,
                    "member_count": snap_count,
                    "snapshot_of_source": snapshot_of_source,
                    "survives_source_delete": after.snapshot_of == Some(dynamic.segment_id),
                },
            }),
        );
    }

    // ---------------- erasure + DSAR
    {
        seed_profile(db, "usr_erase_parity", json!({})).await?;
        let (request, steps) = security::create_erasure(
            &db.pool,
            "api_key:parity",
            "usr_erase_parity",
            "user_request",
        )
        .await?;
        let step_names: Vec<String> = steps.iter().map(|s| s.step_name.clone()).collect();
        let audit: (String, String, Value) = sqlx::query_as(
            "SELECT actor_type, subject_type, payload FROM app.audit_log \
             WHERE event_type='erasure.requested' ORDER BY seq DESC LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await?;
        let missing =
            security::create_erasure(&db.pool, "api_key:parity", "usr_missing", "user_request")
                .await
                .expect_err("missing");
        let bad_reason =
            security::create_erasure(&db.pool, "api_key:parity", "usr_erase_parity", "bogus")
                .await
                .expect_err("reason");
        for _ in 0..14 {
            security::tick(&db.pool, &cfg).await?;
            let current = open_engage_storage::security::get_request(&db.pool, request.request_id)
                .await?
                .expect("request");
            if current.0.status == "completed" {
                break;
            }
        }
        let finished = open_engage_storage::security::get_request(&db.pool, request.request_id)
            .await?
            .expect("request");
        let audit_ok = security::verify_audit(&db.pool).await?.ok;
        let dsar = security::create_dsar_export(&db.pool, "api_key:parity", "usr_missing", "json")
            .await
            .expect_err("dsar missing");
        let erased_profile_status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM identity.profiles WHERE user_id='usr_erase_parity'",
        )
        .fetch_optional(&db.pool)
        .await?;
        out.insert(
            "erasure.scenario.request_canary_and_errors".to_string(),
            json!({
                "steps": step_names,
                "audit_event": "erasure.requested",
                "actor_type": audit.0,
                "subject_type": audit.1,
                "payload_user_id": audit.2.get("user_id"),
                "missing_error": err_string(missing),
                "bad_reason_error": err_string(bad_reason),
                "dsar_missing_error": err_string(dsar),
                "final_status": finished.0.status,
                "profile_status": erased_profile_status.unwrap_or_else(|| "deleted".to_string()),
                "audit_chain_ok": audit_ok,
            }),
        );
    }
    {
        seed_profile(db, "usr_dsar_parity", json!({})).await?;
        let job =
            security::create_dsar_export(&db.pool, "api_key:parity", "usr_dsar_parity", "json")
                .await?;
        let info = security::export_info(&job);
        let bad_format =
            security::create_dsar_export(&db.pool, "api_key:parity", "usr_dsar_parity", "xml")
                .await
                .expect_err("format");
        out.insert(
            "erasure.scenario.dsar_export".to_string(),
            json!({
                "kind": info.get("kind"),
                "status": info.get("status"),
                "content_type": info.get("content_type"),
                "params": info.get("params"),
                "download_url_null_until_complete": info.get("download_url").is_some_and(Value::is_null),
                "bad_format_error": err_string(bad_format),
            }),
        );
    }

    // ---------------- delivery provider
    {
        let message_id = seed_send_ledger(db, "sms", "twilio").await?;
        let sid = format!("SM{}", Uuid::now_v7().simple());
        sqlx::query(
            "UPDATE delivery.send_ledger SET provider_message_id=$2, status='sending', \
             lease_id=uuidv7(), lease_until=clock_timestamp()+interval '10 minutes' WHERE message_id=$1",
        )
        .bind(&message_id)
        .bind(&sid)
        .execute(&db.pool)
        .await?;
        let accepted = apply_twilio_event(
            &db.pool,
            &cfg,
            &TwilioEventInput {
                message_sid: sid.clone(),
                status_raw: "queued".into(),
                error_code: None,
                body: None,
                to: None,
                occurred_at: None,
                raw_sha256: [1u8; 32],
                payload: json!({"MessageSid": sid, "MessageStatus": "queued"}),
            },
        )
        .await?;
        let sent = apply_twilio_event(
            &db.pool,
            &cfg,
            &TwilioEventInput {
                message_sid: sid.clone(),
                status_raw: "sent".into(),
                error_code: None,
                body: None,
                to: None,
                occurred_at: None,
                raw_sha256: [2u8; 32],
                payload: json!({"MessageSid": sid, "MessageStatus": "sent"}),
            },
        )
        .await?;
        let dup = apply_twilio_event(
            &db.pool,
            &cfg,
            &TwilioEventInput {
                message_sid: sid.clone(),
                status_raw: "sent".into(),
                error_code: None,
                body: None,
                to: None,
                occurred_at: None,
                raw_sha256: [2u8; 32],
                payload: json!({"MessageSid": sid, "MessageStatus": "sent"}),
            },
        )
        .await?;
        let (ledger_status, event_type): (String, String) = sqlx::query_as(
            "SELECT l.status, e.event_type FROM delivery.send_ledger l \
             JOIN delivery.provider_events e ON e.message_id = l.message_id \
             WHERE l.message_id=$1 ORDER BY e.received_at DESC LIMIT 1",
        )
        .bind(&message_id)
        .fetch_one(&db.pool)
        .await?;
        let stop = apply_twilio_event(
            &db.pool,
            &cfg,
            &TwilioEventInput {
                message_sid: sid.clone(),
                status_raw: "received".into(),
                error_code: None,
                body: Some("STOP".into()),
                to: Some("+15550001111".into()),
                occurred_at: None,
                raw_sha256: [3u8; 32],
                payload: json!({"MessageSid": sid, "Body": "STOP"}),
            },
        )
        .await?;
        let suppression_reasons: Vec<String> = sqlx::query_scalar(
            "SELECT reason FROM delivery.suppressions WHERE channel='sms' ORDER BY reason",
        )
        .fetch_all(&db.pool)
        .await?;
        let start = apply_twilio_event(
            &db.pool,
            &cfg,
            &TwilioEventInput {
                message_sid: sid.clone(),
                status_raw: "received".into(),
                error_code: None,
                body: Some("START".into()),
                to: Some("+15550001111".into()),
                occurred_at: None,
                raw_sha256: [4u8; 32],
                payload: json!({"MessageSid": sid, "Body": "START"}),
            },
        )
        .await?;
        let stop_reason_after_start: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM delivery.suppressions WHERE channel='sms' AND reason='twilio_opt_out'",
        )
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "delivery.provider.twilio_transitions".to_string(),
            json!({
                "queued": format!("{accepted:?}"),
                "sent": format!("{sent:?}"),
                "duplicate": format!("{dup:?}"),
                "ledger_status": ledger_status,
                "event_type": event_type,
                "stop": format!("{stop:?}"),
                "suppression_reasons": suppression_reasons,
                "start": format!("{start:?}"),
                "opt_out_rows_after_start": stop_reason_after_start,
            }),
        );
    }

    // ---------------- journeys validate + runtime
    {
        let valid = json!({
            "trigger": {"type": "api"},
            "entry_node_id": "wait",
            "nodes": [
                {"id": "wait", "type": "wait_duration", "duration": "P1D"},
                {"id": "end", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "wait", "to": "end", "label": "next"}]
        });
        let (valid_errors, _) = validate_journey(&db.pool, &valid, "never").await;
        let bad = json!({
            "trigger": {"type": "api"},
            "entry_node_id": "send",
            "nodes": [
                {"id": "send", "type": "send_email", "template_id": Uuid::now_v7()},
                {"id": "end", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "send", "to": "end", "label": "next"}]
        });
        let (bad_errors, _) = validate_journey(&db.pool, &bad, "never").await;
        out.insert(
            "journeys.validate.references_and_taxonomy".to_string(),
            json!({
                "valid_errors": valid_errors.len(),
                "bad_error_codes": bad_errors.iter().map(|e| e.code.clone()).collect::<Vec<_>>(),
                "bad_fields": bad_errors.iter().map(|e| e.field.clone()).collect::<Vec<_>>(),
            }),
        );
    }
    {
        seed_profile(db, "usr_journey_parity", json!({})).await?;
        let template = seed_template(db, "email").await?;
        let def = json!({
            "name": "parity journey",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [{"name": "purchase", "event": "order_completed", "window": "P7D"}],
            "entry_node_id": "wait_1",
            "nodes": [
                {"id": "wait_1", "type": "wait_duration", "duration": "P1D"},
                {"id": "send_1", "type": "send_email", "template_id": template},
                {"id": "goal_1", "type": "goal", "goal": "purchase"},
                {"id": "end_1", "type": "end", "outcome": "completed"}
            ],
            "edges": [
                {"from": "wait_1", "to": "send_1", "label": "next"},
                {"from": "send_1", "to": "goal_1", "label": "next"},
                {"from": "goal_1", "to": "end_1", "label": "next"}
            ]
        });
        let journey = open_engage_storage::journeys::create_journey(
            &db.pool,
            "parity",
            "after_completion",
            def,
            None,
        )
        .await?;
        open_engage_storage::journeys::activate_journey(&db.pool, journey.journey_id, 1).await?;
        let active =
            open_engage_storage::journeys::get_active_journey(&db.pool, journey.journey_id)
                .await?
                .expect("active");
        let run =
            journeys::try_create_run(&db.pool, &active, "usr_journey_parity", "api", json!({}))
                .await?
                .expect("run");
        let duplicate_while_active =
            journeys::try_create_run(&db.pool, &active, "usr_journey_parity", "api", json!({}))
                .await?
                .is_none();
        journeys::tick(&db.pool, &cfg).await?;
        let waiting = open_engage_storage::journeys::get_run(&db.pool, run.run_id)
            .await?
            .expect("run");
        sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' WHERE run_id=$1",
        )
        .bind(run.run_id)
        .execute(&db.pool)
        .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let finished = open_engage_storage::journeys::get_run(&db.pool, run.run_id)
            .await?
            .expect("run");
        let ledger_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger WHERE run_id=$1")
                .bind(run.run_id)
                .fetch_one(&db.pool)
                .await?;
        let send_jobs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM delivery.jobs WHERE kind='delivery.send'")
                .fetch_one(&db.pool)
                .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let send_jobs_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM delivery.jobs WHERE kind='delivery.send'")
                .fetch_one(&db.pool)
                .await?;
        let reentry_after_completion =
            journeys::try_create_run(&db.pool, &active, "usr_journey_parity", "api", json!({}))
                .await?
                .is_some();
        out.insert(
            "journeys.runtime.entry_wait_send".to_string(),
            json!({
                "blocked_while_active": duplicate_while_active,
                "waiting_status": waiting.status,
                "final_status": finished.status,
                "goal_name": finished.goal_name,
                "ledger_rows": ledger_rows,
                "send_jobs": send_jobs,
                "duplicate_tick_adds_no_job": send_jobs == send_jobs_after,
                "reentry_after_completion": reentry_after_completion,
            }),
        );
    }

    // ---------------- late events + duplicate ingestion
    {
        let payload = json!({
            "type": "track",
            "userId": "usr_dup_parity",
            "event": "order_completed",
            "messageId": "parity-dup-1",
            "properties": {"order": 1}
        });
        let first = ingest_single(&db.pool, &keys, CallType::Track, &payload).await?;
        let second = ingest_single(&db.pool, &keys, CallType::Track, &payload)
            .await
            .expect_err("duplicate");
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events.events")
            .fetch_one(&db.pool)
            .await?;
        out.insert(
            "rule.events.late.dedupe_ingest".to_string(),
            json!({
                "first_accepted": first.accepted,
                "second_error": err_string(second),
                "events_rows": events,
            }),
        );
    }

    let _ = std::fs::remove_dir_all(&tmp);
    Ok(out)
}

fn legacy_golden(case: &ParityCase) -> Result<Value, String> {
    Ok(case.expected.clone())
}

const DB_KINDS: [&str; 9] = [
    "identity.scenario",
    "consent.scenario",
    "static.import",
    "snapshots.capture",
    "suppression.scenario",
    "erasure.scenario",
    "delivery.provider",
    "journeys.validate",
    "journeys.runtime",
];

#[tokio::test]
async fn db_backed_corpus_cases_execute_against_real_flows() -> TestResult {
    let corpus = frozen_corpus();
    let cases: Vec<ParityCase> = corpus
        .cases
        .iter()
        .filter(|case| {
            let kind = case.input.get("kind").and_then(Value::as_str).unwrap_or("");
            (DB_KINDS.contains(&kind)
                && !(kind == "consent.scenario"
                    && case.input.get("scenario").and_then(Value::as_str)
                        == Some("consent_validation")))
                || (kind == "rule.events"
                    && case.input.get("scenario").and_then(Value::as_str) == Some("dedupe_ingest"))
        })
        .cloned()
        .collect();
    assert!(!cases.is_empty(), "no DB parity cases found");
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let actuals = collect_actuals(&db).await?;
        let report = DifferentialOracle::new(&cases).compare(legacy_golden, |case: &ParityCase| {
            actuals
                .get(&case.id)
                .cloned()
                .ok_or_else(|| format!("no DB parity flow produced case {}", case.id))
        });
        report.assert_ok();
        assert_eq!(report.compared, cases.len());
        assert_eq!(report.passed, cases.len());
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Executes the DB-backed BASE-002 parity corpus cases against real
//! engine/storage flows on disposable PostgreSQL (`open_engage_testkit::TestDb`).
//! Every actual is fed through `DifferentialOracle` against the frozen golden.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use open_engage_contracts::Config;
use open_engage_engine::delivery::{
    apply_ses_event, apply_twilio_event, SesEventInput, TwilioEventInput,
};
use open_engage_engine::identity::{
    self, merge_api, suppress_profile, unmerge_api, IdentKind, IdentifierInput, IdentityKeys,
};
use open_engage_engine::ingestion::{ingest_single, CallType};
use open_engage_engine::journeys::{self, validate_journey};
use open_engage_engine::security;
use open_engage_engine::segments;
use open_engage_storage::dashboard::{self, OverviewRange};
use open_engage_storage::segments as seg_store;
use open_engage_testkit::parity::{frozen_corpus, DifferentialOracle, ParityCase};
use open_engage_testkit::TestDb;
use serde_json::{json, Map, Value};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;
type TestErr = Box<dyn std::error::Error>;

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

async fn seed_ledger_with(
    db: &TestDb,
    channel: &str,
    provider: &str,
    user: &str,
    recipient_hash: Option<Vec<u8>>,
) -> Result<String, TestErr> {
    let template_id = seed_template(db, channel).await?;
    let cols = open_engage_storage::delivery::NewLedger {
        message_id: format!("{:064x}", Uuid::now_v7().as_u128()),
        user_id: user.to_string(),
        channel: channel.to_string(),
        origin: "api".into(),
        idempotency_key: format!("idem-{}", Uuid::now_v7()),
        journey_id: None,
        run_id: None,
        node_id: None,
        journey_version: None,
        template_id: Some(template_id),
        recipient_hash,
        provider: provider.to_string(),
        metadata: json!({"purpose": "transactional"}),
    };
    let message_id = cols.message_id.clone();
    let mut tx = db.pool.begin().await?;
    open_engage_storage::delivery::insert_ledger_with_routing(&mut tx, &cols, None, true).await?;
    tx.commit().await?;
    Ok(message_id)
}

async fn seed_send_ledger(db: &TestDb, channel: &str, provider: &str) -> Result<String, TestErr> {
    let user = format!("usr_{}", Uuid::now_v7().simple());
    seed_profile(db, &user, json!({"email": format!("{user}@example.com")})).await?;
    seed_ledger_with(db, channel, provider, &user, None).await
}

async fn set_ledger_provider_id(db: &TestDb, message_id: &str, pid: &str) -> TestResult {
    sqlx::query("UPDATE delivery.send_ledger SET provider_message_id=$2 WHERE message_id=$1")
        .bind(message_id)
        .bind(pid)
        .execute(&db.pool)
        .await?;
    Ok(())
}

async fn ledger_status_reason(
    db: &TestDb,
    message_id: &str,
) -> Result<(String, Option<String>), TestErr> {
    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT status, status_reason FROM delivery.send_ledger WHERE message_id=$1",
    )
    .bind(message_id)
    .fetch_one(&db.pool)
    .await?;
    Ok(row)
}

async fn suppression_source(
    db: &TestDb,
    channel: &str,
    hash: &[u8],
    reason: &str,
) -> Result<Option<String>, TestErr> {
    let source: Option<String> = sqlx::query_scalar(
        "SELECT source FROM delivery.suppressions \
         WHERE channel=$1 AND recipient_hash=$2 AND reason=$3",
    )
    .bind(channel)
    .bind(hash)
    .bind(reason)
    .fetch_optional(&db.pool)
    .await?;
    Ok(source)
}

fn ses_event(
    provider_event_id: &str,
    provider_message_id: &str,
    event_type: &str,
    bounce_type: Option<&str>,
) -> SesEventInput {
    SesEventInput {
        provider_event_id: provider_event_id.to_string(),
        provider_message_id: Some(provider_message_id.to_string()),
        event_type_raw: event_type.to_string(),
        bounce_type: bounce_type.map(str::to_string),
        bounce_sub_type: None,
        recipients: vec!["parity@example.invalid".to_string()],
        occurred_at: None,
        raw_sha256: [0x5a; 32],
        payload: json!({"eventType": event_type, "messageId": provider_message_id}),
    }
}

fn twilio_status_event(sid: &str, status: &str, error_code: Option<&str>) -> TwilioEventInput {
    TwilioEventInput {
        message_sid: sid.to_string(),
        status_raw: status.to_string(),
        error_code: error_code.map(str::to_string),
        body: None,
        to: None,
        occurred_at: None,
        raw_sha256: [0x6b; 32],
        payload: json!({"MessageSid": sid, "MessageStatus": status}),
    }
}

async fn claim_ledger_once(db: &TestDb, message_id: &str, lease: Uuid) -> Result<bool, TestErr> {
    let mut tx = db.pool.begin().await?;
    let ok = open_engage_storage::delivery::claim_ledger(
        &mut tx,
        message_id,
        lease,
        Utc::now() + Duration::minutes(5),
    )
    .await?;
    tx.commit().await?;
    Ok(ok)
}

async fn finish_ledger_once(
    db: &TestDb,
    message_id: &str,
    lease: Uuid,
    status: &str,
    reason: Option<&str>,
    provider_message_id: Option<&str>,
) -> Result<bool, TestErr> {
    let mut tx = db.pool.begin().await?;
    let ok = open_engage_storage::delivery::finish_ledger(
        &mut tx,
        message_id,
        lease,
        status,
        reason,
        provider_message_id,
        &json!({}),
    )
    .await?;
    tx.commit().await?;
    Ok(ok)
}

async fn claim_cleanup_job(
    db: &TestDb,
    job_id: Uuid,
    lease: Uuid,
) -> Result<Option<open_engage_storage::delivery::JobRecord>, TestErr> {
    let mut tx = db.pool.begin().await?;
    let jobs = open_engage_storage::delivery::claim_jobs(
        &mut tx,
        &["maintenance.cleanup"],
        lease,
        Utc::now() + Duration::minutes(5),
        "parity-test",
        100,
    )
    .await?;
    tx.commit().await?;
    Ok(jobs.into_iter().find(|j| j.job_id == job_id))
}

async fn journey_run_for(
    db: &TestDb,
    journey_id: Uuid,
    user_id: &str,
) -> Result<Option<open_engage_storage::journeys::JourneyRun>, TestErr> {
    let run_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT run_id FROM journeys.journey_runs \
         WHERE journey_id=$1 AND user_id=$2",
    )
    .bind(journey_id)
    .bind(user_id)
    .fetch_optional(&db.pool)
    .await?;
    match run_id {
        Some(id) => Ok(open_engage_storage::journeys::get_run(&db.pool, id).await?),
        None => Ok(None),
    }
}

async fn insert_event_and_signal(
    db: &TestDb,
    user_id: &str,
    event_type: &str,
    occurred_at: DateTime<Utc>,
) -> Result<Uuid, TestErr> {
    let event_id = Uuid::now_v7();
    let mut tx = db.pool.begin().await?;
    sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
         VALUES ($1,$2,$3,$4)",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user_id)
    .bind(event_type)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_signals \
           (signal_type, dedupe_key, event_id, event_type, user_id, occurred_at) \
         VALUES ('event', $1, $2, $3, $4, $5) ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(format!("event:{event_id}"))
    .bind(event_id)
    .bind(event_type)
    .bind(user_id)
    .bind(occurred_at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(event_id)
}

async fn insert_raw_event(
    db: &TestDb,
    event_id: Uuid,
    user_id: &str,
    event_type: &str,
    occurred_at: DateTime<Utc>,
) -> Result<u64, TestErr> {
    let res = sqlx::query(
        "INSERT INTO events.events (occurred_at, event_id, user_id, type) \
         VALUES ($1,$2,$3,$4) ON CONFLICT (occurred_at, event_id) DO NOTHING",
    )
    .bind(occurred_at)
    .bind(event_id)
    .bind(user_id)
    .bind(event_type)
    .execute(&db.pool)
    .await?;
    Ok(res.rows_affected())
}

async fn create_active_journey(
    db: &TestDb,
    name: &str,
    reentry_policy: &str,
    def: Value,
) -> Result<(Uuid, open_engage_storage::journeys::Journey), TestErr> {
    let journey =
        open_engage_storage::journeys::create_journey(&db.pool, name, reentry_policy, def, None)
            .await?;
    open_engage_storage::journeys::activate_journey(&db.pool, journey.journey_id, 1).await?;
    let active = open_engage_storage::journeys::get_active_journey(&db.pool, journey.journey_id)
        .await?
        .ok_or("journey not active")?;
    Ok((journey.journey_id, active))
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

    // ---------------- analytics rollup (real trigger + report query)
    {
        let start: i64 = 1_704_067_200; // 2024-01-01T00:00:00Z
        let rows = [
            (3600 + 10, "http", "usr_an_1"),
            (3600 + 20, "batch", "usr_an_2"),
            (4 * 3600, "sdk", "usr_an_3"),
            (5 * 3600, "import", "usr_an_4"),
            (0, "sdk", "usr_an_5"),
            (6 * 3600, "http", "usr_an_6"),
            (-3600, "http", "usr_an_7"),
        ];
        for (offset, source, user) in rows {
            sqlx::query(
                "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
                 VALUES (to_timestamp($1), $2, $3, 'analytics_parity', $4)",
            )
            .bind((start + offset) as f64)
            .bind(Uuid::now_v7())
            .bind(user)
            .bind(source)
            .execute(&db.pool)
            .await?;
        }
        let dup_id = Uuid::now_v7();
        let dup_at = (start + 2 * 3600) as f64;
        for _ in 0..2 {
            sqlx::query(
                "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
                 VALUES (to_timestamp($1), $2, 'usr_an_dup', 'analytics_parity', 'http') \
                 ON CONFLICT (occurred_at, event_id) DO NOTHING",
            )
            .bind(dup_at)
            .bind(dup_id)
            .execute(&db.pool)
            .await?;
        }
        let window = open_engage_storage::analytics::event_volume_hourly(
            &db.pool,
            start,
            start + 6 * 3600,
            2000,
        )
        .await?;
        let wider = open_engage_storage::analytics::event_volume_hourly(
            &db.pool,
            start,
            start + 7 * 3600,
            2000,
        )
        .await?;
        let project = |buckets: &[open_engage_storage::analytics::VolumeBucket]| {
            buckets
                .iter()
                .map(|b| {
                    json!({
                        "offset_hours": (b.bucket - start) / 3600,
                        "http": b.http,
                        "batch": b.batch,
                        "sdk": b.sdk,
                        "imported": b.imported,
                    })
                })
                .collect::<Vec<_>>()
        };
        let dup_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id=$1")
                .bind(dup_id)
                .fetch_one(&db.pool)
                .await?;
        let dup_bucket_http = wider
            .iter()
            .find(|b| b.bucket == start + 2 * 3600)
            .map(|b| b.http)
            .unwrap_or(0);
        out.insert(
            "analytics.scenario.hourly_rollup_gaps_boundary".to_string(),
            json!({
                "window": project(&window),
                "wider": project(&wider),
                "duplicate_event_rows": dup_rows,
                "duplicate_did_not_double_count": dup_bucket_http == 1,
            }),
        );
    }

    // ---------------- analytics: overview top journey tie ordering
    {
        let now = DateTime::parse_from_rfc3339("2024-06-15T12:00:00Z")?.with_timezone(&Utc);
        let start = now - Duration::days(7);
        let mut ids = Vec::new();
        for i in 1..=6 {
            ids.push(Uuid::parse_str(&format!(
                "0190a5c0-0000-7000-8000-00000000a00{i}"
            ))?);
        }
        for (idx, journey_id) in ids.iter().enumerate() {
            let name = format!("Parity tie journey {}", idx + 1);
            sqlx::query(
                "INSERT INTO journeys.journey_defs (journey_id, name, status) \
                 VALUES ($1, $2, 'draft')",
            )
            .bind(journey_id)
            .bind(&name)
            .execute(&db.pool)
            .await?;
            sqlx::query(
                "INSERT INTO journeys.journey_revisions \
                 (journey_id, version, definition, status) \
                 VALUES ($1, 1, '{}'::jsonb, 'active')",
            )
            .bind(journey_id)
            .execute(&db.pool)
            .await?;
            sqlx::query(
                "UPDATE journeys.journey_defs SET active_version=1, status='active' \
                 WHERE journey_id=$1",
            )
            .bind(journey_id)
            .execute(&db.pool)
            .await?;
        }
        let mut run_seq: i64 = 0;
        for (idx, journey_id) in ids.iter().enumerate() {
            let runs: i64 = if idx == 5 { 3 } else { 2 };
            for run_idx in 0..runs {
                run_seq += 1;
                let user_id = format!("usr_top_tie_{run_seq}");
                let started_at = start + Duration::minutes(run_seq * 10);
                let run_id: Uuid = sqlx::query_scalar(
                    "INSERT INTO journeys.journey_runs \
                     (journey_id, journey_version, user_id, status, started_at, ended_at) \
                     VALUES ($1, 1, $2, 'completed', $3, $3 + interval '1 hour') \
                     RETURNING run_id",
                )
                .bind(journey_id)
                .bind(&user_id)
                .bind(started_at)
                .fetch_one(&db.pool)
                .await?;
                if (idx == 0 && run_idx == 0) || (idx == 5 && run_idx == 0) {
                    sqlx::query(
                        "INSERT INTO journeys.journey_goals \
                         (run_id, journey_id, user_id, goal_key, occurred_at, recorded_at) \
                         VALUES ($1, $2, $3, 'purchase', $4, $4)",
                    )
                    .bind(run_id)
                    .bind(journey_id)
                    .bind(&user_id)
                    .bind(now - Duration::minutes(1))
                    .execute(&db.pool)
                    .await?;
                }
            }
        }
        let metrics = dashboard::overview_metrics(&db.pool, OverviewRange::Week, now).await?;
        let round6 = |value: Option<f64>| value.map(|v| (v * 1_000_000.0).round() / 1_000_000.0);
        let top: Vec<Value> = metrics
            .top_journeys
            .iter()
            .map(|j| {
                json!({
                    "journey_id": j.journey_id.to_string(),
                    "name": j.name,
                    "version": j.version,
                    "status": j.status,
                    "entered": j.entered,
                    "converted": j.converted,
                    "conversion_rate": round6(j.conversion_rate),
                })
            })
            .collect();
        out.insert(
            "analytics.scenario.overview_top_journey_ties".to_string(),
            json!({
                "range": metrics.range.as_str(),
                "start": metrics.start.to_rfc3339_opts(SecondsFormat::Secs, true),
                "end": metrics.end.to_rfc3339_opts(SecondsFormat::Secs, true),
                "top_journeys": top,
                "journeys_unavailable": metrics.journeys_unavailable,
                "conversions_current": metrics.conversions_current,
                "entered_current": metrics.entered_current,
                "conversion_rate": round6(metrics.conversion_rate()),
            }),
        );
    }

    // ---------------- analytics: overview late receipt vs cohort rates
    {
        let now = DateTime::parse_from_rfc3339("2024-02-02T12:00:00Z")?.with_timezone(&Utc);
        let start = now - Duration::hours(1);
        for (suffix, created_at, delivered_at) in [
            (
                "a1",
                start + Duration::minutes(5),
                start + Duration::minutes(10),
            ),
            ("c1", start + Duration::minutes(15), now),
            (
                "b1",
                start - Duration::minutes(50),
                start + Duration::minutes(15),
            ),
        ] {
            let message_id = format!("{suffix:0>64}");
            sqlx::query(
                "INSERT INTO delivery.send_ledger \
                 (message_id, user_id, channel, origin, idempotency_key, provider, status, \
                  attempts, created_at, updated_at, delivered_at) \
                 VALUES ($1, 'usr_late_receipt', 'email', 'api', $2, 'ses', 'delivered', 1, $3, $3, $4)",
            )
            .bind(&message_id)
            .bind(format!("api:{message_id}"))
            .bind(created_at)
            .bind(delivered_at)
            .execute(&db.pool)
            .await?;
        }
        let metrics = dashboard::overview_metrics(&db.pool, OverviewRange::Hour, now).await?;
        let delivered: Vec<i64> = metrics.series.iter().map(|b| b.delivered).collect();
        let email = metrics
            .channels
            .iter()
            .find(|c| c.channel == "email")
            .ok_or("email channel metric missing")?;
        out.insert(
            "analytics.scenario.overview_late_receipt".to_string(),
            json!({
                "range": metrics.range.as_str(),
                "start": metrics.start.to_rfc3339_opts(SecondsFormat::Secs, true),
                "end": metrics.end.to_rfc3339_opts(SecondsFormat::Secs, true),
                "series_delivered": delivered,
                "series_delivered_total": delivered.iter().sum::<i64>(),
                "messages_sent": metrics.messages_sent,
                "previous_messages_sent": metrics.previous_messages_sent,
                "email": {
                    "sent": email.sent,
                    "delivered": email.delivered,
                    "failed": email.failed,
                },
            }),
        );
    }

    // ---------------- analytics: late event insert and partition-moving update rollup
    {
        let base: i64 = 1_704_326_400; // 2024-01-04T00:00:00Z
        let e1 = Uuid::parse_str("0190a5c0-0000-7000-8000-00000000c001")?;
        let e2 = Uuid::parse_str("0190a5c0-0000-7000-8000-00000000c002")?;
        let e3 = Uuid::parse_str("0190a5c0-0000-7000-8000-00000000c003")?;
        let e4 = Uuid::parse_str("0190a5c0-0000-7000-8000-00000000c004")?;
        for (offset, event_id, source) in [
            (10i64, e1, "http"),
            (2 * 3600 + 30, e2, "sdk"),
            (20, e3, "batch"),
        ] {
            sqlx::query(
                "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
                 VALUES (to_timestamp($1), $2, 'usr_late_rollup', 'analytics_late_parity', $3)",
            )
            .bind((base + offset) as f64)
            .bind(event_id)
            .bind(source)
            .execute(&db.pool)
            .await?;
        }
        let late_view = open_engage_storage::analytics::event_volume_hourly(
            &db.pool,
            base,
            base + 3 * 3600,
            2000,
        )
        .await?;
        let project = |buckets: &[open_engage_storage::analytics::VolumeBucket]| {
            buckets
                .iter()
                .map(|b| {
                    json!({
                        "offset_hours": (b.bucket - base) / 3600,
                        "http": b.http,
                        "batch": b.batch,
                        "sdk": b.sdk,
                        "imported": b.imported,
                    })
                })
                .collect::<Vec<_>>()
        };
        let late_insert_bucket = project(&late_view)
            .into_iter()
            .next()
            .ok_or("late rollup bucket missing")?;
        for _ in 0..2 {
            sqlx::query(
                "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
                 VALUES (to_timestamp($1), $2, 'usr_late_rollup', 'analytics_late_parity', 'http') \
                 ON CONFLICT (occurred_at, event_id) DO NOTHING",
            )
            .bind((base + 3600 + 15) as f64)
            .bind(e4)
            .execute(&db.pool)
            .await?;
        }
        sqlx::query(
            "UPDATE events.events SET occurred_at = to_timestamp($1) \
             WHERE occurred_at = to_timestamp($2) AND event_id = $3",
        )
        .bind((base + 3600 + 1200) as f64)
        .bind((base + 20) as f64)
        .bind(e3)
        .execute(&db.pool)
        .await?;
        let window = open_engage_storage::analytics::event_volume_hourly(
            &db.pool,
            base,
            base + 3 * 3600,
            2000,
        )
        .await?;
        let duplicate_event_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id=$1")
                .bind(e4)
                .fetch_one(&db.pool)
                .await?;
        out.insert(
            "analytics.scenario.event_volume_late_rollup".to_string(),
            json!({
                "late_insert_bucket": late_insert_bucket,
                "window": project(&window),
                "duplicate_event_rows": duplicate_event_rows,
            }),
        );
    }

    // ---------------- SES callbacks and suppressions
    {
        let mut messages = Vec::new();
        let mut users = Vec::new();
        for (name, byte) in [
            ("usr_ses_delivery", 0x11u8),
            ("usr_ses_bounce", 0x22),
            ("usr_ses_transient", 0x33),
            ("usr_ses_complaint", 0x44),
            ("usr_ses_reject", 0x55),
            ("usr_ses_render", 0x66),
        ] {
            seed_profile(
                db,
                name,
                json!({"email": format!("{name}@example.invalid")}),
            )
            .await?;
            let msg = seed_ledger_with(db, "email", "ses", name, Some(vec![byte; 32])).await?;
            messages.push(msg);
            users.push((name, byte));
        }
        for (i, msg) in messages.iter().enumerate() {
            set_ledger_provider_id(db, msg, &format!("ses-parity-{}", i + 1)).await?;
        }
        let msg_delivery = &messages[0];
        let msg_bounce = &messages[1];
        let msg_transient = &messages[2];
        let msg_complaint = &messages[3];
        let msg_reject = &messages[4];
        let msg_render = &messages[5];

        let send = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-1:send", "ses-parity-1", "Send", None),
        )
        .await?;
        let subscription = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event(
                "ses-parity-1:subscription",
                "ses-parity-1",
                "Subscription",
                None,
            ),
        )
        .await?;
        let delivered = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-1:delivery", "ses-parity-1", "Delivery", None),
        )
        .await?;
        let dup = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-1:delivery", "ses-parity-1", "Delivery", None),
        )
        .await?;
        let opened = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-1:open", "ses-parity-1", "Open", None),
        )
        .await?;
        let clicked = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-1:click", "ses-parity-1", "Click", None),
        )
        .await?;
        let after_click = ledger_status_reason(db, msg_delivery).await?;

        let bounce = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event(
                "ses-parity-2:bounce",
                "ses-parity-2",
                "Bounce",
                Some("Permanent"),
            ),
        )
        .await?;
        let bounce_state = ledger_status_reason(db, msg_bounce).await?;
        let transient = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event(
                "ses-parity-3:bounce",
                "ses-parity-3",
                "Bounce",
                Some("Transient"),
            ),
        )
        .await?;
        let transient_state = ledger_status_reason(db, msg_transient).await?;
        let complaint = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-4:complaint", "ses-parity-4", "Complaint", None),
        )
        .await?;
        let complaint_state = ledger_status_reason(db, msg_complaint).await?;
        let reject = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event("ses-parity-5:reject", "ses-parity-5", "Reject", None),
        )
        .await?;
        let reject_state = ledger_status_reason(db, msg_reject).await?;
        let render = apply_ses_event(
            &db.pool,
            &cfg,
            &ses_event(
                "ses-parity-6:render",
                "ses-parity-6",
                "Rendering Failure",
                None,
            ),
        )
        .await?;
        let render_state = ledger_status_reason(db, msg_render).await?;

        let events: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT provider_event_id, event_type, status FROM delivery.provider_events \
             WHERE provider='ses' AND provider_message_id LIKE 'ses-parity-%' \
             ORDER BY provider_event_id",
        )
        .fetch_all(&db.pool)
        .await?;
        out.insert(
            "delivery.provider.ses_callbacks_and_suppression".to_string(),
            json!({
                "outcomes": {
                    "send": format!("{send:?}"),
                    "subscription": format!("{subscription:?}"),
                    "delivery": format!("{delivered:?}"),
                    "duplicate": format!("{dup:?}"),
                    "open": format!("{opened:?}"),
                    "click": format!("{clicked:?}"),
                    "bounce": format!("{bounce:?}"),
                    "transient": format!("{transient:?}"),
                    "complaint": format!("{complaint:?}"),
                    "reject": format!("{reject:?}"),
                    "render": format!("{render:?}"),
                },
                "ledger": {
                    "delivery_clicked": [after_click.0, after_click.1],
                    "bounce": [bounce_state.0, bounce_state.1],
                    "transient": [transient_state.0, transient_state.1],
                    "complaint": [complaint_state.0, complaint_state.1],
                    "reject": [reject_state.0, reject_state.1],
                    "render": [render_state.0, render_state.1],
                },
                "suppressions": {
                    "bounce": suppression_source(db, "email", &[0x22; 32], "bounce").await?,
                    "soft_bounce": suppression_source(db, "email", &[0x33; 32], "bounce").await?,
                    "complaint": suppression_source(db, "email", &[0x44; 32], "complaint").await?,
                },
                "provider_events": events.iter().map(|(id, ty, status)| json!({
                    "id": id, "event_type": ty, "status": status,
                })).collect::<Vec<_>>(),
                "user_count": users.len(),
            }),
        );
    }

    // ---------------- Twilio failed transitions
    {
        let mut ledgers = Vec::new();
        for (name, byte, pid) in [
            ("usr_tw_sent", 0x71u8, "SM_PARITY_SENT"),
            ("usr_tw_undelivered", 0x72, "SM_PARITY_UNDELIVERED"),
            ("usr_tw_failed", 0x73, "SM_PARITY_FAILED"),
            ("usr_tw_canceled", 0x74, "SM_PARITY_CANCELED"),
            ("usr_tw_partial", 0x75, "SM_PARITY_PARTIAL"),
            ("usr_tw_delivered", 0x76, "SM_PARITY_DELIVERED"),
        ] {
            seed_profile(db, name, json!({})).await?;
            let msg = seed_ledger_with(db, "sms", "twilio", name, Some(vec![byte; 32])).await?;
            set_ledger_provider_id(db, &msg, pid).await?;
            ledgers.push(msg);
        }
        let sid_sent = "SM_PARITY_SENT";
        let mut ignored_outcomes = BTreeMap::new();
        for status in ["accepted", "scheduled", "queued", "read"] {
            let outcome =
                apply_twilio_event(&db.pool, &cfg, &twilio_status_event(sid_sent, status, None))
                    .await?;
            ignored_outcomes.insert(status, format!("{outcome:?}"));
        }
        let sent = apply_twilio_event(&db.pool, &cfg, &twilio_status_event(sid_sent, "sent", None))
            .await?;
        let duplicate =
            apply_twilio_event(&db.pool, &cfg, &twilio_status_event(sid_sent, "sent", None))
                .await?;
        let sent_state = ledger_status_reason(db, &ledgers[0]).await?;
        let delivered = apply_twilio_event(
            &db.pool,
            &cfg,
            &twilio_status_event(sid_sent, "delivered", None),
        )
        .await?;
        let delivered_state = ledger_status_reason(db, &ledgers[0]).await?;
        let undelivered = apply_twilio_event(
            &db.pool,
            &cfg,
            &twilio_status_event("SM_PARITY_UNDELIVERED", "undelivered", Some("30003")),
        )
        .await?;
        let undelivered_state = ledger_status_reason(db, &ledgers[1]).await?;
        let undelivered_code: Option<String> = sqlx::query_scalar(
            "SELECT metadata->>'twilio_error_code' FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&ledgers[1])
        .fetch_one(&db.pool)
        .await?;
        let failed = apply_twilio_event(
            &db.pool,
            &cfg,
            &twilio_status_event("SM_PARITY_FAILED", "failed", Some("30004")),
        )
        .await?;
        let failed_state = ledger_status_reason(db, &ledgers[2]).await?;
        let canceled = apply_twilio_event(
            &db.pool,
            &cfg,
            &twilio_status_event("SM_PARITY_CANCELED", "canceled", None),
        )
        .await?;
        let canceled_state = ledger_status_reason(db, &ledgers[3]).await?;
        let partial = apply_twilio_event(
            &db.pool,
            &cfg,
            &twilio_status_event("SM_PARITY_PARTIAL", "partially_delivered", None),
        )
        .await?;
        let partial_state = ledger_status_reason(db, &ledgers[4]).await?;
        let direct_delivered = apply_twilio_event(
            &db.pool,
            &cfg,
            &twilio_status_event("SM_PARITY_DELIVERED", "delivered", None),
        )
        .await?;
        let direct_state = ledger_status_reason(db, &ledgers[5]).await?;
        let events: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT provider_event_id, event_type, status FROM delivery.provider_events \
             WHERE provider='twilio' AND provider_message_id LIKE 'SM_PARITY_%' \
             ORDER BY provider_event_id",
        )
        .fetch_all(&db.pool)
        .await?;
        out.insert(
            "delivery.provider.twilio_failed_transitions".to_string(),
            json!({
                "ignored": ignored_outcomes,
                "sent": {
                    "outcome": format!("{sent:?}"),
                    "duplicate": format!("{duplicate:?}"),
                    "ledger": [sent_state.0, sent_state.1],
                },
                "delivered": {
                    "outcome": format!("{delivered:?}"),
                    "ledger": [delivered_state.0, delivered_state.1],
                },
                "direct_delivered": {
                    "outcome": format!("{direct_delivered:?}"),
                    "ledger": [direct_state.0, direct_state.1],
                },
                "undelivered": {
                    "outcome": format!("{undelivered:?}"),
                    "ledger": [undelivered_state.0, undelivered_state.1],
                    "error_code": undelivered_code,
                },
                "failed": {
                    "outcome": format!("{failed:?}"),
                    "ledger": [failed_state.0, failed_state.1],
                },
                "canceled": {
                    "outcome": format!("{canceled:?}"),
                    "ledger": [canceled_state.0, canceled_state.1],
                },
                "partially_delivered": {
                    "outcome": format!("{partial:?}"),
                    "ledger": [partial_state.0, partial_state.1],
                },
                "provider_events": events.iter().map(|(id, ty, status)| json!({
                    "id": id, "event_type": ty, "status": status,
                })).collect::<Vec<_>>(),
            }),
        );
    }

    // ---------------- ambiguous send reconciliation
    {
        let mut messages = Vec::new();
        for i in 0..4 {
            let user = format!("usr_amb_{i}");
            seed_profile(db, &user, json!({})).await?;
            let msg =
                seed_ledger_with(db, "sms", "twilio", &user, Some(vec![0x90u8 + i as u8; 32]))
                    .await?;
            messages.push(msg);
        }
        for (i, msg) in messages.iter().enumerate() {
            if i != 1 {
                set_ledger_provider_id(db, msg, &format!("SM_AMB_{i}")).await?;
            }
        }
        for msg in &messages[..3] {
            sqlx::query(
                "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
                 lease_until=clock_timestamp() - interval '1 minute' WHERE message_id=$1",
            )
            .bind(msg)
            .execute(&db.pool)
            .await?;
        }
        sqlx::query(
            "UPDATE delivery.send_ledger SET status='sending', lease_id=uuidv7(), \
             lease_until=clock_timestamp() + interval '10 minutes' WHERE message_id=$1",
        )
        .bind(&messages[3])
        .execute(&db.pool)
        .await?;
        let mut tx = db.pool.begin().await?;
        open_engage_storage::delivery::insert_job(
            &mut tx,
            "delivery.send",
            &json!({"message_id": messages[2]}),
            Some(&format!("parity-amb-{}", messages[2])),
            5,
            None,
        )
        .await?;
        tx.commit().await?;
        let reconciled = open_engage_storage::delivery::reconcile_stale_sending(&db.pool).await?;
        let mut states = Vec::new();
        for msg in &messages {
            let row: (String, Option<String>, Option<String>, bool) = sqlx::query_as(
                "SELECT status, status_reason, metadata->>'manual_review_required', \
                        (lease_id IS NOT NULL OR lease_until IS NOT NULL) \
                 FROM delivery.send_ledger WHERE message_id=$1",
            )
            .bind(msg)
            .fetch_one(&db.pool)
            .await?;
            states.push(json!({
                "status": row.0,
                "reason": row.1,
                "manual_review_required": row.2 == Some("true".to_string()),
                "still_leased": row.3,
            }));
        }
        let job_status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM delivery.jobs \
             WHERE kind='delivery.send' AND payload->>'message_id'=$1",
        )
        .bind(&messages[2])
        .fetch_optional(&db.pool)
        .await?;
        out.insert(
            "delivery.scenario.ambiguous_reconcile".to_string(),
            json!({
                "reconciled_rows": reconciled,
                "ledgers": states,
                "pending_job_status": job_status,
            }),
        );
    }

    // ---------------- ledger lifecycle + job DLQ
    {
        let msg1 =
            seed_ledger_with(db, "sms", "twilio", "usr_life_1", Some(vec![0xa1; 32])).await?;
        let msg2 =
            seed_ledger_with(db, "sms", "twilio", "usr_life_2", Some(vec![0xa2; 32])).await?;
        let msg3 =
            seed_ledger_with(db, "sms", "twilio", "usr_life_3", Some(vec![0xa3; 32])).await?;
        let msg4 =
            seed_ledger_with(db, "sms", "twilio", "usr_life_4", Some(vec![0xa4; 32])).await?;
        for user in ["usr_life_1", "usr_life_2", "usr_life_3", "usr_life_4"] {
            seed_profile(db, user, json!({})).await?;
        }

        let mut tx = db.pool.begin().await?;
        let held_future = open_engage_storage::delivery::hold_ledger(
            &mut tx,
            &msg1,
            Utc::now() + Duration::hours(1),
            "quiet_hours",
        )
        .await?;
        tx.commit().await?;
        let blocked_future = claim_ledger_once(db, &msg1, Uuid::now_v7()).await?;
        let mut tx = db.pool.begin().await?;
        let held_due = open_engage_storage::delivery::hold_ledger(
            &mut tx,
            &msg1,
            Utc::now() - Duration::seconds(1),
            "quiet_hours",
        )
        .await?;
        tx.commit().await?;
        let lease1 = Uuid::now_v7();
        let claimed = claim_ledger_once(db, &msg1, lease1).await?;
        let finished =
            finish_ledger_once(db, &msg1, lease1, "accepted", None, Some("life-prov-1")).await?;
        let second_finish =
            finish_ledger_once(db, &msg1, lease1, "accepted", None, Some("life-prov-1")).await?;
        let state1 = ledger_status_reason(db, &msg1).await?;

        let lease2 = Uuid::now_v7();
        let claimed2 = claim_ledger_once(db, &msg2, lease2).await?;
        let failed2 =
            finish_ledger_once(db, &msg2, lease2, "failed", Some("provider_rejected"), None)
                .await?;
        let state2 = ledger_status_reason(db, &msg2).await?;

        let mut tx = db.pool.begin().await?;
        let suppressed3 =
            open_engage_storage::delivery::suppress_ledger(&mut tx, &msg3, "bounce").await?;
        tx.commit().await?;
        let claim_suppressed = claim_ledger_once(db, &msg3, Uuid::now_v7()).await?;
        let mut tx = db.pool.begin().await?;
        let requeue_suppressed =
            open_engage_storage::delivery::requeue_ledger(&mut tx, &msg3, None, Some("nope"))
                .await?;
        tx.commit().await?;
        let state3 = ledger_status_reason(db, &msg3).await?;

        let lease4a = Uuid::now_v7();
        let claimed4a = claim_ledger_once(db, &msg4, lease4a).await?;
        let mut tx = db.pool.begin().await?;
        let requeued4 = open_engage_storage::delivery::requeue_ledger(
            &mut tx,
            &msg4,
            None,
            Some("provider_rate_limited"),
        )
        .await?;
        tx.commit().await?;
        let lease4b = Uuid::now_v7();
        let claimed4b = claim_ledger_once(db, &msg4, lease4b).await?;
        let finished4 =
            finish_ledger_once(db, &msg4, lease4b, "accepted", None, Some("life-prov-4")).await?;
        let state4: (String, Option<String>, i32) = sqlx::query_as(
            "SELECT status, status_reason, attempts FROM delivery.send_ledger WHERE message_id=$1",
        )
        .bind(&msg4)
        .fetch_one(&db.pool)
        .await?;

        let mut tx = db.pool.begin().await?;
        let job_id = open_engage_storage::delivery::insert_job(
            &mut tx,
            "maintenance.cleanup",
            &json!({"scope": "parity"}),
            None,
            2,
            None,
        )
        .await?
        .ok_or("cleanup job insert")?;
        tx.commit().await?;
        let job_state = |job: &open_engage_storage::delivery::JobRecord| {
            json!({
                "status": job.status,
                "attempt": job.attempt,
                "last_error": job.last_error,
            })
        };
        let lj1 = Uuid::now_v7();
        let job1 = claim_cleanup_job(db, job_id, lj1)
            .await?
            .ok_or("job claim 1")?;
        let after_claim = job_state(&job1);
        let mut tx = db.pool.begin().await?;
        let fail_non_dead = open_engage_storage::delivery::fail_job(
            &mut tx,
            job_id,
            lj1,
            "transient",
            Utc::now() - Duration::seconds(1),
            false,
        )
        .await?;
        tx.commit().await?;
        let after_fail = job_state(
            &open_engage_storage::delivery::get_job(&db.pool, job_id)
                .await?
                .ok_or("job missing")?,
        );
        let lj2 = Uuid::now_v7();
        let job2 = claim_cleanup_job(db, job_id, lj2)
            .await?
            .ok_or("job claim 2")?;
        let after_reclaim = job_state(&job2);
        let mut tx = db.pool.begin().await?;
        let rescheduled = open_engage_storage::delivery::reschedule_job(
            &mut tx,
            job_id,
            lj2,
            Utc::now() - Duration::seconds(1),
            "deferred",
        )
        .await?;
        tx.commit().await?;
        let after_reschedule = job_state(
            &open_engage_storage::delivery::get_job(&db.pool, job_id)
                .await?
                .ok_or("job missing")?,
        );
        let lj3 = Uuid::now_v7();
        let job3 = claim_cleanup_job(db, job_id, lj3)
            .await?
            .ok_or("job claim 3")?;
        let after_third_claim = job_state(&job3);
        let mut tx = db.pool.begin().await?;
        let dead = open_engage_storage::delivery::fail_job(
            &mut tx,
            job_id,
            lj3,
            "permanent",
            Utc::now() - Duration::seconds(1),
            true,
        )
        .await?;
        tx.commit().await?;
        let after_dead = job_state(
            &open_engage_storage::delivery::get_job(&db.pool, job_id)
                .await?
                .ok_or("job missing")?,
        );
        let dead_lettered: bool = sqlx::query_scalar(
            "SELECT dead_lettered_at IS NOT NULL FROM delivery.jobs WHERE job_id=$1",
        )
        .bind(job_id)
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "delivery.scenario.ledger_lifecycle_and_dlq".to_string(),
            json!({
                "hold_and_claim": {
                    "held_future": held_future,
                    "blocked_future": blocked_future,
                    "held_due": held_due,
                    "claimed": claimed,
                    "finished": finished,
                    "second_finish": second_finish,
                    "state": [state1.0, state1.1],
                    "provider_message_id": sqlx::query_scalar::<_, Option<String>>(
                        "SELECT provider_message_id FROM delivery.send_ledger WHERE message_id=$1",
                    ).bind(&msg1).fetch_one(&db.pool).await?,
                },
                "failed": {
                    "claimed": claimed2,
                    "finished": failed2,
                    "state": [state2.0, state2.1],
                },
                "suppressed": {
                    "suppressed": suppressed3,
                    "claim_after_suppress": claim_suppressed,
                    "requeue_after_suppress": requeue_suppressed,
                    "state": [state3.0, state3.1],
                },
                "requeue": {
                    "claimed_first": claimed4a,
                    "requeued": requeued4,
                    "claimed_second": claimed4b,
                    "finished": finished4,
                    "status": state4.0,
                    "reason": state4.1,
                    "attempts": state4.2,
                },
                "dlq": {
                    "after_claim": after_claim,
                    "fail_non_dead": fail_non_dead,
                    "after_fail": after_fail,
                    "after_reclaim": after_reclaim,
                    "rescheduled": rescheduled,
                    "after_reschedule": after_reschedule,
                    "after_third_claim": after_third_claim,
                    "dead": dead,
                    "after_dead": after_dead,
                    "dead_lettered": dead_lettered,
                },
            }),
        );
    }

    // ---------------- journeys: event trigger + condition + goal
    {
        seed_profile(db, "usr_j_evt_gold", json!({"plan": "gold"})).await?;
        seed_profile(db, "usr_j_evt_bronze", json!({"plan": "bronze"})).await?;
        let def = json!({
            "name": "parity event trigger goal",
            "trigger": {"type": "event", "event": "journey_evt_signup"},
            "entry_conditions": {
                "type": "attribute",
                "attribute": "plan",
                "op": "eq",
                "value": "gold"
            },
            "exit_conditions": [],
            "goals": [{"name": "purchase", "event": "journey_paid", "window": "P7D"}],
            "entry_node_id": "wait_paid",
            "nodes": [
                {"id": "wait_paid", "type": "wait_until_event", "event": "journey_paid", "timeout": "P7D"},
                {"id": "goal_purchase", "type": "goal", "goal": "purchase"},
                {"id": "end_done", "type": "end", "outcome": "completed"},
                {"id": "end_timeout", "type": "end", "outcome": "completed"}
            ],
            "edges": [
                {"from": "wait_paid", "to": "goal_purchase", "label": "matched"},
                {"from": "goal_purchase", "to": "end_done", "label": "next"},
                {"from": "wait_paid", "to": "end_timeout", "label": "timeout"}
            ]
        });
        let (jid, _) =
            create_active_journey(db, "parity event trigger goal", "always", def).await?;
        let at = Utc::now();
        insert_event_and_signal(db, "usr_j_evt_gold", "journey_evt_signup", at).await?;
        insert_event_and_signal(db, "usr_j_evt_bronze", "journey_evt_signup", at).await?;
        journeys::tick(&db.pool, &cfg).await?;
        let gold_run: Option<Uuid> = sqlx::query_scalar(
            "SELECT run_id FROM journeys.journey_runs \
             WHERE journey_id=$1 AND user_id='usr_j_evt_gold'",
        )
        .bind(jid)
        .fetch_optional(&db.pool)
        .await?;
        let bronze_runs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs \
             WHERE journey_id=$1 AND user_id='usr_j_evt_bronze'",
        )
        .bind(jid)
        .fetch_one(&db.pool)
        .await?;
        let waiting_status = match gold_run {
            Some(run_id) => open_engage_storage::journeys::get_run(&db.pool, run_id)
                .await?
                .map(|r| r.status),
            None => None,
        };
        insert_event_and_signal(
            db,
            "usr_j_evt_gold",
            "journey_paid",
            at + Duration::seconds(1),
        )
        .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let finished = match gold_run {
            Some(run_id) => open_engage_storage::journeys::get_run(&db.pool, run_id).await?,
            None => None,
        };
        let goal_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_goals \
             WHERE journey_id=$1 AND user_id='usr_j_evt_gold' AND goal_key='purchase'",
        )
        .bind(jid)
        .fetch_one(&db.pool)
        .await?;
        out.insert(
            "journeys.scenario.event_trigger_condition_goal".to_string(),
            json!({
                "gold_entered": gold_run.is_some(),
                "waiting_status": waiting_status,
                "bronze_runs": bronze_runs,
                "final_status": finished.as_ref().map(|r| r.status.clone()),
                "end_reason": finished.as_ref().and_then(|r| r.end_reason.clone()),
                "goal_name": finished.as_ref().and_then(|r| r.goal_name.clone()),
                "goal_rows": goal_rows,
            }),
        );
    }

    // ---------------- journeys: dynamic segment trigger
    {
        seed_profile(db, "usr_j_seg_in", json!({"journey_cohort": "alpha"})).await?;
        seed_profile(db, "usr_j_seg_out", json!({"journey_cohort": "beta"})).await?;
        let rule = json!({
            "type": "attribute",
            "attribute": "journey_cohort",
            "op": "eq",
            "value": "alpha"
        });
        let seg = seg_store::create_segment(
            &db.pool,
            "parity journey dynamic",
            None,
            "dynamic",
            Some(rule),
            None,
        )
        .await?;
        segments::tick(&db.pool, &cfg).await?;
        let initial_members: BTreeSet<String> = seg_store::member_ids(&db.pool, seg.segment_id)
            .await?
            .into_iter()
            .collect();
        let def = json!({
            "name": "parity segment trigger",
            "trigger": {"type": "segment_enter", "segment_id": seg.segment_id},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "wait_seg",
            "nodes": [
                {"id": "wait_seg", "type": "wait_duration", "duration": "P1D"},
                {"id": "end_seg", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "wait_seg", "to": "end_seg", "label": "next"}]
        });
        let (jid, _) = create_active_journey(db, "parity segment trigger", "always", def).await?;
        journeys::tick(&db.pool, &cfg).await?;
        let in_initial = journey_run_for(db, jid, "usr_j_seg_in").await?;
        let out_initial = journey_run_for(db, jid, "usr_j_seg_out").await?;
        sqlx::query(
            "UPDATE identity.profiles SET attributes = attributes || '{\"journey_cohort\":\"alpha\"}'::jsonb \
             WHERE user_id='usr_j_seg_out'",
        )
        .execute(&db.pool)
        .await?;
        seg_store::upsert_dirty(&db.pool, "usr_j_seg_out", &[seg.segment_id], "profile").await?;
        segments::tick(&db.pool, &cfg).await?;
        journeys::tick(&db.pool, &cfg).await?;
        let members_after: BTreeSet<String> = seg_store::member_ids(&db.pool, seg.segment_id)
            .await?
            .into_iter()
            .collect();
        let out_after = journey_run_for(db, jid, "usr_j_seg_out").await?;
        sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' \
             WHERE user_id='usr_j_seg_in'",
        )
        .execute(&db.pool)
        .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let in_final = journey_run_for(db, jid, "usr_j_seg_in").await?;
        let out_final = journey_run_for(db, jid, "usr_j_seg_out").await?;
        out.insert(
            "journeys.scenario.segment_trigger_dynamic_membership".to_string(),
            json!({
                "initial_in_member": initial_members.contains("usr_j_seg_in"),
                "initial_out_member": initial_members.contains("usr_j_seg_out"),
                "initial_in_run_status": in_initial.as_ref().map(|r| r.status.clone()),
                "initial_out_has_run": out_initial.is_some(),
                "after_update_out_member": members_after.contains("usr_j_seg_out"),
                "after_update_out_run_status": out_after.as_ref().map(|r| r.status.clone()),
                "final_in_status": in_final.as_ref().map(|r| r.status.clone()),
                "final_out_status": out_final.as_ref().map(|r| r.status.clone()),
            }),
        );
    }

    // ---------------- journeys: scheduled trigger on static segment
    {
        seed_profile(db, "usr_j_sched_member", json!({})).await?;
        seed_profile(db, "usr_j_sched_other", json!({})).await?;
        let seg = seg_store::create_segment(
            &db.pool,
            "parity journey scheduled",
            None,
            "static",
            None,
            None,
        )
        .await?;
        seg_store::import_static_members(
            &db.pool,
            seg.segment_id,
            1,
            &["usr_j_sched_member".to_string()],
        )
        .await?;
        let def = json!({
            "name": "parity scheduled trigger",
            "trigger": {
                "type": "scheduled",
                "cron": "* * * * *",
                "timezone": "UTC",
                "segment_id": seg.segment_id
            },
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "wait_sched",
            "nodes": [
                {"id": "wait_sched", "type": "wait_duration", "duration": "P1D"},
                {"id": "end_sched", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "wait_sched", "to": "end_sched", "label": "next"}]
        });
        let (jid, _) = create_active_journey(db, "parity scheduled trigger", "always", def).await?;
        journeys::tick(&db.pool, &cfg).await?;
        let member_run: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, context->>'trigger_type' FROM journeys.journey_runs \
             WHERE journey_id=$1 AND user_id='usr_j_sched_member'",
        )
        .bind(jid)
        .fetch_optional(&db.pool)
        .await?;
        let other_runs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_runs \
             WHERE journey_id=$1 AND user_id='usr_j_sched_other'",
        )
        .bind(jid)
        .fetch_one(&db.pool)
        .await?;
        let signal_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journeys.journey_signals \
             WHERE signal_type='scheduled' AND payload->>'journey_id'=$1",
        )
        .bind(jid.to_string())
        .fetch_one(&db.pool)
        .await?;
        open_engage_storage::journeys::pause_journey(&db.pool, jid, false).await?;
        out.insert(
            "journeys.scenario.scheduled_trigger_static_segment".to_string(),
            json!({
                "member_run_status": member_run.as_ref().map(|r| r.0.clone()),
                "member_trigger_type": member_run.as_ref().and_then(|r| r.1.clone()),
                "other_runs": other_runs,
                "scheduled_signal_count": signal_count,
            }),
        );
    }

    // ---------------- journeys: A/B split routing and goal
    {
        let def = json!({
            "name": "parity ab split goal",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [{"name": "ab_goal", "event": "journey_ab_paid", "window": "P7D"}],
            "entry_node_id": "split",
            "nodes": [
                {
                    "id": "split",
                    "type": "ab_split",
                    "variants": [
                        {"key": "control", "weight": 50},
                        {"key": "variant_b", "weight": 50}
                    ]
                },
                {"id": "end_control", "type": "end", "outcome": "completed"},
                {"id": "goal_ab", "type": "goal", "goal": "ab_goal"},
                {"id": "end_variant", "type": "end", "outcome": "completed"}
            ],
            "edges": [
                {"from": "split", "to": "end_control", "label": "control"},
                {"from": "split", "to": "goal_ab", "label": "variant_b"},
                {"from": "goal_ab", "to": "end_variant", "label": "next"}
            ]
        });
        let (jid, active) =
            create_active_journey(db, "parity ab split goal", "always", def).await?;
        let variants = vec![
            ("control".to_string(), 50i64),
            ("variant_b".to_string(), 50i64),
        ];
        let mut seen_control = false;
        let mut seen_variant_b = false;
        let mut all_completed = true;
        let mut context_matches_formula = true;
        let mut goal_only_variant_b = true;
        let mut control_runs = 0usize;
        let mut variant_b_runs = 0usize;
        let mut created_runs = 0usize;
        for i in 0..64 {
            if seen_control && seen_variant_b {
                break;
            }
            let user = format!("usr_j_ab_{i}");
            seed_profile(db, &user, json!({})).await?;
            let Some(run) =
                journeys::try_create_run(&db.pool, &active, &user, "api", json!({})).await?
            else {
                continue;
            };
            created_runs += 1;
            journeys::tick(&db.pool, &cfg).await?;
            let finished = open_engage_storage::journeys::get_run(&db.pool, run.run_id)
                .await?
                .ok_or("ab run disappeared")?;
            let chosen = finished
                .context
                .get("split")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let expected = journeys::ab_variant(jid, run.run_id, "split", &variants);
            if chosen != expected {
                context_matches_formula = false;
            }
            match chosen.as_str() {
                "control" => {
                    seen_control = true;
                    control_runs += 1;
                    if finished.goal_name.is_some() {
                        goal_only_variant_b = false;
                    }
                }
                "variant_b" => {
                    seen_variant_b = true;
                    variant_b_runs += 1;
                    if finished.goal_name.as_deref() != Some("ab_goal") {
                        goal_only_variant_b = false;
                    }
                }
                _ => context_matches_formula = false,
            }
            if finished.status != "completed" {
                all_completed = false;
            }
        }
        let goal_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_goals WHERE journey_id=$1")
                .bind(jid)
                .fetch_one(&db.pool)
                .await?;
        out.insert(
            "journeys.scenario.ab_split_routing_and_goal".to_string(),
            json!({
                "both_variants_observed": seen_control && seen_variant_b,
                "multiple_runs_created": created_runs >= 2,
                "all_completed": all_completed,
                "context_matches_formula": context_matches_formula,
                "goal_only_variant_b": goal_only_variant_b,
                "goal_rows_match_variant_b": goal_rows == variant_b_runs as i64,
                "control_has_no_goal": control_runs > 0 && goal_only_variant_b,
            }),
        );
    }

    // ---------------- journeys: exit while waiting
    {
        seed_profile(db, "usr_j_exit_wait", json!({"plan": "active"})).await?;
        let def = json!({
            "name": "parity exit waiting",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [
                {"type": "attribute", "attribute": "plan", "op": "eq", "value": "cancelled"}
            ],
            "goals": [],
            "entry_node_id": "wait_exit",
            "nodes": [
                {"id": "wait_exit", "type": "wait_duration", "duration": "P1D"},
                {"id": "end_exit", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "wait_exit", "to": "end_exit", "label": "next"}]
        });
        let (jid, active) = create_active_journey(db, "parity exit waiting", "always", def).await?;
        let run = journeys::try_create_run(&db.pool, &active, "usr_j_exit_wait", "api", json!({}))
            .await?
            .ok_or("exit run")?;
        journeys::tick(&db.pool, &cfg).await?;
        let waiting_status = open_engage_storage::journeys::get_run(&db.pool, run.run_id)
            .await?
            .map(|r| r.status);
        sqlx::query(
            "UPDATE identity.profiles SET attributes = attributes || '{\"plan\":\"cancelled\"}'::jsonb \
             WHERE user_id='usr_j_exit_wait'",
        )
        .execute(&db.pool)
        .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let final_run = open_engage_storage::journeys::get_run(&db.pool, run.run_id)
            .await?
            .ok_or("exit run disappeared")?;
        let waiter: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT status, fired_reason FROM journeys.journey_waiters WHERE run_id=$1",
        )
        .bind(run.run_id)
        .fetch_optional(&db.pool)
        .await?;
        let ledger_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM delivery.send_ledger WHERE run_id=$1")
                .bind(run.run_id)
                .fetch_one(&db.pool)
                .await?;
        out.insert(
            "journeys.scenario.exit_while_waiting".to_string(),
            json!({
                "waiting_status": waiting_status,
                "final_status": final_run.status,
                "end_reason": final_run.end_reason,
                "waiter_status": waiter.as_ref().map(|w| w.0.clone()),
                "waiter_reason": waiter.as_ref().and_then(|w| w.1.clone()),
                "ledger_rows": ledger_rows,
                "journey_id_has_run": final_run.journey_id == jid,
            }),
        );
    }

    // ---------------- journeys: re-entry policy + frequency cap
    {
        seed_profile(db, "usr_j_reentry", json!({})).await?;
        let def = json!({
            "name": "parity reentry cap",
            "trigger": {
                "type": "api",
                "frequency_cap": {"window": "24h", "max": 1}
            },
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "end_reentry",
            "nodes": [{"id": "end_reentry", "type": "end", "outcome": "completed"}],
            "edges": []
        });
        let (jid, active) = create_active_journey(db, "parity reentry cap", "always", def).await?;
        let first =
            journeys::try_create_run(&db.pool, &active, "usr_j_reentry", "api", json!({})).await?;
        journeys::tick(&db.pool, &cfg).await?;
        let first_status = match &first {
            Some(run) => open_engage_storage::journeys::get_run(&db.pool, run.run_id)
                .await?
                .map(|r| r.status),
            None => None,
        };
        let second =
            journeys::try_create_run(&db.pool, &active, "usr_j_reentry", "api", json!({})).await?;
        if let Some(run) = &first {
            sqlx::query(
                "UPDATE journeys.journey_runs SET started_at = started_at - interval '25 hours' \
                 WHERE run_id=$1",
            )
            .bind(run.run_id)
            .execute(&db.pool)
            .await?;
        }
        let after_window =
            journeys::try_create_run(&db.pool, &active, "usr_j_reentry", "api", json!({})).await?;
        journeys::tick(&db.pool, &cfg).await?;
        let statuses: Vec<String> = sqlx::query_scalar(
            "SELECT status FROM journeys.journey_runs WHERE journey_id=$1 ORDER BY started_at, run_id",
        )
        .bind(jid)
        .fetch_all(&db.pool)
        .await?;

        seed_profile(db, "usr_j_reentry_never", json!({})).await?;
        let never_def = json!({
            "name": "parity reentry never",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "end_never",
            "nodes": [{"id": "end_never", "type": "end", "outcome": "completed"}],
            "edges": []
        });
        let (never_jid, never_active) =
            create_active_journey(db, "parity reentry never", "never", never_def).await?;
        let never_first = journeys::try_create_run(
            &db.pool,
            &never_active,
            "usr_j_reentry_never",
            "api",
            json!({}),
        )
        .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let never_second = journeys::try_create_run(
            &db.pool,
            &never_active,
            "usr_j_reentry_never",
            "api",
            json!({}),
        )
        .await?;
        let never_runs: i64 =
            sqlx::query_scalar("SELECT count(*) FROM journeys.journey_runs WHERE journey_id=$1")
                .bind(never_jid)
                .fetch_one(&db.pool)
                .await?;
        out.insert(
            "journeys.scenario.reentry_and_frequency_cap".to_string(),
            json!({
                "first_created": first.is_some(),
                "first_status": first_status,
                "second_blocked_by_cap": second.is_none(),
                "after_window_created": after_window.is_some(),
                "capped_run_count": statuses.len(),
                "capped_statuses": statuses,
                "never_first_created": never_first.is_some(),
                "never_second_blocked": never_second.is_none(),
                "never_runs": never_runs,
            }),
        );
    }

    // ---------------- journeys: quiet hours defer
    {
        seed_profile(db, "usr_j_quiet", json!({})).await?;
        let now = Utc::now();
        let start = (now - Duration::hours(1)).format("%H:%M").to_string();
        let end = (now + Duration::hours(1)).format("%H:%M").to_string();
        let def = json!({
            "name": "parity quiet hours",
            "trigger": {
                "type": "api",
                "quiet_hours": {"start": start, "end": end, "timezone": "UTC"}
            },
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "wait_q",
            "nodes": [
                {"id": "wait_q", "type": "wait_duration", "duration": "PT1S"},
                {"id": "end_q", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "wait_q", "to": "end_q", "label": "next"}]
        });
        let (_, active) = create_active_journey(db, "parity quiet hours", "always", def).await?;
        let run = journeys::try_create_run(&db.pool, &active, "usr_j_quiet", "api", json!({}))
            .await?
            .ok_or("quiet run")?;
        journeys::tick(&db.pool, &cfg).await?;
        let initial: Option<(DateTime<Utc>, i32, String)> = sqlx::query_as(
            "SELECT due_at, attempts, status FROM journeys.journey_waiters \
             WHERE run_id=$1 AND node_id='wait_q'",
        )
        .bind(run.run_id)
        .fetch_optional(&db.pool)
        .await?;
        let initial_extended = initial
            .as_ref()
            .is_some_and(|(due, _, _)| *due > Utc::now() + Duration::seconds(30));
        sqlx::query(
            "UPDATE journeys.journey_waiters SET due_at = clock_timestamp() - interval '1 second' \
             WHERE run_id=$1 AND node_id='wait_q'",
        )
        .bind(run.run_id)
        .execute(&db.pool)
        .await?;
        journeys::tick(&db.pool, &cfg).await?;
        let after: Option<(DateTime<Utc>, i32, String)> = sqlx::query_as(
            "SELECT due_at, attempts, status FROM journeys.journey_waiters \
             WHERE run_id=$1 AND node_id='wait_q'",
        )
        .bind(run.run_id)
        .fetch_optional(&db.pool)
        .await?;
        let after_extended = after
            .as_ref()
            .is_some_and(|(due, _, _)| *due > Utc::now() + Duration::seconds(30));
        let final_run = open_engage_storage::journeys::get_run(&db.pool, run.run_id)
            .await?
            .ok_or("quiet run disappeared")?;
        out.insert(
            "journeys.scenario.quiet_hours_defer".to_string(),
            json!({
                "initial_due_extended": initial_extended,
                "initial_waiter_status": initial.as_ref().map(|x| x.2.clone()),
                "rescheduled_due_extended": after_extended,
                "rescheduled_waiter_status": after.as_ref().map(|x| x.2.clone()),
                "reschedule_attempts": after.as_ref().map(|x| x.1),
                "still_waiting": final_run.status == "waiting",
                "final_status": final_run.status,
            }),
        );
    }

    // ---------------- late events, reordering, duplicate replays
    {
        let late_users = [
            "usr_late_inside",
            "usr_late_outside",
            "usr_late_future",
            "usr_late_reorder",
            "usr_late_duplicate",
        ];
        for user in late_users {
            seed_profile(db, user, json!({})).await?;
        }
        let rule = json!({
            "type": "event",
            "event": "late_order",
            "window": "P1D",
            "op": "gte",
            "count": 2
        });
        let seg = seg_store::create_segment(
            &db.pool,
            "parity late events",
            None,
            "dynamic",
            Some(rule.clone()),
            None,
        )
        .await?;
        segments::tick(&db.pool, &cfg).await?;
        let base = Utc::now();
        let inside_first = Uuid::now_v7();
        insert_raw_event(
            db,
            inside_first,
            "usr_late_inside",
            "late_order",
            base - Duration::hours(2),
        )
        .await?;
        insert_raw_event(
            db,
            Uuid::now_v7(),
            "usr_late_inside",
            "late_order",
            base - Duration::minutes(30),
        )
        .await?;
        for ago_min in [30 * 60, 25 * 60, 60] {
            insert_raw_event(
                db,
                Uuid::now_v7(),
                "usr_late_outside",
                "late_order",
                base - Duration::minutes(ago_min),
            )
            .await?;
        }
        insert_raw_event(
            db,
            Uuid::now_v7(),
            "usr_late_future",
            "late_order",
            base - Duration::hours(1),
        )
        .await?;
        insert_raw_event(
            db,
            Uuid::now_v7(),
            "usr_late_future",
            "late_order",
            base + Duration::minutes(10),
        )
        .await?;
        insert_raw_event(
            db,
            Uuid::now_v7(),
            "usr_late_reorder",
            "late_order",
            base - Duration::minutes(30),
        )
        .await?;
        insert_raw_event(
            db,
            Uuid::now_v7(),
            "usr_late_reorder",
            "late_order",
            base - Duration::minutes(23 * 60),
        )
        .await?;

        let dup_id = Uuid::now_v7();
        let dup_at = base - Duration::minutes(10);
        let mut dup_attempts = Vec::new();
        for _ in 0..3 {
            let inserted =
                insert_raw_event(db, dup_id, "usr_late_duplicate", "late_order", dup_at).await?;
            dup_attempts.push(inserted);
        }
        let dup_first_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id=$1")
                .bind(dup_id)
                .fetch_one(&db.pool)
                .await?;
        let dup_after_one =
            segments::evaluate_profile(&db.pool, "usr_late_duplicate", &rule).await?;
        insert_raw_event(
            db,
            Uuid::now_v7(),
            "usr_late_duplicate",
            "late_order",
            base - Duration::minutes(5),
        )
        .await?;
        let dup_after_second =
            segments::evaluate_profile(&db.pool, "usr_late_duplicate", &rule).await?;
        insert_raw_event(db, dup_id, "usr_late_duplicate", "late_order", dup_at).await?;
        let dup_replay_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events.events WHERE event_id=$1")
                .bind(dup_id)
                .fetch_one(&db.pool)
                .await?;
        let dup_total_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.events WHERE user_id='usr_late_duplicate'",
        )
        .fetch_one(&db.pool)
        .await?;
        let dup_after_replay =
            segments::evaluate_profile(&db.pool, "usr_late_duplicate", &rule).await?;

        let eval_inside = segments::evaluate_profile(&db.pool, "usr_late_inside", &rule).await?;
        let eval_outside = segments::evaluate_profile(&db.pool, "usr_late_outside", &rule).await?;
        let eval_future = segments::evaluate_profile(&db.pool, "usr_late_future", &rule).await?;
        let eval_reorder = segments::evaluate_profile(&db.pool, "usr_late_reorder", &rule).await?;

        for user in late_users {
            seg_store::upsert_dirty(&db.pool, user, &[], "event").await?;
        }
        let mut iterations = 0usize;
        loop {
            iterations += 1;
            segments::tick(&db.pool, &cfg).await?;
            let pending: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1)",
            )
            .bind(late_users.as_slice())
            .fetch_one(&db.pool)
            .await?;
            if pending == 0 || iterations >= 10 {
                break;
            }
        }
        let members: BTreeSet<String> = seg_store::member_ids(&db.pool, seg.segment_id)
            .await?
            .into_iter()
            .collect();
        let pending_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM segments.segment_dirty_users WHERE user_id = ANY($1)",
        )
        .bind(late_users.as_slice())
        .fetch_one(&db.pool)
        .await?;
        let member = |user: &str| members.contains(user);
        out.insert(
            "late.scenario.window_reorder_duplicates".to_string(),
            json!({
                "eval_inside_two_recent": eval_inside,
                "eval_outside_only_one_recent": eval_outside,
                "eval_future_excluded": eval_future,
                "eval_reordered_newer_then_older": eval_reorder,
                "duplicate_attempts": dup_attempts,
                "duplicate_first_rows": dup_first_rows,
                "duplicate_eval_after_single": dup_after_one,
                "duplicate_eval_after_second_distinct": dup_after_second,
                "duplicate_replay_rows": dup_replay_rows,
                "duplicate_total_rows": dup_total_rows,
                "duplicate_eval_after_replay": dup_after_replay,
                "dirty_iterations_bounded": iterations <= 10,
                "pending_dirty_after": pending_after,
                "member_inside": member("usr_late_inside"),
                "member_outside": member("usr_late_outside"),
                "member_future": member("usr_late_future"),
                "member_reorder": member("usr_late_reorder"),
                "member_duplicate": member("usr_late_duplicate"),
            }),
        );
    }

    let _ = std::fs::remove_dir_all(&tmp);
    Ok(out)
}

fn legacy_golden(case: &ParityCase) -> Result<Value, String> {
    Ok(case.expected.clone())
}

const DB_KINDS: [&str; 13] = [
    "identity.scenario",
    "consent.scenario",
    "static.import",
    "snapshots.capture",
    "suppression.scenario",
    "erasure.scenario",
    "delivery.provider",
    "delivery.scenario",
    "analytics.scenario",
    "late.scenario",
    "journeys.scenario",
    "journeys.validate",
    "journeys.runtime",
];

#[tokio::test]
async fn db_backed_corpus_cases_execute_against_real_flows() -> TestResult {
    let dump_dir = std::env::var_os("OPENENGAGE_PARITY_DUMP_DIR");
    let all_cases: Vec<ParityCase> = if dump_dir.is_some() {
        let raw: open_engage_testkit::parity::ParityCorpus =
            serde_json::from_str(open_engage_testkit::parity::FROZEN_CORPUS_JSON)?;
        raw.cases
    } else {
        frozen_corpus().cases
    };
    let cases: Vec<ParityCase> = all_cases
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
        if let Some(dir) = std::env::var_os("OPENENGAGE_PARITY_DUMP_DIR") {
            std::fs::create_dir_all(&dir)?;
            std::fs::write(
                std::path::Path::new(&dir).join("db.json"),
                serde_json::to_vec_pretty(&actuals)?,
            )?;
            return Ok(());
        }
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

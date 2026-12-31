#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

use chrono::{Duration as ChronoDuration, TimeZone, Utc};
use open_engage_storage::dashboard::{self, DeliveryLogFilter, OverviewRange, ProfileFilter};
use open_engage_storage::delivery::{self as dstore, DiscardOutcome};
use open_engage_storage::identity;
use open_engage_storage::security as secstore;
use open_engage_testkit::TestDb;
use serde_json::json;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn insert_destination(db: &TestDb, name: &str) -> TestResult<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.destinations \
         (name, endpoint_url, signing_secret_ciphertext, signing_secret_nonce, event_types, status) \
         VALUES ($1, 'https://hooks.example.test/path?token=secret', $2, $3, '{}'::text[], 'active') \
         RETURNING destination_id",
    )
    .bind(name)
    .bind(vec![1u8; 8])
    .bind(vec![0u8; 12])
    .fetch_one(&db.pool)
    .await?;
    Ok(id)
}

async fn insert_outbound(
    db: &TestDb,
    dest: Uuid,
    status: &str,
    code: Option<i32>,
    created_at: chrono::DateTime<Utc>,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    let dedupe = format!("evt:{id}");
    sqlx::query(
        "INSERT INTO delivery.outbound_webhook_events \
         (webhook_event_id, destination_id, event_type, subject_id, dedupe_key, payload, status, attempts, due_at, last_status_code, created_at, updated_at) \
         VALUES ($1, $2, 'message.sent', 'usr_0123456789abcdef0123456789abcdef', $3, $4, $5, 1, $6, $7, $6, $6)",
    )
    .bind(id)
    .bind(dest)
    .bind(dedupe)
    .bind(json!({
        "event_id": "evt_1",
        "type": "message.sent",
        "subject_id": "usr_0123456789abcdef0123456789abcdef",
        "data": {
            "user_id": "usr_0123456789abcdef0123456789abcdef",
            "email": "person@example.com",
            "auth": "Bearer secret",
            "nested": {"untrusted": true}
        }
    }))
    .bind(status)
    .bind(created_at)
    .bind(code)
    .execute(&db.pool)
    .await?;
    Ok(id)
}

async fn insert_send(
    db: &TestDb,
    status: &str,
    channel: &str,
    created_at: chrono::DateTime<Utc>,
    delivered_at: Option<chrono::DateTime<Utc>>,
    failed_at: Option<chrono::DateTime<Utc>>,
    opened_at: Option<chrono::DateTime<Utc>>,
    clicked_at: Option<chrono::DateTime<Utc>>,
) -> TestResult<String> {
    let message_id = format!("{:064x}", Uuid::now_v7().as_u128());
    let idem = format!("api:{message_id}");
    let provider = if channel == "email" { "ses" } else { "twilio" };
    sqlx::query(
        "INSERT INTO delivery.send_ledger \
         (message_id, user_id, channel, origin, idempotency_key, provider, status, attempts, created_at, updated_at, delivered_at, failed_at, opened_at, clicked_at) \
         VALUES ($1, 'usr_0123456789abcdef0123456789abcdef', $2, 'api', $3, $4, $5, 1, $6, $6, $7, $8, $9, $10)",
    )
    .bind(&message_id)
    .bind(channel)
    .bind(idem)
    .bind(provider)
    .bind(status)
    .bind(created_at)
    .bind(delivered_at)
    .bind(failed_at)
    .bind(opened_at)
    .bind(clicked_at)
    .execute(&db.pool)
    .await?;
    Ok(message_id)
}

async fn insert_journey_run(
    db: &TestDb,
    journey_id: Uuid,
    user_id: &str,
    started_at: chrono::DateTime<Utc>,
) -> TestResult<Uuid> {
    let run_id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_runs \
           (journey_id, journey_version, user_id, status, started_at, ended_at) \
         VALUES ($1, 1, $2, 'completed', $3, $3 + interval '1 hour') RETURNING run_id",
    )
    .bind(journey_id)
    .bind(user_id)
    .bind(started_at)
    .fetch_one(&db.pool)
    .await?;
    Ok(run_id)
}

async fn insert_journey_goal(
    db: &TestDb,
    run_id: Uuid,
    journey_id: Uuid,
    user_id: &str,
    goal_key: &str,
    recorded_at: chrono::DateTime<Utc>,
) -> TestResult {
    sqlx::query(
        "INSERT INTO journeys.journey_goals \
           (run_id, journey_id, user_id, goal_key, occurred_at, recorded_at) \
         VALUES ($1, $2, $3, $4, $5, $5)",
    )
    .bind(run_id)
    .bind(journey_id)
    .bind(user_id)
    .bind(goal_key)
    .bind(recorded_at)
    .execute(&db.pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn delivery_logs_bounded_filters_cursor_ties_and_sources() -> TestResult {
    let db = TestDb::fresh().await?;
    let dest = insert_destination(&db, "hooks").await?;
    let ts = Utc.with_ymd_and_hms(2026, 12, 29, 10, 0, 0).unwrap();
    let a = insert_outbound(&db, dest, "failed", Some(429), ts).await?;
    let b = insert_outbound(&db, dest, "failed", Some(400), ts).await?;
    let c = insert_outbound(
        &db,
        dest,
        "dead",
        Some(502),
        ts - ChronoDuration::seconds(1),
    )
    .await?;
    let send_failed = insert_send(&db, "failed", "email", ts, None, Some(ts), None, None).await?;
    let _send_ok = insert_send(
        &db,
        "delivered",
        "email",
        ts,
        Some(ts),
        None,
        Some(ts),
        None,
    )
    .await?;

    let all = dashboard::delivery_logs(
        &db.pool,
        &DeliveryLogFilter {
            limit: 10,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(all.len(), 5);
    assert!(
        all.iter()
            .any(|row| row.source == "webhook" && row.record_id == a.to_string())
    );
    assert!(
        all.iter()
            .any(|row| row.source == "send" && row.record_id == send_failed)
    );
    let row_429 = all
        .iter()
        .find(|row| row.record_id == a.to_string())
        .unwrap();
    assert!(row_429.replayable && row_429.discardable && row_429.retryable);
    let row_400 = all
        .iter()
        .find(|row| row.record_id == b.to_string())
        .unwrap();
    assert!(row_400.replayable && row_400.discardable && !row_400.retryable);
    let send_row = all.iter().find(|row| row.record_id == send_failed).unwrap();
    assert!(!send_row.replayable && send_row.discardable && !send_row.retryable);

    // Filters: response code, retryability, channel, status.
    let by_code = dashboard::delivery_logs(
        &db.pool,
        &DeliveryLogFilter {
            response_code: Some(429),
            limit: 10,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(by_code.len(), 1);
    assert_eq!(by_code[0].record_id, a.to_string());
    let retryable = dashboard::delivery_logs(
        &db.pool,
        &DeliveryLogFilter {
            retryable: Some(true),
            limit: 10,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(retryable.len(), 2);
    let email = dashboard::delivery_logs(
        &db.pool,
        &DeliveryLogFilter {
            channel: Some("email".into()),
            status: Some("failed".into()),
            limit: 10,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(email.len(), 1);
    assert_eq!(email[0].source, "send");

    // Stable time + ID cursor across ties at the same created_at.
    let filtered = DeliveryLogFilter {
        limit: 1,
        ..Default::default()
    };
    let first = dashboard::delivery_logs(&db.pool, &filtered).await?;
    let first = first.first().unwrap();
    let next = dashboard::delivery_logs(
        &db.pool,
        &DeliveryLogFilter {
            cursor: Some((first.created_at, first.record_id.clone())),
            limit: 1,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(next.len(), 1);
    assert_ne!(next[0].record_id, first.record_id);
    assert!(next[0].record_id != c.to_string() || next[0].created_at <= first.created_at);

    let totals = dashboard::delivery_log_totals(
        &db.pool,
        &DeliveryLogFilter {
            limit: 1,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(totals.values().sum::<i64>(), 5);

    // The overview combines in-app and webhook failures. Keep the exact
    // single-state filters available for operators investigating one state.
    let overview_filter = DeliveryLogFilter {
        status: Some("failures".into()),
        channel: Some("in_app_webhook".into()),
        limit: 10,
        ..Default::default()
    };
    let failures = dashboard::delivery_logs(&db.pool, &overview_filter).await?;
    assert_eq!(failures.len(), 3);
    assert!(failures.iter().all(|row| row.channel == "webhook"));
    let counts = dashboard::delivery_log_totals(&db.pool, &overview_filter).await?;
    assert_eq!(counts.get("failed"), Some(&2));
    assert_eq!(counts.get("dead"), Some(&1));

    // Dispose one webhook: it drops out of replay/discard eligibility.
    let out = dstore::discard_record(
        &db.pool,
        "webhook",
        &a.to_string(),
        "permanent 429 reviewed",
        "user:1",
    )
    .await?;
    assert!(matches!(out, DiscardOutcome::Discarded(_)));
    let after = dashboard::delivery_logs(
        &db.pool,
        &DeliveryLogFilter {
            response_code: Some(429),
            limit: 10,
            ..Default::default()
        },
    )
    .await?;
    assert!(!after[0].replayable && !after[0].discardable);
    assert_eq!(after[0].status, "failed");
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn discard_serializes_races_rejects_leases_and_rolls_back_audit_failure() -> TestResult {
    let db = TestDb::fresh().await?;
    let dest = insert_destination(&db, "hooks").await?;
    let ts = Utc::now();
    let first = insert_outbound(&db, dest, "failed", Some(400), ts).await?;

    let first_id = first.to_string();
    let (left, right) = tokio::join!(
        dstore::discard_record(
            &db.pool,
            "webhook",
            &first_id,
            "operator A reason",
            "user:a"
        ),
        dstore::discard_record(
            &db.pool,
            "webhook",
            &first_id,
            "operator B reason",
            "user:b"
        ),
    );
    let outcomes = [left?, right?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, DiscardOutcome::Discarded(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, DiscardOutcome::AlreadyDiscarded(_)))
            .count(),
        1
    );
    let (dispositions,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM delivery.operator_dispositions WHERE source='webhook' AND record_id=$1")
            .bind(first.to_string())
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(dispositions, 1);
    let original: (String,) = sqlx::query_as(
        "SELECT status FROM delivery.outbound_webhook_events WHERE webhook_event_id=$1",
    )
    .bind(first)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(original.0, "failed");
    let audit: (i64,) =
        sqlx::query_as("SELECT count(*) FROM app.audit_log WHERE event_type='delivery.discarded'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(audit.0, 1);

    // Active lease cannot be discarded even if the displayed status is terminal-looking.
    let leased: Uuid = sqlx::query_scalar(
        "INSERT INTO delivery.outbound_webhook_events \
         (destination_id, event_type, dedupe_key, status, lease_id, lease_until) \
         VALUES ($1, 'message.sent', $2, 'delivering', $3, $4) RETURNING webhook_event_id",
    )
    .bind(dest)
    .bind(format!("lease:{}", Uuid::now_v7()))
    .bind(Uuid::now_v7())
    .bind(Utc::now() + ChronoDuration::minutes(5))
    .fetch_one(&db.pool)
    .await?;
    assert!(matches!(
        dstore::discard_record(
            &db.pool,
            "webhook",
            &leased.to_string(),
            "should reject",
            "user:a"
        )
        .await?,
        DiscardOutcome::NotEligible {
            reason: "active_lease",
            ..
        }
    ));

    // Missing row and send source rules.
    assert!(matches!(
        dstore::discard_record(
            &db.pool,
            "webhook",
            &Uuid::now_v7().to_string(),
            "missing",
            "user:a"
        )
        .await?,
        DiscardOutcome::NotFound
    ));
    let ambiguous_send =
        insert_send(&db, "failed", "email", ts, None, Some(ts), None, None).await?;
    let jobs_before: (i64,) = sqlx::query_as("SELECT count(*) FROM delivery.jobs")
        .fetch_one(&db.pool)
        .await?;
    let send_outcome = dstore::discard_record(
        &db.pool,
        "send",
        &ambiguous_send,
        "ambiguous send reviewed",
        "user:a",
    )
    .await?;
    assert!(matches!(send_outcome, DiscardOutcome::Discarded(_)));
    let jobs_after: (i64,) = sqlx::query_as("SELECT count(*) FROM delivery.jobs")
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(
        jobs_before, jobs_after,
        "discard must not retry or enqueue sends"
    );
    let sending = insert_send(&db, "queued", "email", ts, None, None, None, None).await?;
    assert!(matches!(
        dstore::discard_record(&db.pool, "send", &sending, "not terminal", "user:a").await?,
        DiscardOutcome::NotEligible {
            reason: "not_terminal",
            ..
        }
    ));

    // Audit failure rolls the disposition back in the same transaction.
    let rollback_target = insert_outbound(&db, dest, "failed", Some(500), ts).await?;
    sqlx::query("DROP TABLE app.audit_log CASCADE")
        .execute(&db.pool)
        .await?;
    let result = dstore::discard_record(
        &db.pool,
        "webhook",
        &rollback_target.to_string(),
        "audit should fail",
        "user:a",
    )
    .await;
    assert!(result.is_err());
    let rolled_back: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM delivery.operator_dispositions WHERE source='webhook' AND record_id=$1",
    )
    .bind(rollback_target.to_string())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(rolled_back.0, 0);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn profiles_support_consent_attribute_filters_and_atomic_tags() -> TestResult {
    let db = TestDb::fresh().await?;
    let ids: Vec<String> = (1..=4).map(|n| format!("usr_{:032x}", n)).collect();
    for (i, id) in ids.iter().enumerate() {
        sqlx::query(
            "INSERT INTO identity.profiles(user_id, attributes, last_seen_at) \
             VALUES ($1, $2, clock_timestamp() - make_interval(secs => $3))",
        )
        .bind(id)
        .bind(json!({"plan": if i % 2 == 0 { "enterprise" } else { "pro" }, "country": "TR"}))
        .bind((i as i64) * 10)
        .execute(&db.pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO identity.consents(user_id, channel, purpose, status, occurred_at) \
         VALUES ($1, 'email', 'marketing', 'granted', clock_timestamp() - interval '2 day'), \
                ($2, 'email', 'marketing', 'granted', clock_timestamp() - interval '1 day'), \
                ($2, 'email', 'marketing', 'revoked', clock_timestamp())",
    )
    .bind(&ids[0])
    .bind(&ids[1])
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_defs(name, kind, rule) VALUES ('Enterprise EU', 'dynamic', '{}'::jsonb)",
    )
    .execute(&db.pool)
    .await?;
    let seg_id: Uuid = sqlx::query_scalar("SELECT segment_id FROM segments.segment_defs LIMIT 1")
        .fetch_one(&db.pool)
        .await?;
    sqlx::query(
        "INSERT INTO segments.segment_membership(segment_id, user_id, rule_version, source) \
         VALUES ($1, $2, 1, 'evaluator')",
    )
    .bind(seg_id)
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

    // Consent filter uses the latest effective consent and applies before count/pagination.
    let granted = dashboard::profiles_index(
        &db.pool,
        &ProfileFilter {
            consent_channel: Some("email".into()),
            consent_purpose: Some("marketing".into()),
            consent_status: Some("granted".into()),
            limit: 10,
            offset: 0,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(granted.total, 1);
    assert_eq!(granted.rows[0].user_id, ids[0]);
    assert_eq!(
        granted.rows[0].segment_names,
        vec!["Enterprise EU".to_string()]
    );
    assert_eq!(
        granted.rows[0].last_event_type.as_deref(),
        Some("order_completed")
    );

    // Attribute chips are ANDed before counts/pagination.
    let filtered = dashboard::profiles_index(
        &db.pool,
        &ProfileFilter {
            attributes: vec![
                ("plan".into(), "enterprise".into()),
                ("country".into(), "TR".into()),
            ],
            limit: 1,
            offset: 0,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(filtered.total, 2);
    assert_eq!(filtered.rows.len(), 1);
    assert!(filtered.has_more);

    // Additive deduplicated tags with concurrent updates.
    let tags_a = vec!["vip".to_string(), "vip".to_string()];
    let tags_b = vec!["vip".to_string(), "beta".to_string()];
    let (a, b) = tokio::join!(
        identity::add_profile_tags(&db.pool, &ids[0], &tags_a, "user:a"),
        identity::add_profile_tags(&db.pool, &ids[0], &tags_b, "user:b"),
    );
    a?;
    let merged = b?;
    assert_eq!(merged, vec!["beta".to_string(), "vip".to_string()]);
    let tags: (Vec<String>,) =
        sqlx::query_as("SELECT tags FROM identity.profiles WHERE user_id=$1")
            .bind(&ids[0])
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(tags.0, vec!["beta".to_string(), "vip".to_string()]);
    let audits: (i64,) =
        sqlx::query_as("SELECT count(*) FROM app.audit_log WHERE event_type='profile.tagged'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(audits.0, 2);
    assert!(matches!(
        identity::add_profile_tags(
            &db.pool,
            &format!("usr_{}", "f".repeat(32)),
            &["x".into()],
            "user:a"
        )
        .await,
        Err(open_engage_storage::StorageError::NotFound(_))
    ));
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn overview_metrics_use_utc_half_open_windows_and_handle_unavailable_reads() -> TestResult {
    let db = TestDb::fresh().await?;
    let now = Utc.with_ymd_and_hms(2026, 12, 29, 12, 0, 0).unwrap();
    let start = now - ChronoDuration::hours(24);
    let previous_start = start - ChronoDuration::hours(24);

    for (id, created) in [
        ("usr_00000000000000000000000000000001", start),
        ("usr_00000000000000000000000000000002", previous_start),
        ("usr_00000000000000000000000000000003", now),
    ] {
        sqlx::query("INSERT INTO identity.profiles(user_id, created_at) VALUES ($1, $2)")
            .bind(id)
            .bind(created)
            .execute(&db.pool)
            .await?;
    }
    // Start boundary is included; end boundary is excluded (half-open [start, end)).
    let included = insert_send(
        &db,
        "delivered",
        "email",
        start,
        Some(start),
        None,
        Some(start + ChronoDuration::minutes(10)),
        None,
    )
    .await?;
    let _excluded = insert_send(
        &db,
        "delivered",
        "email",
        now,
        Some(now),
        None,
        Some(now),
        None,
    )
    .await?;
    // Previous-window send with a late delivery. The receipt belongs in the
    // activity series, but cannot inflate the new cohort's delivery rate.
    let _previous = insert_send(
        &db,
        "delivered",
        "email",
        previous_start + ChronoDuration::hours(1),
        Some(start + ChronoDuration::minutes(5)),
        None,
        None,
        None,
    )
    .await?;
    // Duplicate provider feedback for the same logical send must not double count.
    for suffix in ["a", "b"] {
        sqlx::query(
            "INSERT INTO delivery.provider_events(provider, provider_event_id, event_type, message_id, received_at, payload) \
             VALUES ('ses', $1, 'opened', $2, $3, '{}'::jsonb)",
        )
        .bind(format!("evt-{suffix}"))
        .bind(&included)
        .bind(start + ChronoDuration::minutes(10))
        .execute(&db.pool)
        .await?;
    }

    // Current cohort: 2 runs, one with a goal recorded before cutoff (two goal rows count once).
    let run_with_goal: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_defs(name, status) VALUES ('Flow', 'draft') RETURNING journey_id",
    )
    .fetch_one(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions(journey_id, version, definition) VALUES ($1, 1, '{}'::jsonb)",
    )
    .bind(run_with_goal)
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET active_version=1, status='active' WHERE journey_id=$1",
    )
    .bind(run_with_goal)
    .execute(&db.pool)
    .await?;
    let run_a: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_runs(journey_id, journey_version, user_id, started_at) \
         VALUES ($1, 1, 'usr_00000000000000000000000000000001', $2) RETURNING run_id",
    )
    .bind(run_with_goal)
    .bind(start + ChronoDuration::hours(2))
    .fetch_one(&db.pool)
    .await?;
    let _run_b: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_runs(journey_id, journey_version, user_id, started_at) \
         VALUES ($1, 1, 'usr_00000000000000000000000000000002', $2) RETURNING run_id",
    )
    .bind(run_with_goal)
    .bind(start + ChronoDuration::hours(3))
    .fetch_one(&db.pool)
    .await?;
    for goal_key in ["purchase", "signup"] {
        sqlx::query(
            "INSERT INTO journeys.journey_goals(run_id, journey_id, user_id, goal_key, occurred_at, recorded_at) \
             VALUES ($1, $2, 'usr_00000000000000000000000000000001', $3, $4, $4)",
        )
        .bind(run_a)
        .bind(run_with_goal)
        .bind(goal_key)
        .bind(now - ChronoDuration::minutes(1))
        .execute(&db.pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO journeys.journey_runs(journey_id, journey_version, user_id, started_at) \
         VALUES ($1, 1, 'usr_00000000000000000000000000000003', $2)",
    )
    .bind(run_with_goal)
    .bind(now)
    .execute(&db.pool)
    .await?;

    let metrics = dashboard::overview_metrics(&db.pool, OverviewRange::Day, now).await?;
    assert_eq!(metrics.start, start);
    assert_eq!(metrics.end, now);
    assert_eq!(metrics.previous_start, previous_start);
    assert_eq!(metrics.new_profiles, 1, "profile at end boundary excluded");
    assert_eq!(metrics.previous_new_profiles, 1);
    assert_eq!(metrics.messages_sent, 1);
    assert_eq!(metrics.previous_messages_sent, 1);
    assert_eq!(metrics.series.len(), 24);
    assert_eq!(metrics.series[0].start, start);
    assert_eq!(metrics.series.iter().map(|b| b.delivered).sum::<i64>(), 2);
    assert_eq!(
        metrics
            .series
            .iter()
            .map(|b| b.engaged.unwrap_or(0))
            .sum::<i64>(),
        1
    );
    assert!(metrics.telemetry_available);
    let email = metrics
        .channels
        .iter()
        .find(|c| c.channel == "email")
        .unwrap();
    assert_eq!(email.delivered, 1);
    assert_eq!(email.engaged, Some(1));
    let sms = metrics
        .channels
        .iter()
        .find(|c| c.channel == "sms")
        .unwrap();
    assert_eq!(sms.sent, 0, "measured zero");
    assert_eq!(sms.engaged, None, "no sms open/click telemetry");
    assert_eq!(metrics.active_journeys, Some(1));
    assert_eq!(metrics.entered_current, Some(2));
    assert_eq!(metrics.conversions_current, Some(1));
    assert_eq!(metrics.conversion_rate(), Some(0.5));
    assert_eq!(metrics.top_journeys.len(), 1);
    assert_eq!(metrics.top_journeys[0].entered, 2);
    assert_eq!(metrics.top_journeys[0].converted, 1);
    assert_eq!(metrics.top_journeys[0].conversion_rate, Some(0.5));

    // Empty range: zero denominator is unavailable (None), not 0%.
    let empty_now = Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();
    let empty = dashboard::overview_metrics(&db.pool, OverviewRange::Hour, empty_now).await?;
    assert_eq!(empty.entered_current, Some(0));
    assert_eq!(empty.conversions_current, Some(0));
    assert_eq!(
        empty.conversion_rate(),
        None,
        "zero denominator is unavailable, not measured 0%"
    );

    // Partial provider support: no open/click telemetry anywhere -> engaged is unavailable, not zero.
    sqlx::query("UPDATE delivery.send_ledger SET opened_at=NULL, clicked_at=NULL")
        .execute(&db.pool)
        .await?;
    sqlx::query("DELETE FROM delivery.provider_events")
        .execute(&db.pool)
        .await?;
    let no_telemetry = dashboard::overview_metrics(&db.pool, OverviewRange::Day, now).await?;
    assert!(!no_telemetry.telemetry_available);
    assert!(
        no_telemetry
            .series
            .iter()
            .all(|bucket| bucket.engaged.is_none())
    );
    assert!(
        no_telemetry
            .channels
            .iter()
            .all(|channel| channel.engaged.is_none())
    );

    // Unavailable journey reads stay distinct from zero.
    sqlx::query("DROP TABLE journeys.journey_goals CASCADE")
        .execute(&db.pool)
        .await?;
    let unavailable = dashboard::overview_metrics(&db.pool, OverviewRange::Day, now).await?;
    assert!(unavailable.journeys_unavailable);
    assert_eq!(unavailable.entered_current, None);
    assert_eq!(unavailable.conversions_current, None);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn overview_metrics_bucket_boundaries_late_receipts_and_nulls_are_preserved() -> TestResult {
    let db = TestDb::fresh().await?;
    let now = Utc.with_ymd_and_hms(2026, 12, 29, 12, 7, 33).unwrap();
    let start = now - ChronoDuration::hours(1);
    let previous_start = start - ChronoDuration::hours(1);
    let end = now;
    let secs = ChronoDuration::seconds;

    for (id, created) in [
        ("usr_00000000000000000000000000000001", start),
        ("usr_00000000000000000000000000000002", start + secs(300)),
        ("usr_00000000000000000000000000000003", start + secs(299)),
        ("usr_00000000000000000000000000000004", end),
        ("usr_00000000000000000000000000000005", previous_start),
        (
            "usr_00000000000000000000000000000006",
            previous_start - secs(1),
        ),
    ] {
        sqlx::query("INSERT INTO identity.profiles(user_id, created_at) VALUES ($1, $2)")
            .bind(id)
            .bind(created)
            .execute(&db.pool)
            .await?;
    }

    // Current cohort, delivered/opened in-range; engagement uses LEAST(open, click).
    let _main = insert_send(
        &db,
        "delivered",
        "email",
        start,
        Some(start + secs(600)),
        None,
        Some(start + secs(300)),
        Some(start + secs(900)),
    )
    .await?;
    // Previous cohort with a late delivery in the current window.
    let _late_previous = insert_send(
        &db,
        "delivered",
        "email",
        previous_start + secs(600),
        Some(start + secs(150)),
        None,
        None,
        None,
    )
    .await?;
    // Every receipt is exactly at the excluded end boundary.
    let _edge = insert_send(
        &db,
        "delivered",
        "email",
        start + secs(2),
        Some(end),
        Some(end - secs(1)),
        Some(end),
        Some(end),
    )
    .await?;
    // Opened before the window, clicked inside: click counts, LEAST(open,click) does not.
    let _open_previous = insert_send(
        &db,
        "delivered",
        "email",
        start + secs(3),
        None,
        None,
        Some(start - secs(1)),
        Some(start + secs(450)),
    )
    .await?;
    // Previous-window send created at the exact lower boundary of the previous window.
    let _previous_start =
        insert_send(&db, "queued", "sms", previous_start, None, None, None, None).await?;
    // Create boundary at exactly end is excluded everywhere.
    let _at_end = insert_send(
        &db,
        "delivered",
        "email",
        end,
        Some(end),
        None,
        Some(end),
        Some(end),
    )
    .await?;

    let dest = insert_destination(&db, "hooks").await?;
    let webhook_delivered = insert_outbound(&db, dest, "delivered", Some(200), start).await?;
    sqlx::query(
        "UPDATE delivery.outbound_webhook_events SET delivered_at=$1 WHERE webhook_event_id=$2",
    )
    .bind(start + secs(30))
    .bind(webhook_delivered)
    .execute(&db.pool)
    .await?;
    let _webhook_failed = insert_outbound(&db, dest, "failed", Some(500), start + secs(5)).await?;
    let _webhook_at_end = insert_outbound(&db, dest, "delivered", Some(200), end).await?;

    let metrics = dashboard::overview_metrics(&db.pool, OverviewRange::Hour, now).await?;
    assert_eq!(metrics.start, start);
    assert_eq!(metrics.previous_start, previous_start);
    assert_eq!(metrics.total_profiles, 6);
    assert_eq!(metrics.new_profiles, 3);
    assert_eq!(metrics.previous_new_profiles, 1);
    assert_eq!(metrics.profile_series.len(), 12);
    assert_eq!(&metrics.profile_series[..2], &[2, 1]);
    assert!(metrics.profile_series[2..].iter().all(|&n| n == 0));
    assert_eq!(metrics.profile_series.iter().sum::<i64>(), 3);

    assert_eq!(metrics.messages_sent, 3);
    assert_eq!(metrics.previous_messages_sent, 2);
    assert_eq!(metrics.series.len(), 12);
    assert_eq!(metrics.series[0].start, start);
    assert_eq!(
        metrics.series.iter().map(|b| b.start).collect::<Vec<_>>(),
        (0..12).map(|i| start + secs(i * 300)).collect::<Vec<_>>()
    );
    assert_eq!(metrics.series[0].delivered, 1, "late previous receipt");
    assert_eq!(metrics.series[2].delivered, 1);
    assert_eq!(metrics.series.iter().map(|b| b.delivered).sum::<i64>(), 2);
    assert_eq!(metrics.series[1].engaged, Some(1));
    assert_eq!(
        metrics
            .series
            .iter()
            .map(|b| b.engaged.unwrap())
            .sum::<i64>(),
        1
    );

    let channel = |name: &str| metrics.channels.iter().find(|c| c.channel == name).unwrap();
    let email = channel("email");
    assert_eq!(
        (
            email.sent,
            email.delivered,
            email.failed,
            email.engaged,
            email.opened,
            email.clicked
        ),
        (3, 1, 1, Some(1), Some(1), Some(2))
    );
    let sms = channel("sms");
    assert_eq!((sms.sent, sms.delivered, sms.failed), (0, 0, 0));
    assert_eq!(sms.engaged, None);
    let push = channel("push");
    assert_eq!(push.sent, 0);
    assert_eq!(
        (push.engaged, push.opened, push.clicked),
        (Some(0), Some(0), Some(0))
    );
    let in_app = channel("in_app");
    assert_eq!((in_app.sent, in_app.delivered, in_app.failed), (2, 1, 1));
    assert_eq!(in_app.engaged, None);

    let month = dashboard::overview_metrics(&db.pool, OverviewRange::Month, now).await?;
    assert_eq!(month.series.len(), 30);
    assert_eq!(month.profile_series.len(), 30);
    assert_eq!(month.journey_entered_series.len(), 30);
    assert_eq!(month.conversion_series.len(), 30);
    assert_eq!(month.series[0].start, month.start);
    assert_eq!(
        month.series[29].start,
        month.start + ChronoDuration::days(29)
    );

    sqlx::query("UPDATE delivery.send_ledger SET opened_at=NULL, clicked_at=NULL")
        .execute(&db.pool)
        .await?;
    let no_telemetry = dashboard::overview_metrics(&db.pool, OverviewRange::Hour, now).await?;
    assert!(!no_telemetry.telemetry_available);
    assert!(
        no_telemetry
            .series
            .iter()
            .all(|bucket| bucket.engaged.is_none())
    );
    assert!(
        no_telemetry
            .channels
            .iter()
            .all(|channel| channel.engaged.is_none())
    );
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn overview_metrics_journey_goals_are_consolidated_with_cutoffs_and_unavailable_fallback()
-> TestResult {
    let db = TestDb::fresh().await?;
    let now = Utc.with_ymd_and_hms(2026, 12, 29, 13, 17, 41).unwrap();
    let start = now - ChronoDuration::days(7);
    let end = now;
    let previous_start = start - ChronoDuration::days(7);
    let bucket = ChronoDuration::hours(6);
    let secs = ChronoDuration::seconds;

    let journey_id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_defs(name, status) VALUES ('Flow', 'draft') RETURNING journey_id",
    )
    .fetch_one(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions(journey_id, version, definition) VALUES ($1, 1, '{}'::jsonb)",
    )
    .bind(journey_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET active_version=1, status='active' WHERE journey_id=$1",
    )
    .bind(journey_id)
    .execute(&db.pool)
    .await?;
    sqlx::query("INSERT INTO journeys.journey_defs(name, status) VALUES ('Paused Flow', 'paused')")
        .execute(&db.pool)
        .await?;

    // Bucket 0: converted, with two goals that must count once.
    let current_conv = insert_journey_run(&db, journey_id, "usr_goal_1", start).await?;
    insert_journey_goal(
        &db,
        current_conv,
        journey_id,
        "usr_goal_1",
        "purchase",
        end - secs(1),
    )
    .await?;
    insert_journey_goal(
        &db,
        current_conv,
        journey_id,
        "usr_goal_1",
        "signup",
        start - ChronoDuration::hours(1),
    )
    .await?;
    // Bucket 1: goal recorded exactly at end is excluded from current conversions.
    let current_goal_at_end =
        insert_journey_run(&db, journey_id, "usr_goal_2", start + bucket).await?;
    insert_journey_goal(
        &db,
        current_goal_at_end,
        journey_id,
        "usr_goal_2",
        "purchase",
        end,
    )
    .await?;
    // Bucket 0: goal recorded before start still counts for a current run (< end).
    let current_goal_before =
        insert_journey_run(&db, journey_id, "usr_goal_3", start + bucket - secs(1)).await?;
    insert_journey_goal(
        &db,
        current_goal_before,
        journey_id,
        "usr_goal_3",
        "purchase",
        start - ChronoDuration::hours(1),
    )
    .await?;
    let _current_no_goal =
        insert_journey_run(&db, journey_id, "usr_goal_4", start + bucket * 6).await?;

    // Previous window: only goals recorded strictly before start count.
    let previous_conv = insert_journey_run(&db, journey_id, "usr_goal_5", previous_start).await?;
    insert_journey_goal(
        &db,
        previous_conv,
        journey_id,
        "usr_goal_5",
        "purchase",
        start - secs(1),
    )
    .await?;
    let previous_goal_at_start =
        insert_journey_run(&db, journey_id, "usr_goal_6", start - secs(1)).await?;
    insert_journey_goal(
        &db,
        previous_goal_at_start,
        journey_id,
        "usr_goal_6",
        "purchase",
        start,
    )
    .await?;
    let _previous_no_goal =
        insert_journey_run(&db, journey_id, "usr_goal_7", previous_start + secs(10)).await?;
    let _at_end = insert_journey_run(&db, journey_id, "usr_goal_8", end).await?;
    let _before_previous =
        insert_journey_run(&db, journey_id, "usr_goal_9", previous_start - secs(1)).await?;

    let metrics = dashboard::overview_metrics(&db.pool, OverviewRange::Week, now).await?;
    assert_eq!(metrics.active_journeys, Some(1));
    assert_eq!(metrics.paused_journeys, Some(1));
    assert!(!metrics.journeys_unavailable);
    assert_eq!(metrics.entered_current, Some(4));
    assert_eq!(metrics.entered_previous, Some(3));
    assert_eq!(metrics.conversions_current, Some(2));
    assert_eq!(metrics.conversions_previous, Some(1));
    assert_eq!(metrics.conversion_rate(), Some(0.5));
    assert_eq!(metrics.previous_conversion_rate(), Some(1.0 / 3.0));
    assert_eq!(metrics.journey_entered_series.len(), 28);
    assert_eq!(&metrics.journey_entered_series[..2], &[2, 1]);
    assert_eq!(metrics.journey_entered_series[6], 1);
    assert_eq!(metrics.journey_entered_series.iter().sum::<i64>(), 4);
    assert_eq!(metrics.conversion_series.len(), 28);
    assert_eq!(metrics.conversion_series[0], 2);
    assert_eq!(metrics.conversion_series[1], 0);
    assert_eq!(metrics.conversion_series.iter().sum::<i64>(), 2);
    assert!(metrics.profile_series.iter().all(|&n| n == 0));
    assert_eq!(metrics.top_journeys.len(), 1);
    assert_eq!(metrics.top_journeys[0].name, "Flow");
    assert_eq!(metrics.top_journeys[0].entered, 4);
    assert_eq!(metrics.top_journeys[0].converted, 2);
    assert_eq!(metrics.top_journeys[0].conversion_rate, Some(0.5));

    // Goals unavailable: journey aggregates stay distinct from zero while the
    // goal-independent entered series remains available.
    sqlx::query("DROP TABLE journeys.journey_goals CASCADE")
        .execute(&db.pool)
        .await?;
    let unavailable = dashboard::overview_metrics(&db.pool, OverviewRange::Week, now).await?;
    assert!(unavailable.journeys_unavailable);
    assert_eq!(unavailable.active_journeys, Some(1));
    assert_eq!(unavailable.paused_journeys, Some(1));
    assert_eq!(unavailable.entered_current, None);
    assert_eq!(unavailable.entered_previous, None);
    assert_eq!(unavailable.conversions_current, None);
    assert_eq!(unavailable.conversions_previous, None);
    assert_eq!(unavailable.conversion_rate(), None);
    assert!(unavailable.top_journeys.is_empty());
    assert_eq!(unavailable.journey_entered_series.len(), 28);
    assert_eq!(unavailable.journey_entered_series.iter().sum::<i64>(), 4);
    assert!(unavailable.conversion_series.is_empty());
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn overview_metrics_bucket_lookups_preserve_sub_microsecond_now() -> TestResult {
    let db = TestDb::fresh().await?;
    let now = Utc.with_ymd_and_hms(2026, 12, 29, 12, 0, 0).unwrap()
        + ChronoDuration::nanoseconds(123_456_789);
    let start = now - ChronoDuration::hours(24);
    assert_eq!(now.timestamp_subsec_nanos(), 123_456_789);
    assert_eq!(start.timestamp_subsec_nanos(), 123_456_789);
    let hour = ChronoDuration::hours(1);

    for (id, created) in [
        ("usr_00000000000000000000000000000001", start),
        ("usr_00000000000000000000000000000002", start + hour),
    ] {
        sqlx::query("INSERT INTO identity.profiles(user_id, created_at) VALUES ($1, $2)")
            .bind(id)
            .bind(created)
            .execute(&db.pool)
            .await?;
    }

    for offset in [start, start + hour] {
        insert_send(
            &db,
            "delivered",
            "email",
            offset,
            Some(offset),
            None,
            Some(offset),
            None,
        )
        .await?;
    }

    let journey_id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_defs(name, status) VALUES ('Precision Flow', 'draft') RETURNING journey_id",
    )
    .fetch_one(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions(journey_id, version, definition) VALUES ($1, 1, '{}'::jsonb)",
    )
    .bind(journey_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "UPDATE journeys.journey_defs SET active_version=1, status='active' WHERE journey_id=$1",
    )
    .bind(journey_id)
    .execute(&db.pool)
    .await?;
    for (index, offset) in [start, start + hour].into_iter().enumerate() {
        let user_id = format!("usr_precision_{index}");
        let run_id = insert_journey_run(&db, journey_id, &user_id, offset).await?;
        insert_journey_goal(
            &db,
            run_id,
            journey_id,
            &user_id,
            "purchase",
            offset + ChronoDuration::minutes(5),
        )
        .await?;
    }

    let metrics = dashboard::overview_metrics(&db.pool, OverviewRange::Day, now).await?;
    assert_eq!(metrics.start, start);
    assert_eq!(metrics.end, now);
    assert_eq!(metrics.previous_start, start - ChronoDuration::hours(24));
    assert_eq!(metrics.profile_series.len(), 24);
    assert_eq!(&metrics.profile_series[..2], &[1, 1]);
    assert_eq!(metrics.profile_series.iter().sum::<i64>(), 2);
    assert_eq!(metrics.series.len(), 24);
    assert_eq!(metrics.series[0].start, start);
    assert_eq!(metrics.series[1].start, start + hour);
    assert_eq!(&metrics.series[0].delivered, &1);
    assert_eq!(&metrics.series[0].engaged, &Some(1));
    assert_eq!(&metrics.series[1].delivered, &1);
    assert_eq!(&metrics.series[1].engaged, &Some(1));
    assert_eq!(metrics.series.iter().map(|b| b.delivered).sum::<i64>(), 2);
    assert_eq!(
        metrics
            .series
            .iter()
            .map(|b| b.engaged.unwrap_or(0))
            .sum::<i64>(),
        2
    );
    assert_eq!(metrics.journey_entered_series.len(), 24);
    assert_eq!(&metrics.journey_entered_series[..2], &[1, 1]);
    assert_eq!(metrics.journey_entered_series.iter().sum::<i64>(), 2);
    assert_eq!(metrics.conversion_series.len(), 24);
    assert_eq!(&metrics.conversion_series[..2], &[1, 1]);
    assert_eq!(metrics.conversion_series.iter().sum::<i64>(), 2);
    assert_eq!(metrics.entered_current, Some(2));
    assert_eq!(metrics.conversions_current, Some(2));
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn limits_are_versioned_conflict_safe_and_audited() -> TestResult {
    let db = TestDb::fresh().await?;
    assert!(secstore::list_limit_overrides(&db.pool).await?.is_empty());
    let (a, b) = tokio::join!(
        secstore::set_limit_versioned(&db.pool, "ingest.events_per_second", 10, 0, "user:a"),
        secstore::set_limit_versioned(&db.pool, "ingest.events_per_second", 20, 0, "user:b"),
    );
    let outcomes = [a?, b?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, secstore::LimitWriteOutcome::Updated(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, secstore::LimitWriteOutcome::VersionConflict { .. }))
            .count(),
        1
    );
    let rows = secstore::list_limit_overrides(&db.pool).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].version, 1);
    let winning = rows[0].limit_value;
    assert!(winning == 10 || winning == 20);
    let audits: (i64,) =
        sqlx::query_as("SELECT count(*) FROM app.audit_log WHERE event_type='limit.updated'")
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(audits.0, 1);

    // Stale version conflicts and exposes current state.
    let stale =
        secstore::set_limit_versioned(&db.pool, "ingest.events_per_second", 30, 0, "user:a")
            .await?;
    match stale {
        secstore::LimitWriteOutcome::VersionConflict { current } => {
            let current = current.expect("current override");
            assert_eq!(current.version, 1);
            assert_eq!(current.limit_value, winning);
        }
        _ => panic!("expected version conflict"),
    }
    let updated =
        secstore::set_limit_versioned(&db.pool, "ingest.events_per_second", 30, 1, "user:a")
            .await?;
    assert!(
        matches!(updated, secstore::LimitWriteOutcome::Updated(row) if row.version == 2 && row.limit_value == 30)
    );
    assert!(
        secstore::set_limit_versioned(&db.pool, "ingest.events_per_second", -1, 2, "user:a")
            .await
            .is_err()
    );
    db.teardown().await?;
    Ok(())
}

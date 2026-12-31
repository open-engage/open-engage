#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_arguments
)]

//! SRCH-001 transactional entity search tests on disposable PostgreSQL 18.
//!
//! Run against disposable PostgreSQL:
//!   OPENENGAGE_TEST_DATABASE_URL=... cargo test -p open-engage-engine \
//!     --test entity_search -- --test-threads=1

use std::time::Instant;

use open_engage_storage::dashboard::{self, ProfileFilter};
use open_engage_storage::search::{EntitySearch, EntitySearchError, QueryMode};
use open_engage_storage::StorageError;
use open_engage_testkit::TestDb;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct Seed {
    segment_id: Uuid,
    journey_id: Uuid,
    alpha_email_hash: Vec<u8>,
    beta_phone_hash: Vec<u8>,
    alpha_identifier_hash: String,
    beta_identifier_hash: String,
}

async fn insert_profile(
    pool: &PgPool,
    user_id: &str,
    attributes: Value,
    tags: &[&str],
    status: &str,
    merged_into: Option<&str>,
    erased: bool,
    seconds_ago: i64,
) -> TestResult {
    let tags: Vec<String> = tags.iter().map(|tag| tag.to_string()).collect();
    sqlx::query(
        "INSERT INTO identity.profiles \
           (user_id, attributes, tags, status, merged_into, erased_at, last_seen_at) \
         VALUES ($1, $2, $3, $4, $5, \
                 CASE WHEN $6 THEN clock_timestamp() ELSE NULL END, \
                 clock_timestamp() - make_interval(secs => $7))",
    )
    .bind(user_id)
    .bind(attributes)
    .bind(&tags)
    .bind(status)
    .bind(merged_into)
    .bind(erased)
    .bind(seconds_ago)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_directory(pool: &PgPool) -> Result<Seed, Box<dyn std::error::Error>> {
    let alpha_email_hash = vec![1_u8; 32];
    let beta_phone_hash = vec![2_u8; 32];
    let alpha_identifier_hash = "aa".repeat(32);
    let beta_identifier_hash = "bb".repeat(32);

    insert_profile(
        pool,
        "usr_alpha",
        json!({
            "plan": "enterprise",
            "country": "TR",
            "company.tier": "gold",
            "score": 42,
            "vip": true,
            "empty": null,
            "empty_str": "",
            "nested": {"tier": "gold"},
            "quote": "O'Brien"
        }),
        &["vip", "beta"],
        "active",
        None,
        false,
        30,
    )
    .await?;
    insert_profile(
        pool,
        "usr_beta",
        json!({
            "plan": "enterprise",
            "country": "DE",
            "score": 7,
            "vip": false,
            "empty_str": "",
            "nested": {"tier": "silver"}
        }),
        &["alpha-tag"],
        "active",
        None,
        false,
        10,
    )
    .await?;
    insert_profile(
        pool,
        "usr_gamma",
        json!({"plan": "free", "country": "TR", "score": 3}),
        &[],
        "merged",
        Some("usr_alpha"),
        false,
        50,
    )
    .await?;
    insert_profile(
        pool,
        "usr_delta",
        json!({"plan": "enterprise", "country": "TR"}),
        &["vip"],
        "erased",
        None,
        true,
        20,
    )
    .await?;
    insert_profile(
        pool,
        "usr_epsilon",
        json!({}),
        &[],
        "active",
        None,
        false,
        60,
    )
    .await?;
    insert_profile(
        pool,
        "usr_zeta",
        json!({"plan": "pro", "country": "US", "quote": "x'y"}),
        &["beta"],
        "active",
        None,
        false,
        40,
    )
    .await?;

    sqlx::query("UPDATE identity.profiles SET email_hash = $1 WHERE user_id = 'usr_alpha'")
        .bind(&alpha_email_hash)
        .execute(pool)
        .await?;
    sqlx::query("UPDATE identity.profiles SET phone_hash = $1 WHERE user_id = 'usr_beta'")
        .bind(&beta_phone_hash)
        .execute(pool)
        .await?;

    sqlx::query(
        "INSERT INTO identity.identifiers(identifier_type, value, user_id) VALUES \
         ('external_id', 'alpha-ext', 'usr_alpha'), \
         ('email', $1, 'usr_alpha'), \
         ('email', $2, 'usr_beta')",
    )
    .bind(&alpha_identifier_hash)
    .bind(&beta_identifier_hash)
    .execute(pool)
    .await?;

    sqlx::query(
        "INSERT INTO identity.consents(user_id, channel, purpose, status, occurred_at) VALUES \
         ('usr_alpha', 'email', 'marketing', 'granted', clock_timestamp() - interval '3 day'), \
         ('usr_alpha', 'push', 'marketing', 'granted', clock_timestamp() - interval '2 day'), \
         ('usr_beta', 'email', 'marketing', 'granted', clock_timestamp() - interval '4 day'), \
         ('usr_beta', 'email', 'marketing', 'revoked', clock_timestamp() - interval '1 day'), \
         ('usr_beta', 'push', 'marketing', 'granted', clock_timestamp() - interval '2 day'), \
         ('usr_gamma', 'email', 'marketing', 'granted', clock_timestamp() - interval '2 day'), \
         ('usr_delta', 'email', 'marketing', 'granted', clock_timestamp() - interval '5 day'), \
         ('usr_delta', 'email', 'marketing', 'revoked', clock_timestamp() - interval '1 day'), \
         ('usr_epsilon', 'email', 'marketing', 'denied', clock_timestamp() - interval '1 day'), \
         ('usr_zeta', 'email', 'marketing', 'granted', clock_timestamp() - interval '2 day')",
    )
    .execute(pool)
    .await?;

    sqlx::query(
        "INSERT INTO delivery.suppressions(channel, recipient_hash, reason) \
         VALUES ('email', $1, 'manual')",
    )
    .bind(hex_to_bytes(&beta_identifier_hash))
    .execute(pool)
    .await?;

    let segment_id: Uuid = sqlx::query_scalar(
        "INSERT INTO segments.segment_defs(name, kind, rule, status) \
         VALUES ('Enterprise EU', 'dynamic', '{}'::jsonb, 'active') RETURNING segment_id",
    )
    .fetch_one(pool)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_defs(name, kind, rule, status) \
         VALUES ('Deleted Segment', 'dynamic', '{}'::jsonb, 'deleted')",
    )
    .execute(pool)
    .await?;
    let deleted_segment: Uuid = sqlx::query_scalar(
        "SELECT segment_id FROM segments.segment_defs WHERE name = 'Deleted Segment'",
    )
    .fetch_one(pool)
    .await?;
    sqlx::query(
        "INSERT INTO segments.segment_membership(segment_id, user_id, rule_version, source) VALUES \
         ($1, 'usr_alpha', 1, 'evaluator'), ($2, 'usr_alpha', 1, 'evaluator')",
    )
    .bind(segment_id)
    .bind(deleted_segment)
    .execute(pool)
    .await?;

    let journey_id: Uuid = sqlx::query_scalar(
        "INSERT INTO journeys.journey_defs(name, status) VALUES ('Welcome', 'draft') RETURNING journey_id",
    )
    .fetch_one(pool)
    .await?;
    sqlx::query(
        "INSERT INTO journeys.journey_revisions(journey_id, version, definition) \
         VALUES ($1, 1, '{\"nodes\":[]}'::jsonb)",
    )
    .bind(journey_id)
    .execute(pool)
    .await?;

    sqlx::query(
        "INSERT INTO events.events(occurred_at, event_id, user_id, type) VALUES \
         (clock_timestamp() - interval '2 hour', $1, 'usr_alpha', 'ordered'), \
         (clock_timestamp() - interval '1 hour', $2, 'usr_alpha', 'order_completed'), \
         (clock_timestamp() - interval '30 minute', $3, 'usr_beta', 'visited')",
    )
    .bind(Uuid::now_v7())
    .bind(Uuid::now_v7())
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;

    Ok(Seed {
        segment_id,
        journey_id,
        alpha_email_hash,
        beta_phone_hash,
        alpha_identifier_hash,
        beta_identifier_hash,
    })
}

fn hex_to_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("hex"))
        .collect()
}

fn base_filter() -> ProfileFilter {
    ProfileFilter {
        limit: 10,
        offset: 0,
        ..Default::default()
    }
}

async fn assert_parity(pool: &PgPool, filter: ProfileFilter) -> TestResult {
    let legacy = EntitySearch::legacy(pool.clone())
        .profiles_index(&filter)
        .await?;
    let indexed = EntitySearch::indexed(pool.clone())
        .profiles_index(&filter)
        .await?;
    assert_eq!(
        indexed, legacy,
        "indexed path diverged from legacy for filter {filter:?}"
    );
    Ok(())
}

#[tokio::test]
async fn indexed_and_legacy_profile_filters_have_result_parity() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let seed = seed_directory(&db.pool).await?;

        let filters = vec![
            base_filter(),
            ProfileFilter {
                limit: 2,
                offset: 0,
                ..Default::default()
            },
            ProfileFilter {
                limit: 2,
                offset: 2,
                ..Default::default()
            },
            ProfileFilter {
                limit: 2,
                offset: 10,
                ..Default::default()
            },
            ProfileFilter {
                q: Some("alpha".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("vip".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("gold".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("TR".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("O'Brien".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("not-present-zzz".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("alpha@example.test".into()),
                identifier_values: vec![seed.alpha_identifier_hash.clone()],
                ..base_filter()
            },
            ProfileFilter {
                q: Some("alpha@example.test".into()),
                identifier_values: vec![],
                ..base_filter()
            },
            ProfileFilter {
                q: Some("beta@example.test".into()),
                identifier_values: vec![seed.beta_identifier_hash.clone()],
                ..base_filter()
            },
            ProfileFilter {
                status: Some("active".into()),
                ..base_filter()
            },
            ProfileFilter {
                status: Some("merged".into()),
                ..base_filter()
            },
            ProfileFilter {
                status: Some("erased".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_channel: Some("email".into()),
                consent_purpose: Some("marketing".into()),
                consent_status: Some("granted".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_channel: Some("email".into()),
                consent_purpose: Some("marketing".into()),
                consent_status: Some("revoked".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_channel: Some("email".into()),
                consent_purpose: Some("marketing".into()),
                consent_status: Some("denied".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_channel: Some("push".into()),
                consent_purpose: Some("marketing".into()),
                consent_status: Some("granted".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_preset: Some("opted-in".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_preset: Some("email-only".into()),
                ..base_filter()
            },
            ProfileFilter {
                consent_preset: Some("suppressed".into()),
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("plan".into(), "enterprise".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![
                    ("plan".into(), "enterprise".into()),
                    ("country".into(), "TR".into()),
                ],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![
                    ("country".into(), "TR".into()),
                    ("country".into(), "DE".into()),
                ],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("company.tier".into(), "gold".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("score".into(), "42".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("score".into(), "7".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("vip".into(), "true".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("vip".into(), "false".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("empty_str".into(), "".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("empty".into(), "".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("nested".into(), "{\"tier\": \"gold\"}".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("quote".into(), "x'y".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("missing".into(), "value".into())],
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![
                    ("plan".into(), "enterprise".into()),
                    ("country".into(), "TR".into()),
                ],
                status: Some("active".into()),
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![
                    ("country".into(), "TR".into()),
                    ("country".into(), "DE".into()),
                ],
                limit: 2,
                offset: 0,
                ..Default::default()
            },
            ProfileFilter {
                attributes: vec![
                    ("country".into(), "TR".into()),
                    ("country".into(), "DE".into()),
                ],
                limit: 2,
                offset: 2,
                ..Default::default()
            },
            ProfileFilter {
                attributes: vec![("country".into(), "TR".into())],
                status: Some("erased".into()),
                consent_preset: Some("suppressed".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("enterprise".into()),
                attributes: vec![("country".into(), "TR".into())],
                consent_channel: Some("email".into()),
                consent_purpose: Some("marketing".into()),
                consent_status: Some("granted".into()),
                ..base_filter()
            },
        ];
        for filter in filters {
            assert_parity(&db.pool, filter).await?;
        }

        // Targeted assertions for the representative semantics.
        let page = EntitySearch::indexed(db.pool.clone())
            .profiles_index(&ProfileFilter {
                attributes: vec![
                    ("plan".into(), "enterprise".into()),
                    ("country".into(), "TR".into()),
                ],
                ..base_filter()
            })
            .await?;
        let ids: Vec<&str> = page.rows.iter().map(|row| row.user_id.as_str()).collect();
        assert_eq!(ids, vec!["usr_delta", "usr_alpha"]);
        assert_eq!(page.total, 2);
        assert!(!page.has_more);
        assert_eq!(
            page.rows[1].identifier_types,
            vec!["email".to_string(), "external_id".to_string()]
        );
        assert_eq!(
            page.rows[1].segment_names,
            vec!["Enterprise EU".to_string()]
        );
        assert_eq!(
            page.rows[1].last_event_type.as_deref(),
            Some("order_completed")
        );
        assert_eq!(page.rows[1].event_count, 2);
        assert_eq!(page.rows[1].consents["granted"], 2);
        assert_eq!(page.rows[1].consents["channels"][0], "email");

        let identifier_page = EntitySearch::indexed(db.pool.clone())
            .profiles_index(&ProfileFilter {
                q: Some("alpha@example.test".into()),
                identifier_values: vec![seed.alpha_identifier_hash.clone()],
                ..base_filter()
            })
            .await?;
        assert_eq!(identifier_page.total, 1);
        assert_eq!(identifier_page.rows[0].user_id, "usr_alpha");

        let opted_in = EntitySearch::indexed(db.pool.clone())
            .profiles_index(&ProfileFilter {
                consent_preset: Some("opted-in".into()),
                ..base_filter()
            })
            .await?;
        assert_eq!(opted_in.rows.len(), 1);
        assert_eq!(opted_in.rows[0].user_id, "usr_alpha");
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn derived_index_syncs_rebuilds_and_verifies_loudly() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        sqlx::query(
            "INSERT INTO identity.profiles(user_id, attributes, tags) VALUES \
             ('usr_sync', $1, ARRAY['vip', 'vip', 'beta'])",
        )
        .bind(json!({"plan": "pro", "n": 2, "ok": true, "nil": null, "nested": {"a": 1}}))
        .execute(&db.pool)
        .await?;

        let attributes: Vec<(String, String)> = sqlx::query_as(
            "SELECT attr_key, attr_value FROM identity.profile_attributes \
             WHERE user_id = 'usr_sync' ORDER BY attr_key",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(
            attributes,
            vec![
                ("n".to_string(), "2".to_string()),
                ("nested".to_string(), "{\"a\": 1}".to_string()),
                ("ok".to_string(), "true".to_string()),
                ("plan".to_string(), "pro".to_string()),
            ]
        );
        let tags: Vec<String> = sqlx::query_scalar(
            "SELECT tag FROM identity.profile_tags WHERE user_id = 'usr_sync' ORDER BY tag",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(tags, vec!["beta".to_string(), "vip".to_string()]);

        sqlx::query(
            "UPDATE identity.profiles SET attributes = $1, tags = ARRAY['gamma'] \
             WHERE user_id = 'usr_sync'",
        )
        .bind(json!({"plan": "free"}))
        .execute(&db.pool)
        .await?;
        let key_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.profile_attributes WHERE user_id = 'usr_sync'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(key_count, 1);
        let tags: Vec<String> =
            sqlx::query_scalar("SELECT tag FROM identity.profile_tags WHERE user_id = 'usr_sync'")
                .fetch_all(&db.pool)
                .await?;
        assert_eq!(tags, vec!["gamma".to_string()]);

        let search = EntitySearch::indexed(db.pool.clone());
        let report = search.verify_derived_index().await?;
        assert_eq!(report.attribute_rows, 1);
        assert_eq!(report.tag_rows, 1);

        sqlx::query("DELETE FROM identity.profile_attributes WHERE user_id = 'usr_sync'")
            .execute(&db.pool)
            .await?;
        let error = search
            .verify_derived_index()
            .await
            .expect_err("missing derived rows must fail verification");
        assert_eq!(error.code(), "entity_search.stale_derived_index");
        assert!(!error.retryable());
        assert!(!error.to_string().contains("plan"));

        let rebuilt = search.rebuild_derived_index().await?;
        assert_eq!(rebuilt.attribute_rows, 1);
        assert_eq!(rebuilt.tag_rows, 1);
        let verification = search.verify_derived_index().await?;
        assert_eq!(verification, rebuilt);
        let rebuilt_again = search.rebuild_derived_index().await?;
        assert_eq!(rebuilt_again, rebuilt);

        // Canonical source is untouched and triggers still maintain derived rows after rebuild.
        let canonical: (Value, Vec<String>) = sqlx::query_as(
            "SELECT attributes, tags FROM identity.profiles WHERE user_id = 'usr_sync'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(canonical.0, json!({"plan": "free"}));
        assert_eq!(canonical.1, vec!["gamma".to_string()]);
        sqlx::query("UPDATE identity.profiles SET attributes = $1 WHERE user_id = 'usr_sync'")
            .bind(json!({"plan": "team"}))
            .execute(&db.pool)
            .await?;
        let value: String = sqlx::query_scalar(
            "SELECT attr_value FROM identity.profile_attributes \
             WHERE user_id = 'usr_sync' AND attr_key = 'plan'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(value, "team");

        // Erasure of the canonical profile cascades to derived indexes (INV-I3).
        sqlx::query(
            "INSERT INTO identity.profiles(user_id, attributes, tags) \
             VALUES ('usr_erase_search', $1, ARRAY['erase-tag'])",
        )
        .bind(json!({"plan": "erase-me"}))
        .execute(&db.pool)
        .await?;
        let mut tx = db.pool.begin().await?;
        let deleted = open_engage_storage::security::delete_identity_rows(
            &mut tx,
            &["usr_erase_search".to_string()],
        )
        .await?;
        tx.commit().await?;
        assert_eq!(deleted.profiles, 1);
        let attribute_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.profile_attributes WHERE user_id = 'usr_erase_search'",
        )
        .fetch_one(&db.pool)
        .await?;
        let tag_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM identity.profile_tags WHERE user_id = 'usr_erase_search'",
        )
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((attribute_rows, tag_rows), (0, 0));
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn w1_lookups_use_transactional_entity_indexes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let seed = seed_directory(&db.pool).await?;
        let search = EntitySearch::indexed(db.pool.clone());

        let alpha = search
            .lookup_profile("usr_alpha")
            .await?
            .expect("alpha exists");
        assert_eq!(alpha.user_id, "usr_alpha");
        assert_eq!(alpha.attributes["plan"], json!("enterprise"));
        assert_eq!(
            alpha.email_hash.as_deref(),
            Some(seed.alpha_email_hash.as_slice())
        );
        assert!(search.lookup_profile("usr_missing").await?.is_none());

        let by_email = search
            .lookup_profile_by_email_hash(&seed.alpha_email_hash)
            .await?
            .expect("alpha by email hash");
        assert_eq!(by_email.user_id, "usr_alpha");
        let by_phone = search
            .lookup_profile_by_phone_hash(&seed.beta_phone_hash)
            .await?
            .expect("beta by phone hash");
        assert_eq!(by_phone.user_id, "usr_beta");
        assert!(search
            .lookup_profile_by_email_hash(&[9_u8; 32])
            .await?
            .is_none());

        let by_identifier = search
            .lookup_profile_by_identifier("external_id", "alpha-ext")
            .await?
            .expect("alpha by identifier");
        assert_eq!(by_identifier.user_id, "usr_alpha");
        assert!(search
            .lookup_profile_by_identifier("external_id", "missing-ext")
            .await?
            .is_none());

        let segment = search
            .lookup_segment(seed.segment_id)
            .await?
            .expect("segment exists");
        assert_eq!(segment.name, "Enterprise EU");
        assert!(search.lookup_segment(Uuid::now_v7()).await?.is_none());

        let journey = search
            .lookup_journey(seed.journey_id)
            .await?
            .expect("journey exists");
        assert_eq!(journey.name, "Welcome");
        assert!(search.lookup_journey(Uuid::now_v7()).await?.is_none());

        let invalid_user = search
            .lookup_profile("")
            .await
            .expect_err("empty user id must fail validation");
        assert_eq!(invalid_user.code(), "entity_search.invalid_user_id");
        assert!(!invalid_user.retryable());

        let invalid_hash = search
            .lookup_profile_by_email_hash(&[1, 2, 3])
            .await
            .expect_err("short hash must fail validation");
        assert_eq!(invalid_hash.code(), "entity_search.invalid_hash");
        assert!(!invalid_hash.retryable());

        let invalid_identifier = search
            .lookup_profile_by_identifier("external_id", "")
            .await
            .expect_err("empty identifier value must fail validation");
        assert_eq!(
            invalid_identifier.code(),
            "entity_search.invalid_identifier"
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

async fn seed_bulk(pool: &PgPool, count: i64) -> TestResult {
    sqlx::query(
        "INSERT INTO identity.profiles(user_id, attributes, tags, last_seen_at, status, erased_at) \
         SELECT 'usr_bulk_' || lpad(g::text, 5, '0'), \
                jsonb_build_object( \
                  'plan', CASE WHEN g % 3 = 0 THEN 'enterprise' ELSE 'free' END, \
                  'sku', md5(g::text)) \
                || CASE WHEN g = 1234 THEN jsonb_build_object('needle', 'needle-1234') \
                        ELSE '{}'::jsonb END, \
                ARRAY['tag-' || (g % 50)::text], \
                clock_timestamp() - (g * interval '1 second'), \
                CASE WHEN g % 11 = 0 THEN 'erased' ELSE 'active' END, \
                CASE WHEN g % 11 = 0 THEN clock_timestamp() ELSE NULL END \
         FROM generate_series(1, $1::bigint) AS g",
    )
    .bind(count)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO identity.identifiers(identifier_type, value, user_id) \
         SELECT 'external_id', 'bulk-ext-' || g::text, 'usr_bulk_' || lpad(g::text, 5, '0') \
         FROM generate_series(1, 200) AS g",
    )
    .execute(pool)
    .await?;
    sqlx::query("ANALYZE identity.profiles")
        .execute(pool)
        .await?;
    sqlx::query("ANALYZE identity.identifiers")
        .execute(pool)
        .await?;
    sqlx::query("ANALYZE identity.profile_attributes")
        .execute(pool)
        .await?;
    sqlx::query("ANALYZE identity.profile_tags")
        .execute(pool)
        .await?;
    Ok(())
}

fn plan_contains(plan: &[String], needle: &str) -> bool {
    plan.iter().any(|line| line.contains(needle))
}

#[tokio::test]
async fn default_path_without_pg_trgm_works_and_uses_vanilla_indexes() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        let search = EntitySearch::indexed(db.pool.clone());
        let capabilities = search.capabilities().await?;
        assert_eq!(capabilities.query_mode, QueryMode::Indexed);
        assert!(!capabilities.pg_trgm);
        assert!(!capabilities.trigram_indexes);
        assert!(capabilities.derived_index_present);
        let extension: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm')",
        )
        .fetch_one(&db.pool)
        .await?;
        assert!(!extension, "0018 must not install pg_trgm");

        seed_bulk(&db.pool, 2000).await?;

        let q_filter = ProfileFilter {
            q: Some("needle-1234".into()),
            ..base_filter()
        };
        let legacy = EntitySearch::legacy(db.pool.clone())
            .profiles_index(&q_filter)
            .await?;
        let indexed = search.profiles_index(&q_filter).await?;
        assert_eq!(indexed, legacy);
        assert_eq!(indexed.total, 1);
        assert_eq!(indexed.rows[0].user_id, "usr_bulk_01234");

        let attribute_filter = ProfileFilter {
            attributes: vec![("needle".into(), "needle-1234".into())],
            ..base_filter()
        };
        assert_eq!(
            search.profiles_index(&attribute_filter).await?,
            EntitySearch::legacy(db.pool.clone())
                .profiles_index(&attribute_filter)
                .await?
        );
        let plan = search.explain_profiles_index(&attribute_filter).await?;
        assert!(
            plan_contains(&plan, "profile_attributes_lookup_idx"),
            "attribute filter should use derived attribute index: {plan:#?}"
        );

        let default_plan = search
            .explain_profiles_index(&ProfileFilter {
                limit: 10,
                offset: 0,
                ..Default::default()
            })
            .await?;
        assert!(
            plan_contains(&default_plan, "profiles_directory_order_idx"),
            "directory pagination should use directory order index: {default_plan:#?}"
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
async fn pg_trgm_extension_branch_creates_optional_indexes_and_preserves_parity() -> TestResult {
    let db = TestDb::empty().await?;
    let result: TestResult = async {
        sqlx::query("CREATE EXTENSION pg_trgm")
            .execute(&db.pool)
            .await?;
        open_engage_migrators::up(&db.pool).await?;
        assert!(open_engage_storage::schema_ready(&db.pool).await?);

        let search = EntitySearch::indexed(db.pool.clone());
        let capabilities = search.capabilities().await?;
        assert!(capabilities.pg_trgm);
        assert!(capabilities.trigram_indexes);
        assert!(capabilities.derived_index_present);

        let index_defs: Vec<(String, String)> = sqlx::query_as(
            "SELECT indexname, indexdef FROM pg_indexes \
             WHERE schemaname = 'identity' AND indexname LIKE '%trgm%' ORDER BY indexname",
        )
        .fetch_all(&db.pool)
        .await?;
        let names: Vec<&str> = index_defs.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "profile_tags_tag_trgm_idx",
                "profiles_attributes_trgm_idx",
                "profiles_user_id_trgm_idx",
            ]
        );
        assert!(
            index_defs
                .iter()
                .all(|(_, def)| def.contains("gin_trgm_ops")),
            "optional indexes must use pg_trgm GIN opclasses: {index_defs:?}"
        );

        seed_bulk(&db.pool, 4000).await?;
        // The bulk insert leaves GIN fastupdate pending lists populated; flush
        // them so the planner sees the main index (as it would after vacuum).
        for index in [
            "profiles_user_id_trgm_idx",
            "profiles_attributes_trgm_idx",
            "profile_tags_tag_trgm_idx",
        ] {
            let _: i64 = sqlx::query_scalar("SELECT gin_clean_pending_list($1::regclass)")
                .bind(format!("identity.{index}"))
                .fetch_one(&db.pool)
                .await?;
        }

        for filter in [
            ProfileFilter {
                q: Some("needle-1234".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("bulk_01234".into()),
                ..base_filter()
            },
            ProfileFilter {
                q: Some("tag-49".into()),
                ..base_filter()
            },
            ProfileFilter {
                attributes: vec![("needle".into(), "needle-1234".into())],
                ..base_filter()
            },
        ] {
            let legacy = EntitySearch::legacy(db.pool.clone())
                .profiles_index(&filter)
                .await?;
            let indexed = search.profiles_index(&filter).await?;
            assert_eq!(indexed, legacy, "parity failed for {filter:?}");
        }

        let attribute_plan = search
            .explain_profiles_index(&ProfileFilter {
                attributes: vec![("needle".into(), "needle-1234".into())],
                ..base_filter()
            })
            .await?;
        assert!(
            plan_contains(&attribute_plan, "profile_attributes_lookup_idx"),
            "derived attribute index must stay usable with pg_trgm: {attribute_plan:#?}"
        );

        let attribute_trgm_plan = search
            .explain_profiles_index(&ProfileFilter {
                q: Some("needle-1234".into()),
                ..base_filter()
            })
            .await?;
        assert!(
            plan_contains(&attribute_trgm_plan, "profiles_attributes_trgm_idx"),
            "attribute substring search should use trigram index when available: {attribute_trgm_plan:#?}"
        );

        let user_id_trgm_plan = search
            .explain_profiles_index(&ProfileFilter {
                q: Some("bulk_01234".into()),
                ..base_filter()
            })
            .await?;
        assert!(
            plan_contains(&user_id_trgm_plan, "profiles_user_id_trgm_idx"),
            "user_id substring search should use trigram index when available: {user_id_trgm_plan:#?}"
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
async fn failures_are_typed_sanitized_and_never_become_empty_results() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_directory(&db.pool).await?;
        let search = EntitySearch::indexed(db.pool.clone());

        let invalid_limit = search
            .profiles_index(&ProfileFilter::default())
            .await
            .expect_err("limit 0 must be rejected");
        assert_eq!(invalid_limit.code(), "entity_search.invalid_limit");
        assert!(!invalid_limit.retryable());
        assert!(matches!(
            invalid_limit,
            EntitySearchError::InvalidInput { .. }
        ));

        sqlx::query("DROP TABLE identity.profile_attributes")
            .execute(&db.pool)
            .await?;
        let filter = ProfileFilter {
            attributes: vec![("plan".into(), "enterprise".into())],
            ..base_filter()
        };
        let error = search
            .profiles_index(&filter)
            .await
            .expect_err("missing derived table must surface an error, not empty results");
        assert_eq!(error.code(), "entity_search.db_error");
        assert!(!error.retryable());
        let rendered = error.to_string();
        assert!(!rendered.contains("profile_attributes"), "{rendered}");
        assert!(!rendered.contains("relation"), "{rendered}");
        assert!(!rendered.contains("usr_alpha"), "{rendered}");

        // Legacy path does not depend on the derived table and still returns rows.
        let legacy = EntitySearch::legacy(db.pool.clone())
            .profiles_index(&filter)
            .await?;
        assert_eq!(legacy.total, 3);

        sqlx::query("DROP TABLE identity.profiles CASCADE")
            .execute(&db.pool)
            .await?;
        assert!(search.profiles_index(&base_filter()).await.is_err());
        assert!(EntitySearch::legacy(db.pool.clone())
            .profiles_index(&base_filter())
            .await
            .is_err());
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct EnvGuard {
    previous: Option<String>,
}

impl EnvGuard {
    fn set(value: Option<&str>) -> Self {
        let previous = std::env::var("OPENENGAGE_ENTITY_SEARCH_INDEXED").ok();
        match value {
            Some(value) => std::env::set_var("OPENENGAGE_ENTITY_SEARCH_INDEXED", value),
            None => std::env::remove_var("OPENENGAGE_ENTITY_SEARCH_INDEXED"),
        }
        Self { previous }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var("OPENENGAGE_ENTITY_SEARCH_INDEXED", value),
            None => std::env::remove_var("OPENENGAGE_ENTITY_SEARCH_INDEXED"),
        }
    }
}

#[tokio::test]
async fn feature_flag_selects_indexed_path_with_legacy_default() -> TestResult {
    let _lock = ENV_LOCK.lock().await;
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_directory(&db.pool).await?;
        let filter = ProfileFilter {
            attributes: vec![("plan".into(), "enterprise".into())],
            ..base_filter()
        };

        {
            let _env = EnvGuard::set(None);
            assert_eq!(EntitySearch::new(db.pool.clone()).mode(), QueryMode::Legacy);
            assert_eq!(dashboard::profiles_index(&db.pool, &filter).await?.total, 3);
        }
        for value in ["1", "true", "yes", "on"] {
            let _env = EnvGuard::set(Some(value));
            assert_eq!(
                EntitySearch::new(db.pool.clone()).mode(),
                QueryMode::Indexed,
                "value {value} should enable indexed path"
            );
        }
        for value in ["0", "false", "no", "", "garbage"] {
            let _env = EnvGuard::set(Some(value));
            assert_eq!(
                EntitySearch::new(db.pool.clone()).mode(),
                QueryMode::Legacy,
                "value {value} should keep legacy path"
            );
        }

        // With the flag off, the legacy path succeeds even without the derived table.
        // With the flag on, the indexed path is selected and surfaces the failure.
        let _env = EnvGuard::set(Some("1"));
        assert_eq!(dashboard::profiles_index(&db.pool, &filter).await?.total, 3);
        sqlx::query("DROP TABLE identity.profile_attributes")
            .execute(&db.pool)
            .await?;
        assert!(dashboard::profiles_index(&db.pool, &filter).await.is_err());

        let _legacy = EnvGuard::set(Some("0"));
        assert_eq!(dashboard::profiles_index(&db.pool, &filter).await?.total, 3);
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
async fn dashboard_legacy_error_contract_is_preserved_while_indexed_path_is_sanitized() -> TestResult
{
    let _lock = ENV_LOCK.lock().await;
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        {
            let _env = EnvGuard::set(None);
            match dashboard::profiles_index(&db.pool, &ProfileFilter::default())
                .await
                .expect_err("limit 0 must be rejected")
            {
                StorageError::Invalid(message) => {
                    assert_eq!(message, "limit must be positive");
                }
                other => panic!("legacy validation error changed: {other:?}"),
            }
        }

        sqlx::query("DROP TABLE identity.profiles CASCADE")
            .execute(&db.pool)
            .await?;

        {
            let _env = EnvGuard::set(None);
            let error = dashboard::profiles_index(&db.pool, &base_filter())
                .await
                .expect_err("legacy DB failure must surface");
            match &error {
                StorageError::Db(_) => {
                    let rendered = error.to_string();
                    assert!(rendered.starts_with("database error: "), "{rendered}");
                    assert!(rendered.contains("does not exist"), "{rendered}");
                }
                other => panic!("legacy DB failure must stay StorageError::Db, got {other:?}"),
            }
        }

        {
            let _env = EnvGuard::set(Some("1"));
            let dashboard_error = dashboard::profiles_index(&db.pool, &base_filter())
                .await
                .expect_err("indexed DB failure must surface");
            match &dashboard_error {
                StorageError::Invalid(message) => {
                    assert_eq!(message, "database error");
                }
                other => panic!("indexed dashboard error must stay sanitized, got {other:?}"),
            }

            let direct = EntitySearch::new(db.pool.clone())
                .profiles_index(&base_filter())
                .await
                .expect_err("indexed repository failure must stay typed");
            assert_eq!(direct.code(), "entity_search.db_error");
            assert!(!direct.retryable());
            assert_eq!(direct.to_string(), "database error");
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
async fn indexed_queries_complete_on_representative_cardinality() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        seed_bulk(&db.pool, 10_000).await?;
        let indexed = EntitySearch::indexed(db.pool.clone());
        let legacy = EntitySearch::legacy(db.pool.clone());
        let filter = ProfileFilter {
            attributes: vec![("needle".into(), "needle-1234".into())],
            ..base_filter()
        };
        let expected = legacy.profiles_index(&filter).await?;
        let started = Instant::now();
        let actual = indexed.profiles_index(&filter).await?;
        let elapsed = started.elapsed().as_millis();
        assert_eq!(actual, expected);
        assert_eq!(actual.total, 1);
        assert!(
            elapsed < 5_000,
            "indexed attribute lookup on 10k profiles took {elapsed}ms"
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_readers_and_rebuilds_preserve_derived_index() -> TestResult {
    let db = TestDb::fresh().await?;
    let result: TestResult = async {
        sqlx::query(
            "INSERT INTO identity.profiles(user_id, attributes, tags) \
             SELECT 'usr_conc_' || g, jsonb_build_object('plan', 'free'), ARRAY['a'] \
             FROM generate_series(1, 8) AS g",
        )
        .execute(&db.pool)
        .await?;
        let search = EntitySearch::indexed(db.pool.clone());

        let mut handles = Vec::new();
        for worker in 1..=4 {
            let pool = db.pool.clone();
            handles.push(tokio::spawn(async move {
                for round in 0..5 {
                    let plan = if (worker + round) % 2 == 0 {
                        "enterprise"
                    } else {
                        "free"
                    };
                    let user_id = format!("usr_conc_{worker}");
                    sqlx::query(
                        "UPDATE identity.profiles \
                         SET attributes = jsonb_build_object('plan', $1::text), \
                             tags = ARRAY[$1::text] \
                         WHERE user_id = $2",
                    )
                    .bind(plan)
                    .bind(&user_id)
                    .execute(&pool)
                    .await
                    .map_err(|error| error.to_string())?;
                }
                Ok::<(), String>(())
            }));
        }
        for _ in 0..2 {
            let rebuild_search = search.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..3 {
                    rebuild_search
                        .rebuild_derived_index()
                        .await
                        .map_err(|error| error.to_string())?;
                    rebuild_search
                        .verify_derived_index()
                        .await
                        .map_err(|error| error.to_string())?;
                }
                Ok::<(), String>(())
            }));
        }
        for _ in 0..2 {
            let reader_search = search.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..10 {
                    let page = reader_search
                        .profiles_index(&ProfileFilter {
                            limit: 50,
                            offset: 0,
                            ..Default::default()
                        })
                        .await
                        .map_err(|error| error.to_string())?;
                    assert_eq!(page.rows.len() as i64, page.total);
                }
                Ok::<(), String>(())
            }));
        }
        for handle in handles {
            handle.await.expect("task join")?;
        }

        let report = search.verify_derived_index().await?;
        // Each seeded profile carries one attribute key (`plan`) and one tag.
        assert_eq!(report.attribute_rows, 8);
        assert_eq!(report.tag_rows, 8);
        let enterprise = ProfileFilter {
            attributes: vec![("plan".into(), "enterprise".into())],
            ..base_filter()
        };
        assert_eq!(
            search.profiles_index(&enterprise).await?,
            EntitySearch::legacy(db.pool.clone())
                .profiles_index(&enterprise)
                .await?
        );
        let free = ProfileFilter {
            attributes: vec![("plan".into(), "free".into())],
            ..base_filter()
        };
        assert_eq!(
            search.profiles_index(&free).await?,
            EntitySearch::legacy(db.pool.clone())
                .profiles_index(&free)
                .await?
        );
        Ok(())
    }
    .await;
    let cleanup = db.teardown().await;
    result?;
    cleanup?;
    Ok(())
}

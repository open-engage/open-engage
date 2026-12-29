use super::*;
use chrono::Duration;
use chrono::Utc;
use open_engage_storage::identity as idb;
use open_engage_testkit::TestDb;
use serde_json::Map;
use sqlx::PgPool;

type BoxErr = std::result::Result<(), Box<dyn std::error::Error>>;

fn keys(pool: &PgPool) -> IdentityKeys {
    IdentityKeys {
        pii_hash_key: vec![3u8; 32],
        master_key: vec![7u8; 32],
        kdl: pool.clone(),
    }
}

async fn resolve_new(
    pool: &PgPool,
    keys: &IdentityKeys,
    inputs: &[IdentifierInput],
) -> Result<Resolution> {
    let mut tx = pool.begin().await?;
    let out = resolve(&mut tx, keys, inputs, None, &Map::new(), "identify").await?;
    tx.commit().await?;
    Ok(out)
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

#[test]
fn normalization_rules() {
    assert_eq!(
        normalize_email("  Jane.Doe@Example.COM ").unwrap(),
        "jane.doe@example.com"
    );
    assert!(normalize_email("not-an-email").is_err());
    assert!(normalize_email("@example.com").is_err());
    assert!(normalize_email("a b@example.com").is_err());
    assert_eq!(
        normalize_phone("+90 532 123 45 67").unwrap(),
        "+905321234567"
    );
    assert_eq!(
        normalize_phone("+1 (555) 010-9999").unwrap(),
        "+15550109999"
    );
    assert!(normalize_phone("05551234567").is_err());
    assert!(normalize_phone("+0123456789").is_err());
    assert!(normalize_phone("+1234567").is_err());
    assert!(is_blocked("unknown"));
    assert!(!is_blocked("jane@example.com"));
}

#[tokio::test]
async fn deterministic_anonymous_merge_keeps_identified_profile() -> BoxErr {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    let keys = keys(pool);
    // Identified profile.
    let p1 = resolve_new(pool, &keys, &[ext("user-1")]).await?.user_id;
    // Separate anonymous-only profile.
    let pa = resolve_new(pool, &keys, &[anon("anon-a")]).await?.user_id;
    assert_ne!(p1, pa);
    sqlx::query("DELETE FROM segments.segment_dirty_users")
        .execute(pool)
        .await?;
    // An event carrying both merges the anonymous shell into the
    // identified profile deterministically (no quarantine).
    let res = resolve_new(pool, &keys, &[ext("user-1"), anon("anon-a")]).await?;
    assert_eq!(res.user_id, p1);
    assert!(!res.quarantined);
    let mut conn = pool.acquire().await?;
    let merged = idb::get_profile(conn.as_mut(), &pa).await?.unwrap();
    assert_eq!(merged.status, "merged");
    assert_eq!(merged.merged_into.as_deref(), Some(p1.as_str()));
    let anon_owner = idb::find_identifier(conn.as_mut(), "anonymous_id", "anon-a")
        .await?
        .unwrap();
    assert_eq!(anon_owner.user_id, p1);
    let dirty: Vec<String> = sqlx::query_scalar("SELECT user_id FROM segments.segment_dirty_users WHERE cardinality(segment_ids)=0 AND lease_id IS NULL")
        .fetch_all(conn.as_mut()).await?;
    assert!(dirty.contains(&pa) && dirty.contains(&p1));
    drop(conn);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn conflicting_identified_profiles_quarantine_not_merge() -> BoxErr {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    let keys = keys(pool);
    let pa = resolve_new(pool, &keys, &[email("a@example.com")])
        .await?
        .user_id;
    let pb = resolve_new(pool, &keys, &[email("b@example.com")])
        .await?
        .user_id;
    assert_ne!(pa, pb);
    let res = resolve_new(
        pool,
        &keys,
        &[email("a@example.com"), email("b@example.com")],
    )
    .await?;
    assert!(res.quarantined, "two identified owners must quarantine");
    let mut conn = pool.acquire().await?;
    for uid in [&pa, &pb] {
        let p = idb::get_profile(&mut conn, uid).await?.unwrap();
        assert_eq!(p.status, "active", "quarantine must not merge profiles");
    }
    let (quarantines,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM identity.merge_log WHERE action = 'quarantine' AND status = 'open'",
    )
    .fetch_one(pool)
    .await?;
    assert!(quarantines >= 1);
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn consents_effective_latest_and_validation() -> BoxErr {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    let keys = keys(pool);
    let uid = resolve_new(pool, &keys, &[ext("user-c")]).await?.user_id;
    let t0 = Utc::now();
    record_consent(
        pool,
        &uid,
        "email",
        "marketing",
        "granted",
        "api",
        t0,
        Some("api_key:x"),
        &serde_json::json!({}),
    )
    .await?;
    record_consent(
        pool,
        &uid,
        "email",
        "marketing",
        "revoked",
        "api",
        t0 + Duration::seconds(1),
        Some("api_key:x"),
        &serde_json::json!({}),
    )
    .await?;
    let effective = list_consents_api(pool, &uid, false, 50, 0).await?;
    assert_eq!(effective.len(), 1);
    assert_eq!(effective[0].status, "revoked");
    let history = list_consents_api(pool, &uid, true, 50, 0).await?;
    assert_eq!(history.len(), 2);
    assert!(matches!(
        record_consent(
            pool,
            &uid,
            "email",
            "Bad Purpose",
            "granted",
            "api",
            t0,
            None,
            &serde_json::json!({}),
        )
        .await,
        Err(IdentityError::Invalid(_))
    ));
    assert!(matches!(
        record_consent(
            pool,
            &uid,
            "fax",
            "marketing",
            "granted",
            "api",
            t0,
            None,
            &serde_json::json!({}),
        )
        .await,
        Err(IdentityError::Invalid(_))
    ));
    // Erased profile refuses new consent rows.
    sqlx::query(
            "UPDATE identity.profiles SET status='erased', erased_at=clock_timestamp() WHERE user_id=$1",
        )
        .bind(&uid)
        .execute(pool)
        .await?;
    assert!(matches!(
        record_consent(
            pool,
            &uid,
            "email",
            "marketing",
            "granted",
            "api",
            t0,
            None,
            &serde_json::json!({}),
        )
        .await,
        Err(IdentityError::UserErased)
    ));
    db.teardown().await?;
    Ok(())
}

#[tokio::test]
async fn suppression_uses_hashes_and_is_idempotent() -> BoxErr {
    let db = TestDb::fresh().await?;
    let pool = &db.pool;
    let keys = keys(pool);
    let uid = resolve_new(pool, &keys, &[ext("user-s"), email("jane@example.com")])
        .await?
        .user_id;
    let out = suppress_profile(
        pool,
        &keys,
        &uid,
        Some("email"),
        "bounce",
        None,
        false,
        Some("api_key:x"),
    )
    .await?;
    assert_eq!(out.channel, "email");
    let (rows,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM delivery.suppressions WHERE channel='email' AND reason='bounce'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(rows, 1);
    // Re-suppress with another reason updates the same hash row.
    suppress_profile(
        pool,
        &keys,
        &uid,
        Some("email"),
        "complaint",
        None,
        false,
        None,
    )
    .await?;
    let (rows, reason): (i64, String) = sqlx::query_as(
        "SELECT count(*), min(reason) FROM delivery.suppressions WHERE channel='email'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(rows, 1);
    assert_eq!(reason, "complaint");
    assert!(matches!(
        suppress_profile(pool, &keys, &uid, Some("email"), "bogus", None, false, None).await,
        Err(IdentityError::Invalid(_))
    ));
    db.teardown().await?;
    Ok(())
}

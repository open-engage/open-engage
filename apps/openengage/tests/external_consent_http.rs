//! Real-HTTP regressions for the trusted-backend external consent bridge:
//! `POST /v1/profiles/by-external-id/{external_user_id}/consents`.
//!
//! The route is server-to-server only: it requires the `admin` scope, resolves
//! the customer backend's external user ID through the existing identity keys
//! to the canonical active profile, and records consent through the same
//! service as `POST /v1/profiles/{user_id}/consents`. Resolution fails closed
//! (no profile creation, no internal-ID fallback) on missing, erased, or
//! ambiguous identity.

use anyhow::{Context, ensure};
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

fn internal_id(n: u128) -> String {
    format!("usr_{n:032x}")
}

async fn insert_profile(
    db: &TestDb,
    user_id: &str,
    status: &str,
    merged_into: Option<&str>,
) -> TestResult<()> {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, status, merged_into, erased_at) \
         VALUES ($1, $2, $3, CASE WHEN $2 = 'erased' THEN clock_timestamp() END)",
    )
    .bind(user_id)
    .bind(status)
    .bind(merged_into)
    .execute(&db.pool)
    .await?;
    Ok(())
}

async fn insert_external_id(db: &TestDb, external: &str, user_id: &str) -> TestResult<()> {
    sqlx::query(
        "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
         VALUES ('external_id', $1, $2)",
    )
    .bind(external)
    .bind(user_id)
    .execute(&db.pool)
    .await?;
    Ok(())
}

async fn count(db: &TestDb, sql: &str) -> TestResult<i64> {
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(&db.pool).await?;
    Ok(n)
}

async fn wait_advisory_lock(pool: &sqlx::PgPool, mode: &str, granted: bool) -> TestResult<()> {
    for _ in 0..200 {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks \
             WHERE locktype='advisory' \
               AND database = (SELECT oid FROM pg_database WHERE datname=current_database()) \
               AND mode=$1 AND granted=$2",
        )
        .bind(mode)
        .bind(granted)
        .fetch_one(pool)
        .await?;
        if count > 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    anyhow::bail!("advisory lock state {mode} granted={granted} not observed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_consent_bridge_admin_only_and_fail_closed() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let origin = format!("http://127.0.0.1:{port}");
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await
                    && resp.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .context("server did not become ready")??;

        let owner = accounts::create_user(
            &db.pool,
            "owner@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin_key = accounts::create_api_key(
            &db.pool,
            "backend-admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;
        let write_key = accounts::create_api_key(
            &db.pool,
            "client-write",
            &["ingest:write".into()],
            owner,
            None,
        )
        .await?;
        let read_key =
            accounts::create_api_key(&db.pool, "reader", &["read".into()], owner, None).await?;

        // Canonical profile reached through a merge chain:
        // external "customer-42" -> merged profile -> active canonical profile.
        let canonical = internal_id(1);
        let merged = internal_id(2);
        insert_profile(&db, &canonical, "active", None).await?;
        insert_profile(&db, &merged, "merged", Some(&canonical)).await?;
        insert_external_id(&db, "customer-42", &merged).await?;

        // Erased owner and a merge cycle (ambiguous) fixtures.
        let erased = internal_id(3);
        insert_profile(&db, &erased, "erased", None).await?;
        insert_external_id(&db, "customer-erased", &erased).await?;
        let cycle_a = internal_id(4);
        let cycle_b = internal_id(5);
        insert_profile(&db, &cycle_a, "merged", Some(&cycle_b)).await?;
        insert_profile(&db, &cycle_b, "merged", Some(&cycle_a)).await?;
        insert_external_id(&db, "customer-cycle", &cycle_a).await?;

        // Defensive expiry fixture: the canonical schema only stores
        // expires_at on anonymous IDs, so relax that check in this disposable
        // DB to prove the bridge fails closed if an expired external ID row
        // ever appears.
        sqlx::query("ALTER TABLE identity.identifiers DROP CONSTRAINT identifiers_check1")
            .execute(&db.pool)
            .await?;
        let expired = internal_id(6);
        insert_profile(&db, &expired, "active", None).await?;
        sqlx::query(
            "INSERT INTO identity.identifiers (identifier_type, value, user_id, expires_at) \
             VALUES ('external_id', 'customer-expired', $1, clock_timestamp() - interval '1 second')",
        )
        .bind(&expired)
        .execute(&db.pool)
        .await?;
        let broken = internal_id(7);
        let missing = internal_id(8);
        insert_profile(&db, &broken, "merged", Some(&missing)).await?;
        insert_external_id(&db, "customer-broken", &broken).await?;

        let by_external = |external: &str| {
            format!("{origin}/v1/profiles/by-external-id/{external}/consents")
        };
        let grant = json!({
            "channel": "email",
            "purpose": "marketing",
            "status": "granted",
            "occurred_at": "2026-12-30T10:00:00Z",
        });
        let post = |url: String, key: Option<&str>, body: Value| {
            let request = client.post(url).json(&body);
            let request = match key {
                Some(k) => request.bearer_auth(k),
                None => request,
            };
            request.send()
        };

        // --- Wrong auth fails closed before any resolution or write. ---
        let resp = post(by_external("customer-42"), None, grant.clone()).await?;
        ensure!(resp.status().as_u16() == 401, "no-auth: {resp:?}");
        let resp = post(
            by_external("customer-42"),
            Some(&write_key.raw_key),
            grant.clone(),
        )
        .await?;
        ensure!(
            resp.status().as_u16() == 403,
            "write key must not record consent, got {}",
            resp.status()
        );
        let resp = client
            .post(by_external("customer-42"))
            .header("x-write-key", &write_key.raw_key)
            .json(&grant)
            .send()
            .await?;
        ensure!(
            resp.status().as_u16() == 401,
            "X-Write-Key is ingest-only, got {}",
            resp.status()
        );
        let resp = post(
            by_external("customer-42"),
            Some(&read_key.raw_key),
            grant.clone(),
        )
        .await?;
        ensure!(
            resp.status().as_u16() == 403,
            "read key must not record consent, got {}",
            resp.status()
        );
        ensure!(
            count(&db, "SELECT count(*) FROM identity.consents").await? == 0,
            "failed-auth requests must not write consents"
        );

        // --- Happy path: external ID resolves to the canonical profile. ---
        let resp = post(
            by_external("customer-42"),
            Some(&admin_key.raw_key),
            grant.clone(),
        )
        .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 201,
            "grant by external id: expected 201, got {status}: {body}"
        );
        ensure!(
            body["user_id"] == canonical,
            "consent must land on canonical profile, got {body}"
        );
        ensure!(
            body["external_user_id"] == "customer-42",
            "response must echo external id, got {body}"
        );
        ensure!(body["status"] == "granted", "status: {body}");
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM identity.consents WHERE user_id = '{canonical}' AND status = 'granted'"
                ),
            )
            .await?
                == 1,
            "grant row must be stored under canonical id"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM app.audit_log WHERE event_type = 'consent.recorded' AND subject_id = '{canonical}'"
                ),
            )
            .await?
                == 1,
            "grant must be audit-logged like the internal endpoint"
        );

        // The internal read endpoint sees the same consent (same store).
        let resp = client
            .get(format!("{origin}/v1/profiles/{canonical}/consents"))
            .bearer_auth(&read_key.raw_key)
            .send()
            .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(status == 200, "internal list: {status}: {body}");
        ensure!(
            body["data"][0]["status"] == "granted",
            "internal endpoint must see bridge consent: {body}"
        );

        // --- Revocation, then an idempotent repeat of the same revocation. ---
        let revoke = json!({
            "channel": "email",
            "purpose": "marketing",
            "status": "revoked",
            "occurred_at": "2026-12-30T11:00:00Z",
        });
        for attempt in 0..2 {
            let resp = post(
                by_external("customer-42"),
                Some(&admin_key.raw_key),
                revoke.clone(),
            )
            .await?;
            let status = resp.status().as_u16();
            ensure!(
                status == 201,
                "revoke attempt {attempt}: expected 201, got {status}"
            );
        }
        let resp = client
            .get(format!("{origin}/v1/profiles/{canonical}/consents"))
            .bearer_auth(&read_key.raw_key)
            .send()
            .await?;
        let body: Value = resp.json().await?;
        ensure!(
            body["data"][0]["status"] == "revoked",
            "latest consent must be revoked after repeat: {body}"
        );

        // --- Missing identity: 404, and no profile is created. ---
        let profiles_before =
            count(&db, "SELECT count(*) FROM identity.profiles").await?;
        let resp = post(
            by_external("customer-unknown"),
            Some(&admin_key.raw_key),
            grant.clone(),
        )
        .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 404,
            "unknown external id: expected 404, got {status}: {body}"
        );
        ensure!(
            count(&db, "SELECT count(*) FROM identity.profiles").await? == profiles_before,
            "bridge must never create a profile"
        );

        // --- Internal ID passed to the external route is not a fallback. ---
        let consents_before =
            count(&db, "SELECT count(*) FROM identity.consents").await?;
        let resp = post(by_external(&canonical), Some(&admin_key.raw_key), grant.clone()).await?;
        let status = resp.status().as_u16();
        ensure!(
            status == 404,
            "internal id on external route must not resolve, got {status}"
        );
        ensure!(
            count(&db, "SELECT count(*) FROM identity.consents").await? == consents_before,
            "internal-id fallback must not write consent"
        );

        // --- Erased and ambiguous identities fail closed. ---
        let resp = post(
            by_external("customer-erased"),
            Some(&admin_key.raw_key),
            grant.clone(),
        )
        .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 410,
            "erased identity: expected 410, got {status}: {body}"
        );
        let resp = post(
            by_external("customer-cycle"),
            Some(&admin_key.raw_key),
            grant.clone(),
        )
        .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 409,
            "ambiguous identity: expected 409, got {status}: {body}"
        );
        let resp = post(
            by_external("customer-broken"),
            Some(&admin_key.raw_key),
            grant.clone(),
        )
        .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 409,
            "broken merge chain: expected 409, got {status}: {body}"
        );
        let resp = post(
            by_external("customer-expired"),
            Some(&admin_key.raw_key),
            grant.clone(),
        )
        .await?;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 404,
            "expired external id: expected 404, got {status}: {body}"
        );
        ensure!(
            count(&db, "SELECT count(*) FROM identity.consents").await? == consents_before,
            "erased/ambiguous/expired resolution must not write consent"
        );

        // --- Blocked external values and invalid consent bodies reject. ---
        let resp = post(by_external("unknown"), Some(&admin_key.raw_key), grant.clone()).await?;
        let status = resp.status().as_u16();
        ensure!(
            status == 422,
            "blocked external id: expected 422, got {status}"
        );
        let resp = post(
            by_external("customer-42"),
            Some(&admin_key.raw_key),
            json!({"channel": "email", "purpose": "marketing"}),
        )
        .await?;
        let status = resp.status().as_u16();
        ensure!(
            status == 422,
            "missing consent status: expected 422, got {status}"
        );

        // --- Existing internal endpoint is unchanged. ---
        let resp = client
            .post(format!("{origin}/v1/profiles/{canonical}/consents"))
            .bearer_auth(&write_key.raw_key)
            .json(&grant)
            .send()
            .await?;
        ensure!(
            resp.status().as_u16() == 403,
            "internal consent endpoint must still require admin"
        );
        let resp = client
            .post(format!("{origin}/v1/profiles/{canonical}/consents"))
            .bearer_auth(&admin_key.raw_key)
            .json(&json!({
                "channel": "sms",
                "purpose": "marketing",
                "status": "granted",
                "occurred_at": "2026-12-30T12:00:00Z",
            }))
            .send()
            .await?;
        ensure!(
            resp.status().as_u16() == 201,
            "internal consent endpoint must still work, got {}",
            resp.status()
        );

        let _ = server.kill().await;
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    match (result, teardown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_consent_raced_merge_resolves_new_canonical() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let origin = format!("http://127.0.0.1:{port}");
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await
                    && resp.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .context("server did not become ready")??;

        let owner = accounts::create_user(
            &db.pool,
            "race-merge@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin_key = accounts::create_api_key(
            &db.pool,
            "race-admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;

        let source = internal_id(10);
        let target = internal_id(11);
        insert_profile(&db, &source, "active", None).await?;
        insert_profile(&db, &target, "active", None).await?;
        insert_external_id(&db, "customer-merge-race", &source).await?;

        // Hold the merge on the target profile after it has taken the
        // exclusive privacy gate; the external consent request must queue
        // behind that gate on its shared lock.
        let mut blocker = db.pool.begin().await?;
        let locked: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM identity.profiles WHERE user_id = $1 FOR UPDATE",
        )
        .bind(&target)
        .fetch_optional(&mut *blocker)
        .await?;
        ensure!(locked.is_some(), "target profile missing");
        let pool = db.pool.clone();
        let merge_source = source.clone();
        let merge_target = target.clone();
        let merge = tokio::spawn(async move {
            open_engage_engine::identity::merge_api(
                &pool,
                &merge_source,
                &merge_target,
                false,
                None,
                None,
            )
            .await
        });
        wait_advisory_lock(&db.pool, "ExclusiveLock", true).await?;

        let url = format!("{origin}/v1/profiles/by-external-id/customer-merge-race/consents");
        let key = admin_key.raw_key.clone();
        let grant = json!({
            "channel": "email",
            "purpose": "marketing",
            "status": "granted",
            "occurred_at": "2026-12-30T13:00:00Z",
        });
        let client_for_request = client.clone();
        let consent = tokio::spawn(async move {
            client_for_request
                .post(url)
                .bearer_auth(key)
                .json(&grant)
                .send()
                .await
        });
        wait_advisory_lock(&db.pool, "ShareLock", false).await?;

        blocker.commit().await?;
        let merge_outcome = merge.await??;
        ensure!(
            merge_outcome.merge_id.is_some(),
            "merge did not apply: {merge_outcome:?}"
        );

        let resp = consent.await??;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 201,
            "consent after raced merge: expected 201, got {status}: {body}"
        );
        ensure!(
            body["user_id"] == target,
            "consent must land on the current canonical target: {body}"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM identity.consents WHERE user_id = '{target}' AND status = 'granted'"
                ),
            )
            .await?
                == 1,
            "consent must be stored under the merged target"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM identity.consents WHERE user_id = '{source}'"
                ),
            )
            .await?
                == 0,
            "no stale consent may be stored under the merged source"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM app.audit_log WHERE event_type = 'consent.recorded' AND subject_id = '{target}'"
                ),
            )
            .await?
                == 1,
            "consent audit must target the canonical profile"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM app.audit_log WHERE event_type = 'consent.recorded' AND subject_id = '{source}'"
                ),
            )
            .await?
                == 0,
            "no stale consent audit may target the merged source"
        );

        let _ = server.kill().await;
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    match (result, teardown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_consent_raced_erase_fails_closed_without_write() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await
                    && resp.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .context("server did not become ready")??;

        let owner = accounts::create_user(
            &db.pool,
            "race-erase@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin_key = accounts::create_api_key(
            &db.pool,
            "race-admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;

        let victim = internal_id(20);
        insert_profile(&db, &victim, "active", None).await?;
        insert_external_id(&db, "customer-erase-race", &victim).await?;

        // Run the real erasure row deletion in an open transaction so its
        // exclusive privacy lock blocks the consent request after the handler
        // has started.
        let mut blocker = db.pool.begin().await?;
        let related = vec![victim.clone()];
        open_engage_storage::security::delete_identity_rows(&mut blocker, &related).await?;
        wait_advisory_lock(&db.pool, "ExclusiveLock", true).await?;

        let url = format!("{origin}/v1/profiles/by-external-id/customer-erase-race/consents");
        let key = admin_key.raw_key.clone();
        let grant = json!({
            "channel": "email",
            "purpose": "marketing",
            "status": "granted",
            "occurred_at": "2026-12-30T14:00:00Z",
        });
        let client_for_request = client.clone();
        let consent = tokio::spawn(async move {
            client_for_request
                .post(url)
                .bearer_auth(key)
                .json(&grant)
                .send()
                .await
        });
        wait_advisory_lock(&db.pool, "ShareLock", false).await?;

        blocker.commit().await?;
        let resp = consent.await??;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 404,
            "consent after raced erase: expected 404, got {status}: {body}"
        );
        ensure!(
            count(&db, "SELECT count(*) FROM identity.consents").await? == 0,
            "erased identity must not receive a consent row"
        );
        ensure!(
            count(
                &db,
                "SELECT count(*) FROM app.audit_log WHERE event_type = 'consent.recorded'",
            )
            .await?
                == 0,
            "erased identity must not receive a consent audit row"
        );
        ensure!(
            count(
                &db,
                &format!("SELECT count(*) FROM identity.profiles WHERE user_id = '{victim}'"),
            )
            .await?
                == 0,
            "erasure must have committed"
        );

        let _ = server.kill().await;
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    match (result, teardown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

async fn wait_profile_lock_wait(pool: &sqlx::PgPool) -> TestResult<()> {
    for _ in 0..200 {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock' \
               AND query ILIKE '%FROM identity.profiles%FOR UPDATE%'",
        )
        .fetch_one(pool)
        .await?;
        if count > 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    anyhow::bail!("profile lock wait not observed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_consent_revalidates_after_profile_lock_wait() -> TestResult<()> {
    let db = TestDb::fresh().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let origin = format!("http://127.0.0.1:{port}");
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await
                    && resp.status() == 200
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .context("server did not become ready")??;

        let owner = accounts::create_user(
            &db.pool,
            "revalidate@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let admin_key = accounts::create_api_key(
            &db.pool,
            "revalidate-admin",
            &["admin".into(), "read".into()],
            owner,
            None,
        )
        .await?;
        let grant = json!({
            "channel": "email",
            "purpose": "marketing",
            "status": "granted",
            "occurred_at": "2026-12-30T15:00:00Z",
        });
        let post_consent = |external: &str, key: &str, body: Value| {
            let client = client.clone();
            let url = format!("{origin}/v1/profiles/by-external-id/{external}/consents");
            let key = key.to_string();
            async move {
                client
                    .post(url)
                    .bearer_auth(key)
                    .json(&body)
                    .send()
                    .await
            }
        };

        // Import-style merge outside the privacy gate: the consent snapshot
        // sees source active, then waits on the source profile row. The
        // committed move must be revalidated into the new canonical target.
        let source = internal_id(30);
        let target = internal_id(31);
        insert_profile(&db, &source, "active", None).await?;
        insert_profile(&db, &target, "active", None).await?;
        insert_external_id(&db, "customer-move-race", &source).await?;
        let mut blocker = db.pool.begin().await?;
        let locked: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM identity.profiles WHERE user_id = $1 FOR UPDATE",
        )
        .bind(&source)
        .fetch_optional(&mut *blocker)
        .await?;
        ensure!(locked.is_some(), "source profile missing");
        sqlx::query(
            "UPDATE identity.identifiers SET user_id = $1 \
             WHERE identifier_type = 'external_id' AND value = 'customer-move-race'",
        )
        .bind(&target)
        .execute(&mut *blocker)
        .await?;
        sqlx::query(
            "UPDATE identity.profiles SET status = 'merged', merged_into = $2 \
             WHERE user_id = $1",
        )
        .bind(&source)
        .bind(&target)
        .execute(&mut *blocker)
        .await?;
        let consent = tokio::spawn(post_consent(
            "customer-move-race",
            &admin_key.raw_key,
            grant.clone(),
        ));
        wait_profile_lock_wait(&db.pool).await?;
        blocker.commit().await?;
        let resp = consent.await??;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 201,
            "consent after moved owner: expected 201, got {status}: {body}"
        );
        ensure!(body["user_id"] == target, "moved owner must resolve: {body}");
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM identity.consents WHERE user_id = '{target}'"
                ),
            )
            .await?
                == 1,
            "consent must land on the moved target"
        );
        ensure!(
            count(
                &db,
                &format!("SELECT count(*) FROM identity.consents WHERE user_id = '{source}'"),
            )
            .await?
                == 0,
            "no stale consent may land on the old source"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM app.audit_log WHERE event_type = 'consent.recorded' AND subject_id = '{source}'"
                ),
            )
            .await?
                == 0,
            "no stale consent audit may land on the old source"
        );

        // Erased tombstone committed while the consent waits on the profile
        // lock must fail closed with no consent or audit write.
        let victim = internal_id(32);
        insert_profile(&db, &victim, "active", None).await?;
        insert_external_id(&db, "customer-erased-race", &victim).await?;
        let mut blocker = db.pool.begin().await?;
        let locked: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM identity.profiles WHERE user_id = $1 FOR UPDATE",
        )
        .bind(&victim)
        .fetch_optional(&mut *blocker)
        .await?;
        ensure!(locked.is_some(), "victim profile missing");
        sqlx::query(
            "UPDATE identity.profiles SET status = 'erased', erased_at = clock_timestamp() \
             WHERE user_id = $1",
        )
        .bind(&victim)
        .execute(&mut *blocker)
        .await?;
        let consent = tokio::spawn(post_consent(
            "customer-erased-race",
            &admin_key.raw_key,
            grant.clone(),
        ));
        wait_profile_lock_wait(&db.pool).await?;
        blocker.commit().await?;
        let resp = consent.await??;
        let status = resp.status().as_u16();
        let body: Value = resp.json().await?;
        ensure!(
            status == 410,
            "consent after erased tombstone: expected 410, got {status}: {body}"
        );
        ensure!(
            count(
                &db,
                &format!("SELECT count(*) FROM identity.consents WHERE user_id = '{victim}'"),
            )
            .await?
                == 0,
            "erased victim must not receive a consent row"
        );
        ensure!(
            count(
                &db,
                &format!(
                    "SELECT count(*) FROM app.audit_log WHERE event_type = 'consent.recorded' AND subject_id = '{victim}'"
                ),
            )
            .await?
                == 0,
            "erased victim must not receive a consent audit row"
        );

        let _ = server.kill().await;
        Ok(())
    }
    .await;
    let teardown = db.teardown().await;
    match (result, teardown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

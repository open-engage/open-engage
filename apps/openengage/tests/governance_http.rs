//! Real-HTTP ordinary-user permission tests for role governance: a single
//! Edit capability (Admin scope), DLQ retry as a refinement, role-ceiling
//! clamping, read compatibility for audit, and owner fixed-role controls.

use anyhow::{Context, bail, ensure};
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::process::{Child, Command};

struct ServerProc {
    child: Option<Child>,
    base_url: String,
}

impl ServerProc {
    async fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

impl Drop for ServerProc {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
    }
}

fn server_command(db: &TestDb, origin: &str) -> Command {
    use base64::Engine;
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_openengage"));
    cmd.kill_on_drop(true)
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
    cmd
}

async fn spawn_server(db: &TestDb) -> anyhow::Result<ServerProc> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let mut last_err = None;
    for _ in 0..2 {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        let mut child = server_command(db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()
            .context("spawning openengage server")?;
        let ready = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(Some(status)) = child.try_wait() {
                    bail!("server exited during startup with {status}");
                }
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await
                    && resp.status() == 200
                {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await;
        match ready {
            Ok(Ok(())) => {
                return Ok(ServerProc {
                    child: Some(child),
                    base_url: origin,
                });
            }
            Ok(Err(err)) => last_err = Some(err),
            Err(elapsed) => last_err = Some(elapsed.into()),
        }
        let _ = child.kill().await;
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("server did not start")))
}

async fn finish<T>(
    db: TestDb,
    mut server: ServerProc,
    result: anyhow::Result<T>,
) -> anyhow::Result<T> {
    server.stop().await;
    match (result, db.teardown().await) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

async fn session_for(
    client: &reqwest::Client,
    base: &str,
    email: &str,
) -> anyhow::Result<(String, String)> {
    let login = client
        .post(format!("{base}/console/login"))
        .form(&[("email", email), ("password", "local-only-fixture")])
        .send()
        .await?;
    let status = login.status().as_u16();
    let text = login.text().await.unwrap_or_default();
    ensure!(
        status == 200,
        "login {email}: expected 200, got {status}: {text}"
    );
    // Re-issue the login to inspect its Set-Cookie deterministically (no jar).
    let login = client
        .post(format!("{base}/console/login"))
        .form(&[("email", email), ("password", "local-only-fixture")])
        .send()
        .await?;
    let cookie = login
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .map(str::trim)
        .find(|part| part.starts_with("oe_session="))
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("login {email}: missing oe_session cookie"))?;
    let session = client
        .get(format!("{base}/console/session"))
        .header("cookie", &cookie)
        .send()
        .await?;
    let status = session.status().as_u16();
    let body: Value = session.json().await?;
    ensure!(
        status == 200,
        "session {email}: expected 200, got {status}: {body}"
    );
    let csrf = body["csrf"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("session {email}: missing csrf in {body}"))?
        .to_string();
    Ok((cookie, csrf))
}

async fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    cookie: &str,
    csrf: Option<&str>,
    body: Option<Value>,
) -> anyhow::Result<(u16, String, Value)> {
    let mut req = client.request(method, url).header("cookie", cookie);
    if let Some(csrf) = csrf {
        req = req.header("x-csrf-token", csrf);
    }
    if let Some(value) = body {
        req = req.json(&value);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let parsed = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok((status, text, parsed))
}

async fn api_send(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    key: &str,
    body: Option<Value>,
) -> anyhow::Result<(u16, String, Value)> {
    let mut req = client.request(method, url).bearer_auth(key);
    if let Some(value) = body {
        req = req.json(&value);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let parsed = serde_json::from_str(&text).unwrap_or(Value::Null);
    Ok((status, text, parsed))
}

async fn create_static_segment(
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
    csrf: &str,
    name: &str,
) -> anyhow::Result<(u16, String, Value)> {
    request(
        client,
        reqwest::Method::POST,
        &format!("{base}/v1/segments"),
        cookie,
        Some(csrf),
        Some(json!({"name": name, "kind": "static"})),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_sessions_enforce_edit_dlq_ceiling_and_audit_reads() -> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
    for (email, role) in [
        ("owner@example.invalid", "owner"),
        ("admin@example.invalid", "admin"),
        ("growth@example.invalid", "growth"),
        ("analyst@example.invalid", "analyst"),
        ("member@example.invalid", "member"),
    ] {
        accounts::create_user(&db.pool, email, None, "local-only-fixture", role).await?;
    }
    let server = spawn_server(&db).await?;
    let result = exercise_governance(&db, &server).await;
    finish(db, server, result).await
}

async fn exercise_governance(db: &TestDb, server: &ServerProc) -> anyhow::Result<()> {
    {
        let base = server.base_url.clone();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;

        let (owner_cookie, owner_csrf) =
            session_for(&client, &base, "owner@example.invalid").await?;
        let (growth_cookie, growth_csrf) =
            session_for(&client, &base, "growth@example.invalid").await?;
        let (analyst_cookie, analyst_csrf) =
            session_for(&client, &base, "analyst@example.invalid").await?;
        let (admin_cookie, admin_csrf) =
            session_for(&client, &base, "admin@example.invalid").await?;
        let (member_cookie, member_csrf) =
            session_for(&client, &base, "member@example.invalid").await?;

        // Session scope truth: Growth has Edit (admin), import and read but no
        // privacy erase; Analyst is read-only; Admin has all five scopes.
        let (_, _, growth_session) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/console/session"),
            &growth_cookie,
            None,
            None,
        )
        .await?;
        let growth_scopes: Vec<&str> = growth_session["scopes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        for expected in ["read", "admin", "import:manage"] {
            ensure!(
                growth_scopes.contains(&expected),
                "growth session missing {expected}: {growth_scopes:?}"
            );
        }
        ensure!(
            !growth_scopes.contains(&"privacy:erase"),
            "growth session must not have privacy:erase: {growth_scopes:?}"
        );

        // Default Growth can author (Edit) and read; Analyst can read but not edit.
        let (status, text, _) = create_static_segment(
            &client,
            &base,
            &growth_cookie,
            &growth_csrf,
            "growth-default",
        )
        .await?;
        ensure!(
            status == 201,
            "growth default create segment: expected 201, got {status}: {text}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/v1/segments"),
            &analyst_cookie,
            None,
            None,
        )
        .await?;
        ensure!(
            status == 200,
            "analyst read segments: expected 200, got {status}: {text}"
        );
        let (status, text, _) = create_static_segment(
            &client,
            &base,
            &analyst_cookie,
            &analyst_csrf,
            "analyst-denied",
        )
        .await?;
        ensure!(
            status == 403,
            "analyst create segment: expected 403, got {status}: {text}"
        );

        // Audit read stays compatible for read-scoped ordinary users; verify
        // remains owner-only elsewhere.
        for (name, cookie) in [("admin", &admin_cookie), ("analyst", &analyst_cookie)] {
            let (status, text, _) = request(
                &client,
                reqwest::Method::GET,
                &format!("{base}/audit"),
                cookie,
                None,
                None,
            )
            .await?;
            ensure!(
                status == 200,
                "{name} audit read: expected 200, got {status}: {text}"
            );
        }
        let (status, text, _) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/privacy/retention/purge"),
            &growth_cookie,
            Some(&growth_csrf),
            Some(json!({"dry_run": true})),
        )
        .await?;
        ensure!(
            status == 403,
            "growth privacy erase: expected 403, got {status}: {text}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/privacy/retention/purge"),
            &admin_cookie,
            Some(&admin_csrf),
            Some(json!({"dry_run": true})),
        )
        .await?;
        ensure!(
            status == 200,
            "admin privacy erase: expected 200, got {status}: {text}"
        );

        // Owner remains fixed and cannot be edited through the role endpoint.
        let (status, text, _) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/owner"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 1,
                "can_read": true,
                "can_admin": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_author": true
            })),
        )
        .await?;
        ensure!(
            status == 422,
            "fixed owner role update: expected 422, got {status}: {text}"
        );

        // Unchecking Edit must remove Admin even if Author/DLQ flags are sent
        // true; over-ceiling PrivacyErase for Growth is clamped off.
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/growth"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 1,
                "can_read": true,
                "can_author": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_admin": false
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "update growth role: expected 200, got {status}: {text}"
        );
        ensure!(
            updated["can_admin"] == false,
            "can_admin normalized off: {updated}"
        );
        ensure!(
            updated["can_author"] == false,
            "author mirror off: {updated}"
        );
        ensure!(
            updated["can_dlq_retry"] == false,
            "DLQ cannot stand alone: {updated}"
        );
        ensure!(
            updated["can_privacy_erase"] == false,
            "ceiling clamp privacy: {updated}"
        );
        ensure!(updated["can_import"] == true, "import preserved: {updated}");
        let growth_version = updated["version"].as_i64().unwrap_or(2);

        let (status, text, _) = create_static_segment(
            &client,
            &base,
            &growth_cookie,
            &growth_csrf,
            "growth-after-uncheck",
        )
        .await?;
        ensure!(
            status == 403,
            "growth create segment after Edit off: expected 403, got {status}: {text}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/v1/segments"),
            &growth_cookie,
            None,
            None,
        )
        .await?;
        ensure!(
            status == 200,
            "growth read remains: expected 200, got {status}: {text}"
        );
        let discard_body = json!({
            "items": [{"source": "webhook", "id": "00000000-0000-0000-0000-000000000000"}],
            "reason": "ordinary permission check"
        });
        let (status, text, _) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/delivery-logs/discard"),
            &growth_cookie,
            Some(&growth_csrf),
            Some(discard_body.clone()),
        )
        .await?;
        ensure!(
            status == 403,
            "DLQ without Edit: expected 403, got {status}: {text}"
        );

        // Re-enable Edit without DLQ: segments work, DLQ is explicitly denied.
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/growth"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": growth_version,
                "can_read": true,
                "can_admin": true,
                "can_import": true,
                "can_dlq_retry": false,
                "can_privacy_erase": true,
                "can_author": false
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "re-enable growth edit: expected 200, got {status}: {text}"
        );
        ensure!(updated["can_admin"] == true, "edit on: {updated}");
        ensure!(updated["can_author"] == true, "author mirror on: {updated}");
        ensure!(updated["can_dlq_retry"] == false, "dlq off: {updated}");
        let growth_version = updated["version"].as_i64().unwrap_or(3);
        let (status, text, _) = create_static_segment(
            &client,
            &base,
            &growth_cookie,
            &growth_csrf,
            "growth-edit-again",
        )
        .await?;
        ensure!(
            status == 201,
            "growth edit re-enabled: expected 201, got {status}: {text}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/delivery-logs/discard"),
            &growth_cookie,
            Some(&growth_csrf),
            Some(discard_body.clone()),
        )
        .await?;
        ensure!(
            status == 403 && text.contains("DLQ retry is not granted"),
            "DLQ denied while Edit on: expected DLQ 403, got {status}: {text}"
        );

        // Enable the DLQ refinement: replay/discard reaches the handler.
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/growth"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": growth_version,
                "can_read": true,
                "can_admin": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": false,
                "can_author": true
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "enable growth dlq: expected 200, got {status}: {text}"
        );
        ensure!(updated["can_dlq_retry"] == true, "dlq on: {updated}");
        let (status, text, body) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/delivery-logs/discard"),
            &growth_cookie,
            Some(&growth_csrf),
            Some(discard_body),
        )
        .await?;
        ensure!(
            status == 200,
            "DLQ refinement allowed: expected 200, got {status}: {text}"
        );
        ensure!(
            body["results"][0]["outcome"] == "not_found",
            "discard handler result: {body}"
        );

        // Analyst ceiling cannot be widened via API: Edit/Import/Privacy stay off.
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/analyst"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 1,
                "can_read": true,
                "can_admin": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_author": true
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "update analyst role: expected 200, got {status}: {text}"
        );
        ensure!(
            updated["can_admin"] == false,
            "analyst edit clamped: {updated}"
        );
        ensure!(
            updated["can_import"] == false,
            "analyst import clamped: {updated}"
        );
        ensure!(
            updated["can_privacy_erase"] == false,
            "analyst privacy clamped: {updated}"
        );
        let (status, text, _) = create_static_segment(
            &client,
            &base,
            &analyst_cookie,
            &analyst_csrf,
            "analyst-still-denied",
        )
        .await?;
        ensure!(
            status == 403,
            "analyst still denied: expected 403, got {status}: {text}"
        );

        // Removing Read surfaces a dashboard denial for the ordinary user.
        let analyst_version = updated["version"].as_i64().unwrap_or(2);
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/analyst"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": analyst_version,
                "can_read": false,
                "can_admin": false,
                "can_import": false,
                "can_dlq_retry": false,
                "can_privacy_erase": false,
                "can_author": false
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "remove analyst read: expected 200, got {status}: {text}"
        );
        ensure!(updated["can_read"] == false, "analyst read off: {updated}");
        let (status, text, _) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/profiles"),
            &analyst_cookie,
            None,
            None,
        )
        .await?;
        ensure!(
            status == 401,
            "analyst without Read must lose dashboard access, got {status}: {text}"
        );

        // Existing owner-set restrictions on Admin survive upgrade and remain
        // effective through HTTP. Restrict Admin to read-only (Edit/Import/
        // Privacy/DLQ removed) as an older override row could.
        sqlx::query(
            "UPDATE app.role_permissions SET can_read=true, can_author=false, \
             can_import=false, can_dlq_retry=false, can_privacy_erase=false, \
             can_admin=false, version=4 WHERE role='admin'",
        )
        .execute(&db.pool)
        .await?;
        let session_scopes = |cookie: String| {
            let client = client.clone();
            let url = format!("{base}/console/session");
            async move {
                let (status, text, body) =
                    request(&client, reqwest::Method::GET, &url, &cookie, None, None).await?;
                ensure!(status == 200, "session scopes: {status}: {text}");
                Ok::<Vec<String>, anyhow::Error>(
                    body["scopes"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect(),
                )
            }
        };
        let admin_scopes = session_scopes(admin_cookie.clone()).await?;
        ensure!(
            admin_scopes.iter().any(|s| s == "read") && !admin_scopes.iter().any(|s| s == "admin"),
            "restricted Admin must keep read without Edit: {admin_scopes:?}"
        );
        let (status, text, _) = create_static_segment(
            &client,
            &base,
            &admin_cookie,
            &admin_csrf,
            "restricted-admin-denied",
        )
        .await?;
        ensure!(
            status == 403,
            "restricted Admin segment create: expected 403, got {status}: {text}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/audit"),
            &admin_cookie,
            None,
            None,
        )
        .await?;
        ensure!(
            status == 200,
            "restricted Admin audit read: expected 200, got {status}: {text}"
        );

        // Explicit owner action intentionally restores an allowed permission.
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/admin"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 4,
                "can_read": true,
                "can_admin": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_author": false
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "owner restore admin permissions: expected 200, got {status}: {text}"
        );
        ensure!(
            updated["can_admin"] == true
                && updated["can_author"] == true
                && updated["can_dlq_retry"] == true
                && updated["version"] == 5,
            "owner restore response: {updated}"
        );
        let restored_scopes = session_scopes(admin_cookie.clone()).await?;
        for expected in [
            "read",
            "admin",
            "import:manage",
            "privacy:erase",
            "ingest:write",
        ] {
            ensure!(
                restored_scopes.iter().any(|s| s == expected),
                "restored Admin session missing {expected}: {restored_scopes:?}"
            );
        }
        let (status, text, _) =
            create_static_segment(&client, &base, &admin_cookie, &admin_csrf, "admin-segment")
                .await?;
        ensure!(
            status == 201,
            "restored admin create segment: expected 201, got {status}: {text}"
        );

        // Member stays within its ingest+read base ceiling: owner cannot grant
        // Edit/Import/Privacy/DLQ, but can intentionally remove/restore Read.
        let member_scopes = session_scopes(member_cookie.clone()).await?;
        ensure!(
            member_scopes.iter().any(|s| s == "read")
                && member_scopes.iter().any(|s| s == "ingest:write")
                && !member_scopes.iter().any(|s| s == "admin"),
            "member default scopes: {member_scopes:?}"
        );
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/member"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 1,
                "can_read": true,
                "can_admin": true,
                "can_import": true,
                "can_dlq_retry": true,
                "can_privacy_erase": true,
                "can_author": true
            })),
        )
        .await?;
        ensure!(
            status == 200,
            "member ceiling update: expected 200, got {status}: {text}"
        );
        ensure!(
            updated["can_read"] == true
                && updated["can_admin"] == false
                && updated["can_author"] == false
                && updated["can_import"] == false
                && updated["can_dlq_retry"] == false
                && updated["can_privacy_erase"] == false,
            "member capabilities must stay within base ceiling: {updated}"
        );
        let member_post = create_static_segment(
            &client,
            &base,
            &member_cookie,
            &member_csrf,
            "member-denied",
        )
        .await?;
        ensure!(
            member_post.0 == 403,
            "member segment create: expected 403, got {}: {}",
            member_post.0,
            member_post.1
        );
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/member"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 2,
                "can_read": false,
                "can_admin": false,
                "can_import": false,
                "can_dlq_retry": false,
                "can_privacy_erase": false,
                "can_author": false
            })),
        )
        .await?;
        ensure!(
            status == 200 && updated["can_read"] == false,
            "remove member read: expected read off, got {status}: {text}"
        );
        let member_scopes = session_scopes(member_cookie.clone()).await?;
        ensure!(
            member_scopes.iter().any(|s| s == "ingest:write")
                && !member_scopes.iter().any(|s| s == "read"),
            "member without read should retain ingest only: {member_scopes:?}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/profiles"),
            &member_cookie,
            None,
            None,
        )
        .await?;
        ensure!(
            status == 401,
            "member without Read must lose dashboard access, got {status}: {text}"
        );
        let (status, text, updated) = request(
            &client,
            reqwest::Method::POST,
            &format!("{base}/console/role-permissions/member"),
            &owner_cookie,
            Some(&owner_csrf),
            Some(json!({
                "expected_version": 3,
                "can_read": true,
                "can_admin": false,
                "can_import": false,
                "can_dlq_retry": false,
                "can_privacy_erase": false,
                "can_author": false
            })),
        )
        .await?;
        ensure!(
            status == 200 && updated["can_read"] == true,
            "restore member read: expected read on, got {status}: {text}"
        );
        let (status, text, _) = request(
            &client,
            reqwest::Method::GET,
            &format!("{base}/v1/segments"),
            &member_cookie,
            None,
            None,
        )
        .await?;
        ensure!(
            status == 200,
            "restored member read: expected 200, got {status}: {text}"
        );

        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn journey_publish_rejects_static_enter_and_unready_audience_but_saves_drafts()
-> anyhow::Result<()> {
    let db = TestDb::fresh().await?;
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
        "admin",
        &["admin".into(), "read".into()],
        owner,
        None,
    )
    .await?;
    let server = spawn_server(&db).await?;
    let result = async {
        let base = server.base_url.clone();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        let key = admin_key.raw_key.as_str();
        let static_seg = open_engage_storage::segments::create_segment(
            &db.pool, "frozen", None, "static", None, None,
        )
        .await?;
        let dynamic_seg = open_engage_storage::segments::create_segment(
            &db.pool,
            "live",
            None,
            "dynamic",
            Some(json!({"type":"attribute","attribute":"x","op":"eq","value":1})),
            None,
        )
        .await?;
        let def = |name: &str, trigger: Value| {
            json!({
                "name": name,
                "trigger": trigger,
                "entry_node_id": "end",
                "nodes": [{"id":"end","type":"end","outcome":"completed"}],
                "edges": []
            })
        };
        let create = |definition: Value| {
            let client = client.clone();
            let base = base.clone();
            let key = key.to_string();
            async move {
                api_send(
                    &client,
                    reqwest::Method::POST,
                    &format!("{base}/v1/journeys"),
                    &key,
                    Some(definition),
                )
                .await
            }
        };

        // Static segment cannot start an automatic enter journey.
        let (status, text, _) = create(def(
            "static-enter",
            json!({
                "type": "segment_enter",
                "segment_id": static_seg.segment_id.to_string()
            }),
        ))
        .await?;
        ensure!(
            status == 422 && text.contains("static lists can be used with a scheduled trigger"),
            "static enter create: expected 422, got {status}: {text}"
        );

        // Ready static works for scheduled drafts and publishes.
        let (status, text, created) = create(def(
            "scheduled-static",
            json!({
                "type": "scheduled",
                "cron": "0 9 * * *",
                "timezone": "UTC",
                "segment_id": static_seg.segment_id.to_string()
            }),
        ))
        .await?;
        ensure!(
            status == 201,
            "scheduled static draft: expected 201, got {status}: {text}"
        );
        let static_id = created["journey_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("no journey id: {created}"))?
            .to_string();
        let (status, text, _) = api_send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/journeys/{static_id}/activate"),
            key,
            Some(json!({"version": 1})),
        )
        .await?;
        ensure!(
            status == 200,
            "scheduled static publish: expected 200, got {status}: {text}"
        );

        // Draft saves accept an incomplete audience / static enter revision,
        // but publishing an unready audience is blocked until readiness.
        let (status, text, created) = create(def(
            "scheduled-dynamic",
            json!({
                "type": "scheduled",
                "cron": "0 9 * * *",
                "timezone": "UTC",
                "segment_id": dynamic_seg.segment_id.to_string()
            }),
        ))
        .await?;
        ensure!(
            status == 201,
            "scheduled dynamic draft: expected 201, got {status}: {text}"
        );
        let dynamic_id = created["journey_id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("no journey id: {created}"))?
            .to_string();
        let (status, text, _) = api_send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/journeys/{dynamic_id}/activate"),
            key,
            Some(json!({"version": 1})),
        )
        .await?;
        ensure!(
            status == 422 && text.contains("journey audience must be ready before publishing"),
            "unready publish: expected 422, got {status}: {text}"
        );
        // PUT draft-save accepts static enter without validation; activation rejects.
        let (status, text, _) = api_send(
            &client,
            reqwest::Method::PUT,
            &format!("{base}/v1/journeys/{dynamic_id}"),
            key,
            Some(def(
                "draft-static-enter",
                json!({
                    "type": "segment_enter",
                    "segment_id": static_seg.segment_id.to_string()
                }),
            )),
        )
        .await?;
        ensure!(
            status == 200,
            "draft save static enter: expected 200, got {status}: {text}"
        );
        let (status, text, _) = api_send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/journeys/{dynamic_id}/activate"),
            key,
            Some(json!({"version": 2})),
        )
        .await?;
        ensure!(
            status == 422 && text.contains("static lists can be used with a scheduled trigger"),
            "static enter publish: expected 422, got {status}: {text}"
        );

        sqlx::query(
            "UPDATE segments.segment_defs SET membership_status = 'ready' WHERE segment_id = $1",
        )
        .bind(dynamic_seg.segment_id)
        .execute(&db.pool)
        .await?;
        let (status, text, _) = api_send(
            &client,
            reqwest::Method::PUT,
            &format!("{base}/v1/journeys/{dynamic_id}"),
            key,
            Some(def(
                "ready-scheduled",
                json!({
                    "type": "scheduled",
                    "cron": "0 9 * * *",
                    "timezone": "UTC",
                    "segment_id": dynamic_seg.segment_id.to_string()
                }),
            )),
        )
        .await?;
        ensure!(
            status == 200,
            "ready draft save: expected 200, got {status}: {text}"
        );
        let (status, text, _) = api_send(
            &client,
            reqwest::Method::POST,
            &format!("{base}/v1/journeys/{dynamic_id}/activate"),
            key,
            Some(json!({"version": 3})),
        )
        .await?;
        ensure!(
            status == 200,
            "ready publish: expected 200, got {status}: {text}"
        );
        Ok(())
    }
    .await;
    finish(db, server, result).await
}

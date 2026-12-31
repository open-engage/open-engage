#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Executes the `api.http` parity corpus cases against a real spawned
//! `openengage` process backed by a disposable PostgreSQL 18 `TestDb`.
//! Every case compares a deterministic projection of the real HTTP response
//! with its frozen golden through `DifferentialOracle`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use base64::Engine;
use open_engage_engine::accounts;
use open_engage_testkit::TestDb;
use open_engage_testkit::parity::{DifferentialOracle, ParityCase, frozen_corpus};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::process::{Child, Command};
use uuid::Uuid;

type TestResult<T = ()> = anyhow::Result<T>;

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
    for key in [
        "OPENENGAGE_META_APP_ID",
        "OPENENGAGE_META_APP_SECRET",
        "OPENENGAGE_META_BASE_URL",
        "OPENENGAGE_META_OAUTH_DIALOG_URL",
        "OPENENGAGE_PUBLIC_URL",
        "OPENENGAGE_TIKTOK_APP_ID",
        "OPENENGAGE_TIKTOK_SECRET",
        "OPENENGAGE_GOOGLE_CLIENT_ID",
        "OPENENGAGE_GOOGLE_CLIENT_SECRET",
        "OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN",
        "OPENENGAGE_SES_ACCESS_KEY_ID",
        "OPENENGAGE_SES_SECRET_ACCESS_KEY",
        "OPENENGAGE_SES_REGION",
        "OPENENGAGE_SES_FROM_EMAIL",
        "OPENENGAGE_SES_ENDPOINT_URL",
        "OPENENGAGE_SES_SNS_TOPIC_ARN",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_REGION",
        "TWILIO_ACCOUNT_SID",
        "TWILIO_AUTH_TOKEN",
        "TWILIO_FROM_NUMBER",
        "OPENENGAGE_FCM_SERVICE_ACCOUNT_JSON",
        "OPENENGAGE_FCM_SERVER_KEY",
        "OPENENGAGE_FCM_ENDPOINT",
        "OPENENGAGE_APNS_KEY_ID",
        "OPENENGAGE_APNS_TEAM_ID",
        "OPENENGAGE_APNS_BUNDLE_ID",
        "OPENENGAGE_APNS_PRIVATE_KEY",
        "OPENENGAGE_APNS_BEARER_TOKEN",
        "OPENENGAGE_APNS_ENDPOINT",
        "OPENENGAGE_ALLOW_INSECURE_WEBHOOKS",
        "OPENENGAGE_WEBHOOK_DENY_CIDRS",
        "OPENENGAGE_WEBHOOK_ALLOWLIST",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

async fn spawn_server(db: &TestDb) -> TestResult<ServerProc> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let mut last_err: Option<anyhow::Error> = None;
    for _attempt in 0..2 {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        let mut child = server_command(db, &origin)
            .env("OPENENGAGE_ROLE", "serve-api")
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()
            .context("spawning openengage server")?;
        let ready = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(Some(status)) = child.try_wait() {
                    bail!("server exited during startup with {status}");
                }
                if let Ok(resp) = client.get(format!("{origin}/readyz")).send().await {
                    let status = resp.status().as_u16();
                    if status == 200 {
                        return Ok(());
                    }
                    // serve-api has no worker loop, so readiness is 503 with only the
                    // worker check failing once postgres and migrations are ready.
                    if status == 503
                        && let Ok(body) = resp.json::<Value>().await
                        && let Some(errors) = body["errors"].as_array()
                        && !errors.is_empty()
                        && errors
                            .iter()
                            .all(|err| err["field"].as_str() == Some("worker"))
                    {
                        return Ok(());
                    }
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
        let _ = child.wait().await;
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("server did not become ready")))
}

async fn seed(db: &TestDb) -> TestResult<Uuid> {
    sqlx::query(
        "INSERT INTO identity.profiles (user_id, attributes) VALUES \
         ('usr_http_target', '{\"plan\":\"pro\"}'::jsonb), \
         ('usr_http_batch', '{}'::jsonb)",
    )
    .execute(&db.pool)
    .await?;

    let seg = open_engage_storage::segments::create_segment(
        &db.pool,
        "HTTP parity static audience",
        Some("Static list parity fixture"),
        "static",
        None,
        None,
    )
    .await?;
    open_engage_storage::segments::import_static_members(
        &db.pool,
        seg.segment_id,
        1,
        &["usr_http_target".to_string(), "usr_http_batch".to_string()],
    )
    .await?;

    let anchor: f64 = sqlx::query_scalar(
        "SELECT (floor(extract(epoch from clock_timestamp()) / 3600) * 3600)::double precision",
    )
    .fetch_one(&db.pool)
    .await?;
    for (offset_sec, source) in [(60.0, "http"), (120.0, "batch"), (180.0, "sdk")] {
        sqlx::query(
            "INSERT INTO events.events (occurred_at, event_id, user_id, type, source) \
             VALUES (to_timestamp($1), $2, 'usr_http_target', 'http_parity_event', $3)",
        )
        .bind(anchor - 3600.0 + offset_sec)
        .bind(Uuid::now_v7())
        .bind(source)
        .execute(&db.pool)
        .await?;
    }
    sqlx::query(
        "INSERT INTO app.usage_counters \
           (counter_key, bucket_kind, bucket_start, shard, value, expires_at) \
         VALUES ('ingest.events.1m', '1m', to_timestamp($1), 0, 42, \
                 clock_timestamp() + interval '1 hour')",
    )
    .bind(anchor)
    .execute(&db.pool)
    .await?;

    open_engage_storage::journeys::create_journey(
        &db.pool,
        "HTTP parity draft journey",
        "never",
        json!({
            "description": "Draft journey for HTTP parity",
            "trigger": {"type": "api"},
            "entry_conditions": null,
            "exit_conditions": [],
            "goals": [],
            "entry_node_id": "wait",
            "nodes": [
                {"id": "wait", "type": "wait_duration", "duration": "P1D"},
                {"id": "done", "type": "end", "outcome": "completed"}
            ],
            "edges": [{"from": "wait", "to": "done", "label": "next"}]
        }),
        None,
    )
    .await?;

    open_engage_storage::delivery::insert_template(
        &db.pool,
        "HTTP parity email",
        "email",
        "draft",
        Some("Hello {{user_id}}"),
        "Body for HTTP parity",
        Some("from@example.invalid"),
        Some("Parity"),
        None,
        "parity-http",
    )
    .await?;
    Ok(seg.segment_id)
}

async fn seed_destination(db: &TestDb) -> TestResult {
    let (ciphertext, nonce) = open_engage_engine::delivery::encrypt_secret(
        &[8u8; 32],
        "whsec_http_parity_0123456789abcdef",
    )
    .context("encrypting HTTP parity destination secret")?;
    let mut conn = db.pool.acquire().await?;
    open_engage_storage::delivery::insert_destination(
        &mut conn,
        "HTTP parity webhook",
        "https://hooks.example.invalid/openengage",
        &[
            "message.delivered".to_string(),
            "profile.deleted".to_string(),
        ],
        &ciphertext,
        &nonce,
        5,
        5000,
        3,
        "parity-http",
    )
    .await?;
    Ok(())
}

async fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
    key: Option<&str>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> TestResult<(u16, Value)> {
    let mut req = client.request(method, url);
    if let Some(key) = key {
        req = req.bearer_auth(key);
    }
    if let Some(body) = body {
        req = req.json(&body);
    }
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let text = resp.text().await?;
    let value: Value = serde_json::from_str(&text)
        .with_context(|| format!("response not JSON (status {status}): {text}"))?;
    Ok((status, value))
}

fn ts_shape(value: &Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::String(_) => json!("<timestamp>"),
        other => other.clone(),
    }
}

fn id_shape(value: &Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::String(s) if Uuid::parse_str(s).is_ok() => json!("<uuid>"),
        other => other.clone(),
    }
}

fn cursor_shape(value: &Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::String(_) => json!("<cursor>"),
        other => other.clone(),
    }
}

fn project_auth(status: u16, body: &Value) -> Value {
    json!({
        "status": status,
        "type": body["type"],
        "title": body["title"],
        "body_status": body["status"],
        "detail": body["detail"],
        "code": body["code"],
        "has_instance": body.get("instance").is_some(),
        "has_errors": body.get("errors").is_some(),
    })
}

fn project_usage(status: u16, body: &Value) -> Value {
    let counters = body["counters"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    json!({
                        "counter_key": row["counter_key"],
                        "bucket_kind": row["bucket_kind"],
                        "bucket_start_present": row["bucket_start"].is_string(),
                        "used": row["used"],
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "counters": counters,
        "profiles_total": body["profiles_total"],
        "events_total": body["events_total"],
    })
}

fn project_limits(status: u16, body: &Value) -> Value {
    json!({"status": status, "body": body})
}

fn project_analytics(status: u16, body: &Value) -> Value {
    let buckets = body["buckets"].as_array().cloned().unwrap_or_default();
    let start = body["start"].as_i64().unwrap_or(0);
    let end = body["end"].as_i64().unwrap_or(0);
    let spacing_ok = buckets.windows(2).all(|pair| {
        let left = pair[0]["bucket"].as_i64().unwrap_or(0);
        let right = pair[1]["bucket"].as_i64().unwrap_or(0);
        right - left == 3600
    });
    let nonzero: Vec<Value> = buckets
        .iter()
        .filter(|bucket| {
            ["http", "batch", "sdk", "imported"]
                .iter()
                .any(|key| bucket.get(*key).and_then(Value::as_i64).unwrap_or(0) > 0)
        })
        .map(|bucket| {
            json!({
                "http": bucket["http"],
                "batch": bucket["batch"],
                "sdk": bucket["sdk"],
                "imported": bucket["imported"],
            })
        })
        .collect();
    json!({
        "status": status,
        "hours": body["hours"],
        "start_hour_aligned": start % 3600 == 0,
        "span_hours": (end - start) / 3600,
        "bucket_count": buckets.len(),
        "hour_spacing": spacing_ok,
        "zero_buckets": buckets.len().saturating_sub(nonzero.len()),
        "nonzero": nonzero,
    })
}

fn project_segments(status: u16, body: &Value) -> Value {
    let rows = body["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    let mut out = row.clone();
                    if let Some(obj) = out.as_object_mut() {
                        for key in ["segment_id", "snapshot_of"] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), id_shape(value));
                            }
                        }
                        for key in [
                            "captured_at",
                            "evaluated_at",
                            "reconciled_at",
                            "created_at",
                            "updated_at",
                            "member_count_computed_at",
                        ] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), ts_shape(value));
                            }
                        }
                        if let Some(Value::Object(run)) = obj.get_mut("last_run") {
                            let run_id = run.get("run_id").map(id_shape);
                            if let Some(run_id) = run_id {
                                run.insert("run_id".to_string(), run_id);
                            }
                            for key in ["started_at", "completed_at"] {
                                if let Some(value) = run.get(key) {
                                    run.insert(key.to_string(), ts_shape(value));
                                }
                            }
                        }
                    }
                    out
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "data": rows,
        "next_cursor": cursor_shape(&body["next_cursor"]),
    })
}

fn project_segment_members(status: u16, body: &Value) -> Value {
    let rows = body["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    let mut out = row.clone();
                    if let Some(obj) = out.as_object_mut() {
                        if let Some(value) = obj.get("segment_id") {
                            obj.insert("segment_id".to_string(), id_shape(value));
                        }
                        for key in ["matched_at", "evaluated_at"] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), ts_shape(value));
                            }
                        }
                    }
                    out
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "data": rows,
        "next_cursor": cursor_shape(&body["next_cursor"]),
    })
}

fn project_destinations(status: u16, body: &Value) -> Value {
    let rows = body["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    let mut out = row.clone();
                    if let Some(obj) = out.as_object_mut() {
                        if let Some(value) = obj.get("destination_id") {
                            obj.insert("destination_id".to_string(), id_shape(value));
                        }
                        for key in [
                            "signing_secret_rotated_at",
                            "last_tested_at",
                            "created_at",
                            "updated_at",
                        ] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), ts_shape(value));
                            }
                        }
                    }
                    out
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "data": rows,
        "next_cursor": cursor_shape(&body["next_cursor"]),
    })
}

fn project_journeys(status: u16, body: &Value) -> Value {
    let rows = body["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    let mut out = row.clone();
                    if let Some(obj) = out.as_object_mut() {
                        if let Some(value) = obj.get("journey_id") {
                            obj.insert("journey_id".to_string(), id_shape(value));
                        }
                        for key in ["created_at", "updated_at"] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), ts_shape(value));
                            }
                        }
                    }
                    out
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "data": rows,
        "next_cursor": cursor_shape(&body["next_cursor"]),
    })
}

fn project_templates(status: u16, body: &Value) -> Value {
    let rows = body["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    let mut out = row.clone();
                    if let Some(obj) = out.as_object_mut() {
                        for key in ["template_id", "connection_id"] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), id_shape(value));
                            }
                        }
                        for key in ["created_at", "updated_at"] {
                            if let Some(value) = obj.get(key) {
                                obj.insert(key.to_string(), ts_shape(value));
                            }
                        }
                    }
                    out
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "data": rows,
        "next_cursor": cursor_shape(&body["next_cursor"]),
    })
}

fn project_channels(status: u16, body: &Value) -> Value {
    json!({"status": status, "body": body})
}

fn project_channel_providers(status: u16, body: &Value) -> Value {
    json!({"status": status, "body": body})
}

fn project_connectors_catalog(status: u16, body: &Value) -> Value {
    let data = body["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|m| {
                    let capabilities = m["capabilities"]
                        .as_array()
                        .map(|caps| {
                            caps.iter()
                                .map(|c| json!({"kind": c["kind"], "label": c["label"]}))
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let fields = |key: &str| {
                        m[key]
                            .as_array()
                            .map(|fields| {
                                fields
                                    .iter()
                                    .map(|f| {
                                        json!({
                                            "key": f["key"],
                                            "secret": f["secret"],
                                            "required": f["required"],
                                        })
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default()
                    };
                    json!({
                        "id": m["id"],
                        "name": m["name"],
                        "provider_label": m["provider_label"],
                        "category": m["category"],
                        "supports_oauth": m["supports_oauth"],
                        "oauth_configured": m["oauth_configured"],
                        "capabilities": capabilities,
                        "auth_fields": fields("auth_fields"),
                        "config_fields": fields("config_fields"),
                        "keywords": m["keywords"],
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({"status": status, "data": data, "env": body["env"]})
}

fn project_imports_presets(status: u16, body: &Value) -> Value {
    let presets = body["presets"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|entry| {
                    let yaml = entry["yaml"].as_str().unwrap_or("");
                    let mut out = entry.clone();
                    if let Some(obj) = out.as_object_mut() {
                        obj.remove("yaml");
                        obj.insert("yaml_bytes".to_string(), json!(yaml.len()));
                        obj.insert(
                            "yaml_sha256".to_string(),
                            json!(hex::encode(Sha256::digest(yaml.as_bytes()))),
                        );
                    }
                    out
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "presets": presets,
        "groups": body["groups"],
    })
}

fn project_privacy_erasure(status: u16, body: &Value) -> Value {
    let steps = body["steps"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|step| {
                    json!({
                        "step_name": step["step_name"],
                        "step_order": step["step_order"],
                        "status": step["status"],
                        "attempts": step["attempts"],
                        "result": step["result"],
                        "error": step["error"],
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({
        "status": status,
        "request_id_is_uuid": body["request_id"]
            .as_str()
            .is_some_and(|s| Uuid::parse_str(s).is_ok()),
        "user_id": body["user_id"],
        "related_user_ids": body["related_user_ids"],
        "request_status": body["status"],
        "reason": body["reason"],
        "requested_by_kind": body["requested_by"]
            .as_str()
            .and_then(|s| s.split(':').next()),
        "requested_at_present": body["requested_at"].is_string(),
        "started_at": ts_shape(&body["started_at"]),
        "key_destroyed_at": ts_shape(&body["key_destroyed_at"]),
        "completed_at": ts_shape(&body["completed_at"]),
        "canary_result": body["canary_result"],
        "audit_bundle": body["audit_bundle"],
        "error": body["error"],
        "updated_at_present": body["updated_at"].is_string(),
        "steps": steps,
    })
}

fn project_batch(status: u16, body: &Value) -> Value {
    let errors = body["errors"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|e| {
                    json!({
                        "index": e["index"],
                        "messageId": e["messageId"],
                        "field": e["field"],
                        "code": e["code"],
                        "message": e["message"],
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let results = body.get("results").map(|rows| {
        rows.as_array()
            .map(|rows| {
                rows.iter()
                    .map(|r| {
                        json!({
                            "index": r["index"],
                            "messageId": r["messageId"],
                            "status": r["status"],
                            "code": r["code"],
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    });
    json!({
        "status": status,
        "has_request_id": body["request_id"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "received": body["received"],
        "accepted": body["accepted"],
        "duplicates": body["duplicates"],
        "rejected": body["rejected"],
        "errors": errors,
        "has_receipt_version": body.get("receipt_version").is_some(),
        "receipt_version": body.get("receipt_version").cloned().unwrap_or(Value::Null),
        "has_results": body.get("results").is_some(),
        "results": results,
    })
}

async fn capture(
    client: &reqwest::Client,
    origin: &str,
    read_key: &str,
    erase_key: &str,
    ingest_key: &str,
    segment_id: Uuid,
) -> TestResult<BTreeMap<String, Value>> {
    let mut out = BTreeMap::new();
    let url = |path: &str| format!("{origin}{path}");

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/usage"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert("api.http.usage".to_string(), project_usage(status, &body));

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/limits"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert("api.http.limits".to_string(), project_limits(status, &body));

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/analytics/event-volume?hours=3"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.analytics_event_volume".to_string(),
        project_analytics(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/segments"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.segments_list".to_string(),
        project_segments(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url(&format!("/v1/segments/{segment_id}/members")),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.segment_members_static".to_string(),
        project_segment_members(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/journeys"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.journeys_list".to_string(),
        project_journeys(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/templates"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.templates_list".to_string(),
        project_templates(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/channels"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.channels_summary".to_string(),
        project_channels(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/channels/email/providers"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.channel_providers".to_string(),
        project_channel_providers(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/connectors/catalog"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.connectors_catalog".to_string(),
        project_connectors_catalog(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/imports/presets"),
        Some(read_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.imports_presets".to_string(),
        project_imports_presets(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/usage"),
        None,
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.missing_credentials".to_string(),
        project_auth(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::GET,
        url("/v1/usage"),
        Some(ingest_key),
        None,
        &[],
    )
    .await?;
    out.insert(
        "api.http.insufficient_scope".to_string(),
        project_auth(status, &body),
    );

    let (status, body) = request(
        client,
        reqwest::Method::POST,
        url("/v1/privacy/erasure"),
        Some(erase_key),
        Some(json!({"user_id": "usr_http_target"})),
        &[],
    )
    .await?;
    out.insert(
        "api.http.privacy_erasure".to_string(),
        project_privacy_erasure(status, &body),
    );

    let v2_items = json!([
        {
            "type": "identify",
            "userId": "usr_http_batch",
            "messageId": "http-batch-1",
            "traits": {"plan": "pro"}
        },
        {
            "type": "track",
            "userId": "usr_http_batch",
            "event": "http_parity_batch",
            "messageId": "http-batch-2",
            "properties": {"n": 1}
        },
        {
            "type": "track",
            "event": "http_parity_batch",
            "messageId": "http-batch-3",
            "properties": {"n": 2}
        }
    ]);
    let (status, body) = request(
        client,
        reqwest::Method::POST,
        url("/v1/batch"),
        Some(ingest_key),
        Some(json!({"batch": v2_items})),
        &[("x-openengage-receipt-version", "2")],
    )
    .await?;
    out.insert(
        "api.http.batch_receipt_v2".to_string(),
        project_batch(status, &body),
    );

    let v1_items = json!([{
        "type": "track",
        "userId": "usr_http_batch",
        "event": "http_parity_v1",
        "messageId": "http-v1-1",
        "properties": {"n": 3}
    }]);
    let (status, body) = request(
        client,
        reqwest::Method::POST,
        url("/v1/batch"),
        Some(ingest_key),
        Some(json!({"batch": v1_items})),
        &[],
    )
    .await?;
    out.insert(
        "api.http.batch_v1_fallback".to_string(),
        project_batch(status, &body),
    );

    Ok(out)
}

#[tokio::test]
async fn api_http_corpus_cases_execute_against_real_server() -> TestResult {
    let db = TestDb::empty().await?;
    let result: TestResult = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let origin = format!("http://127.0.0.1:{port}");
        ensure!(
            server_command(&db, &origin)
                .args(["migrate", "--force"])
                .status()
                .await?
                .success(),
            "migration failed"
        );
        let segment_id = seed(&db).await?;
        let owner = accounts::create_user(
            &db.pool,
            "owner@example.invalid",
            None,
            "local-only-fixture",
            "owner",
        )
        .await?;
        let read_key = accounts::create_api_key(
            &db.pool,
            "parity-read",
            &["read".into()],
            owner,
            None,
        )
        .await?;
        let erase_key = accounts::create_api_key(
            &db.pool,
            "parity-erase",
            &["privacy:erase".into()],
            owner,
            None,
        )
        .await?;
        let ingest_key = accounts::create_api_key(
            &db.pool,
            "parity-ingest",
            &["ingest:write".into()],
            owner,
            None,
        )
        .await?;

        let mut server = spawn_server(&db).await?;
        let outcome: TestResult = async {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?;
            let mut captured = capture(
                &client,
                &server.base_url,
                &read_key.raw_key,
                &erase_key.raw_key,
                &ingest_key.raw_key,
                segment_id,
            )
            .await?;
            // Insert the destination after the other captures so existing
            // channel-summary goldens stay on their original seeded state.
            seed_destination(&db).await?;
            let (status, body) = request(
                &client,
                reqwest::Method::GET,
                format!("{}/v1/destinations", server.base_url),
                Some(&read_key.raw_key),
                None,
                &[],
            )
            .await?;
            captured.insert(
                "api.http.destinations_list".to_string(),
                project_destinations(status, &body),
            );

            let dump_dir = std::env::var_os("OPENENGAGE_PARITY_DUMP_DIR");
            let all_cases: Vec<ParityCase> = if dump_dir.is_some() {
                let raw: open_engage_testkit::parity::ParityCorpus =
                    serde_json::from_str(open_engage_testkit::parity::FROZEN_CORPUS_JSON)?;
                raw.cases
            } else {
                frozen_corpus().cases
            };
            let cases: Vec<ParityCase> = all_cases
                .into_iter()
                .filter(|c| c.input.get("kind").and_then(Value::as_str) == Some("api.http"))
                .collect();
            let case_ids: BTreeSet<String> = cases.iter().map(|c| c.id.clone()).collect();
            let captured_ids: BTreeSet<String> = captured.keys().cloned().collect();
            ensure!(
                case_ids == captured_ids,
                "api.http corpus and captured responses differ\ncorpus: {case_ids:?}\ncaptured: {captured_ids:?}"
            );
            for case in &cases {
                let scenario = case
                    .input
                    .get("scenario")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("{} missing scenario", case.id))?;
                ensure!(
                    case.id == format!("api.http.{scenario}"),
                    "{} scenario/id mismatch: {scenario}",
                    case.id
                );
            }

            if let Some(dir) = std::env::var_os("OPENENGAGE_PARITY_DUMP_DIR") {
                let dir = std::path::PathBuf::from(dir);
                std::fs::create_dir_all(&dir)?;
                std::fs::write(
                    dir.join("api.json"),
                    serde_json::to_vec_pretty(&captured)?,
                )?;
                return Ok(());
            }

            let report = DifferentialOracle::new(&cases).compare(
                |c: &ParityCase| Ok(c.expected.clone()),
                |case: &ParityCase| {
                    captured
                        .get(&case.id)
                        .cloned()
                        .ok_or_else(|| format!("no captured HTTP response for {}", case.id))
                },
            );
            report.assert_ok();
            ensure!(report.compared == cases.len());
            ensure!(report.passed == cases.len());
            Ok(())
        }
        .await;
        server.stop().await;
        outcome
    }
    .await;
    match (result, db.teardown().await) {
        (Ok(()), Ok(())) => Ok(()),
        (Ok(()), Err(cleanup)) => Err(cleanup.into()),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(anyhow::anyhow!("{error}; teardown also failed: {cleanup}"))
        }
    }
}

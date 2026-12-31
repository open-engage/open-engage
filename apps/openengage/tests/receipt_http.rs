//! B01 negotiated batch receipts over real app HTTP (PG18 via TestDb):
//! v1 fallback, v2 per-index results, replay duplicates, identity warning,
//! multi-error schema rejection, fast-path acceptance, and a real
//! multi-chunk (250-row chunks) partial batch with retry.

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

async fn post_batch(
    client: &reqwest::Client,
    origin: &str,
    key: &str,
    items: &[Value],
    receipt_version: Option<&str>,
) -> TestResult<(u16, Value)> {
    let mut req = client
        .post(format!("{origin}/v1/batch"))
        .bearer_auth(key)
        .json(&json!({ "batch": items }));
    if let Some(v) = receipt_version {
        req = req.header("x-openengage-receipt-version", v);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let body: Value = resp
        .json()
        .await
        .map_err(|e| anyhow::anyhow!("batch response not JSON (status {status}): {e}"))?;
    Ok((status, body))
}

/// Fetch v2 results and assert the frozen invariants against the original
/// items (never inferred from totals alone).
fn results_of<'a>(body: &'a Value, items: &[Value]) -> TestResult<&'a Vec<Value>> {
    anyhow::ensure!(
        body.get("receipt_version") == Some(&json!(2)),
        "expected numeric receipt_version 2, got {body}"
    );
    let results = body["results"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("results missing/not array: {body}"))?;
    anyhow::ensure!(
        results.len() == items.len() && body["received"].as_u64() == Some(items.len() as u64),
        "results/received must cover every item exactly once: {body}"
    );
    let (mut accepted, mut duplicates, mut rejected) = (0u64, 0u64, 0u64);
    for (i, r) in results.iter().enumerate() {
        anyhow::ensure!(
            r["index"].as_u64() == Some(i as u64),
            "result {i} index: {r}"
        );
        let want_mid = items[i].get("messageId").and_then(Value::as_str);
        match want_mid {
            Some(mid) => anyhow::ensure!(r["messageId"] == json!(mid), "result {i} messageId: {r}"),
            None => anyhow::ensure!(
                r["messageId"].is_null(),
                "result {i} messageId must be null: {r}"
            ),
        }
        match r["status"].as_str() {
            Some("accepted") => accepted += 1,
            Some("duplicate") => duplicates += 1,
            Some("rejected") => rejected += 1,
            other => anyhow::bail!("result {i} bad status {other:?}: {r}"),
        }
    }
    anyhow::ensure!(
        (accepted, duplicates, rejected)
            == (
                body["accepted"].as_u64().unwrap_or(u64::MAX),
                body["duplicates"].as_u64().unwrap_or(u64::MAX),
                body["rejected"].as_u64().unwrap_or(u64::MAX),
            ),
        "counts must match per-index statuses: {body}"
    );
    anyhow::ensure!(
        accepted + duplicates + rejected == items.len() as u64,
        "counts must sum to received: {body}"
    );
    Ok(results)
}

fn assert_v1_only(body: &Value) -> TestResult<()> {
    anyhow::ensure!(
        body.get("receipt_version").is_none() && body.get("results").is_none(),
        "v1 response must not carry receipt_version/results: {body}"
    );
    Ok(())
}

#[tokio::test]
async fn batch_receipt_v2_negotiation_partial_replay_and_multichunk() -> TestResult<()> {
    let db = TestDb::empty().await?;
    let result: anyhow::Result<()> = async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let origin = format!("http://127.0.0.1:{port}");
        anyhow::ensure!(
            command(&db, &origin).args(["migrate", "--force"]).status().await?.success(),
            "migration failed"
        );
        let owner = accounts::create_user(&db.pool, "owner@example.invalid", None, "local-only-fixture", "owner").await?;
        let key = accounts::create_api_key(&db.pool, "ingest", &["ingest:write".into()], owner, None).await?;
        let mut server = command(&db, &origin)
            .args(["serve", "--host=127.0.0.1", &format!("--port={port}")])
            .spawn()?;
        let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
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

        // --- A: v1 unchanged, then negotiated replay of the same batch.
        let items_a = vec![
            json!({"type":"identify","userId":"u_rct","messageId":"m-r1","traits":{"country":"TR"}}),
            json!({"type":"track","userId":"u_rct","event":"cart_item_added","messageId":"m-r2","properties":{"sku":"S"}}),
            json!({"type":"track","event":"cart_item_added","messageId":"m-r3","properties":{"sku":"S"}}),
        ];
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_a, None).await?;
        anyhow::ensure!(status == 202, "v1 batch status {status}: {body}");
        assert_v1_only(&body)?;
        anyhow::ensure!(
            body["received"] == 3 && body["accepted"] == 2 && body["duplicates"] == 0 && body["rejected"] == 1
                && body["errors"].as_array().is_some_and(|e| e.len() == 1 && e[0]["index"] == 2 && e[0]["code"] == "missing_identity" && e[0]["messageId"] == "m-r3"),
            "v1 partial shape: {body}"
        );

        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_a, Some("2")).await?;
        anyhow::ensure!(status == 202, "v2 replay status {status}: {body}");
        let results = results_of(&body, &items_a)?;
        anyhow::ensure!(
            body["accepted"] == 0 && body["duplicates"] == 2 && body["rejected"] == 1
                && results[0]["status"] == "duplicate" && results[0]["code"] == "duplicate_event"
                && results[1]["status"] == "duplicate" && results[1]["code"] == "duplicate_event"
                && results[2]["status"] == "rejected" && results[2]["code"] == "missing_identity"
                && body["errors"].as_array().is_some_and(|e| e.len() == 3),
            "v2 replay must name duplicate indices, not infer them: {body}"
        );

        // Unknown version is not negotiated: v1 shape only.
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_a, Some("9")).await?;
        anyhow::ensure!(status == 202, "unknown-version status {status}: {body}");
        assert_v1_only(&body)?;
        anyhow::ensure!(body["duplicates"] == 2 && body["rejected"] == 1, "unknown-version counts: {body}");

        // --- A2: envelope-invalid items. v1 keeps the whole-batch 400 and
        // commits nothing; negotiated v2 rejects them per index instead.
        let items_env = vec![
            json!({"type":"identify","userId":"u_env","messageId":"m-env1","traits":{"country":"TR"}}),
            json!({"type":"bogus","userId":"u_env","messageId":"m-env2"}),
            json!("not-an-object"),
            json!({"type":"track","userId":"u_env","event":"cart_item_added","messageId":123,"properties":{"sku":"S"}}),
            json!({"type":"track","userId":"u_env","event":"cart_item_added","messageId":"m-env3","properties":{"sku":"S"}}),
        ];
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_env, None).await?;
        anyhow::ensure!(
            status == 400 && body["code"] == "invalid_payload",
            "v1 envelope-invalid batch must stay whole-batch 400: {status} {body}"
        );
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_env, Some("2")).await?;
        let results = results_of(&body, &items_env)?;
        anyhow::ensure!(
            status == 202 && body["received"] == 5 && body["accepted"] == 2 && body["rejected"] == 3 && body["duplicates"] == 0
                && results[0]["status"] == "accepted"
                && results[1]["status"] == "rejected" && results[1]["code"] == "invalid_payload" && results[1]["messageId"] == "m-env2"
                && results[2]["status"] == "rejected" && results[2]["code"] == "invalid_payload" && results[2]["messageId"].is_null()
                && results[3]["status"] == "rejected" && results[3]["code"] == "invalid_payload" && results[3]["messageId"].is_null()
                && results[4]["status"] == "accepted" && results[4]["messageId"] == "m-env3",
            "v2 envelope-invalid items rejected per index: {status} {body}"
        );

        // --- B: identity_quarantined is accepted with a warning code.
        let seed = vec![
            json!({"type":"identify","userId":"u_warn_a","messageId":"m-w1","traits":{"email":"warn-shared@example.org"}}),
            json!({"type":"identify","userId":"u_warn_b","messageId":"m-w2","traits":{"country":"TR"}}),
        ];
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &seed, Some("2")).await?;
        anyhow::ensure!(status == 202 && body["accepted"] == 2, "warn seed: {status} {body}");
        let warn = vec![json!({"type":"identify","userId":"u_warn_b","messageId":"m-w3","traits":{"email":"warn-shared@example.org"}})];
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &warn, Some("2")).await?;
        let results = results_of(&body, &warn)?;
        anyhow::ensure!(
            status == 202 && body["accepted"] == 1 && body["rejected"] == 0 && body["duplicates"] == 0
                && results[0]["status"] == "accepted" && results[0]["code"] == "identity_quarantined"
                && body["errors"].as_array().is_some_and(|e| e.len() == 1 && e[0]["code"] == "identity_quarantined" && e[0]["index"] == 0),
            "identity_quarantined must be accepted+warning: {status} {body}"
        );

        // --- C: one rejected item may carry multiple field errors.
        sqlx::query(
            "INSERT INTO events.event_schemas (event_type, version, json_schema, mode, status) \
             VALUES ('order_completed', 1, $1, 'strict', 'active')",
        )
        .bind(json!({
            "type": "object",
            "required": ["order_id", "total"],
            "properties": {"order_id": {"type": "string"}, "total": {"type": "number"}}
        }))
        .execute(&db.pool)
        .await?;
        let items_c = vec![
            json!({"type":"track","userId":"u_sch_r","event":"order_completed","messageId":"m-s1","properties":{"order_id":42,"total":"x"}}),
            json!({"type":"track","userId":"u_sch_r","event":"order_completed","messageId":"m-s2","properties":{"order_id":"o_1","total":3}}),
            json!({"type":"track","userId":"u_sch_r","event":"order_completed","properties":{"order_id":"o_2","total":4}}),
        ];
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_c, Some("2")).await?;
        let results = results_of(&body, &items_c)?;
        let errs0 = body["errors"].as_array().map(|e| e.iter().filter(|x| x["index"] == 0).count()).unwrap_or(0);
        anyhow::ensure!(
            status == 202 && body["received"] == 3 && body["accepted"] == 2 && body["rejected"] == 1 && body["duplicates"] == 0
                && results[0]["status"] == "rejected" && results[0]["code"] == "schema_violation"
                && results[1]["status"] == "accepted" && results[1]["code"].is_null()
                && results[2]["status"] == "accepted" && results[2]["messageId"].is_null()
                && errs0 >= 2,
            "multi-error schema item rejected once with >=2 errors: {status} {body}"
        );
        // Corrected resubmission of the rejected ID is a first acceptance.
        let corrected = vec![json!({"type":"track","userId":"u_sch_r","event":"order_completed","messageId":"m-s1","properties":{"order_id":"o_1","total":9}})];
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &corrected, Some("2")).await?;
        let results = results_of(&body, &corrected)?;
        anyhow::ensure!(
            status == 202 && body["accepted"] == 1 && results[0]["status"] == "accepted",
            "schema rejection must not consume dedupe: {status} {body}"
        );

        // --- D: fast-path eligible chunk (existing external profile only).
        sqlx::query("INSERT INTO identity.profiles (user_id, attributes) VALUES ('usr_rct_fast', '{}'::jsonb)")
            .execute(&db.pool).await?;
        sqlx::query(
            "INSERT INTO identity.identifiers (identifier_type, value, user_id) \
             VALUES ('external_id', 'ext_rct_fast', 'usr_rct_fast')",
        )
        .execute(&db.pool).await?;
        let items_d: Vec<Value> = (1..=3)
            .map(|i| json!({"type":"track","userId":"ext_rct_fast","event":"cart_item_added","messageId":format!("m-f{i}"),"properties":{"sku":"S"}}))
            .collect();
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_d, Some("2")).await?;
        let results = results_of(&body, &items_d)?;
        anyhow::ensure!(
            status == 202 && body["accepted"] == 3
                && results.iter().all(|r| r["status"] == "accepted" && r["code"].is_null()),
            "fast-path chunk all accepted per-index: {status} {body}"
        );
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_d, Some("2")).await?;
        let results = results_of(&body, &items_d)?;
        anyhow::ensure!(
            status == 202 && body["accepted"] == 0 && body["duplicates"] == 3
                && results.iter().all(|r| r["status"] == "duplicate" && r["code"] == "duplicate_event"),
            "fast-path replay duplicates per-index: {status} {body}"
        );

        // --- E: real multi-chunk partial (250-row chunks) + replay.
        // anonymousId forces the slow path; duplicates straddle the boundary.
        let mut items_mc: Vec<Value> = (0..259usize)
            .map(|i| {
                let (mid, sku_index) = match i {
                    249 => ("mc-0".to_string(), 0),
                    250 => ("mc-1".to_string(), 1),
                    _ => (format!("mc-{i}"), i),
                };
                json!({"type":"track","userId":"u_mc","anonymousId":"anon_mc","event":"cart_item_added","messageId":mid,"properties":{"sku":format!("S{sku_index}")}})
            })
            .collect();
        items_mc.push(json!({"type":"track","userId":"u_mc","anonymousId":"anon_mc","event":"order_completed","messageId":"mc-schema","properties":{"order_id":42,"total":"x"}}));
        items_mc.push(json!({"type":"track","event":"cart_item_added","messageId":"mc-badparse","properties":{"sku":"S"}}));
        anyhow::ensure!(items_mc.len() == 261, "mc fixture size");

        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_mc, Some("2")).await?;
        let results = results_of(&body, &items_mc)?;
        anyhow::ensure!(
            status == 202 && body["received"] == 261 && body["accepted"] == 257 && body["duplicates"] == 2 && body["rejected"] == 2
                && results[249]["status"] == "duplicate" && results[249]["messageId"] == "mc-0"
                && results[250]["status"] == "duplicate" && results[250]["messageId"] == "mc-1"
                && results[251]["status"] == "accepted"
                && results[259]["status"] == "rejected" && results[259]["code"] == "schema_violation"
                && results[260]["status"] == "rejected" && results[260]["code"] == "missing_identity",
            "multi-chunk partial at original indices: {status} {body}",
        );
        let mc_dedupe: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.ingest_dedupe WHERE message_id LIKE 'mc-%'",
        )
        .fetch_one(&db.pool).await?;
        anyhow::ensure!(mc_dedupe == 257, "committed mc dedupe rows: {mc_dedupe}");

        // Retry of the whole ambiguous batch: same IDs, no new effects.
        // Every cart item (0..=258, incl. the two intra-batch collisions)
        // is now a duplicate: 259, not the 257 first-send acceptances.
        let (status, body) = post_batch(&client, &origin, &key.raw_key, &items_mc, Some("2")).await?;
        let results = results_of(&body, &items_mc)?;
        anyhow::ensure!(
            status == 202 && body["accepted"] == 0 && body["duplicates"] == 259 && body["rejected"] == 2
                && results[0]["status"] == "duplicate"
                && results[258]["status"] == "duplicate"
                && results[259]["status"] == "rejected" && results[259]["code"] == "schema_violation"
                && results[260]["status"] == "rejected" && results[260]["code"] == "missing_identity",
            "multi-chunk replay: {status} {body}"
        );
        let mc_dedupe: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events.ingest_dedupe WHERE message_id LIKE 'mc-%'",
        )
        .fetch_one(&db.pool).await?;
        anyhow::ensure!(mc_dedupe == 257, "replay must not add dedupe rows: {mc_dedupe}");

        server.kill().await?;
        Ok(())
    }
    .await;
    db.teardown().await?;
    result
}

/// The shared wire fixture's `receipts_v2.partial` must satisfy the same
/// invariants the server emits; `invalid_index`/`invalid_id` are the
/// malformed ACKs SDKs must refuse to act on (never drop rows for them).
#[test]
fn wire_fixture_receipts_v2_shape_matches_server_invariants() -> TestResult<()> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/contracts/fixtures/wire.json");
    let wire: Value = serde_json::from_str(&std::fs::read_to_string(&path)?)?;
    let v2 = &wire["receipts_v2"];
    let ids: Vec<&str> = v2["message_ids"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("receipts_v2.message_ids must be a string array"))?
        .iter()
        .map(|v| {
            v.as_str()
                .ok_or_else(|| anyhow::anyhow!("message_ids must be strings"))
        })
        .collect::<TestResult<Vec<_>>>()?;

    let valid = |resp: &Value| -> bool {
        let Some(results) = resp["results"].as_array() else {
            return false;
        };
        resp["receipt_version"] == json!(2)
            && results.len() == resp["received"].as_u64().unwrap_or(0) as usize
            && results.iter().enumerate().all(|(i, r)| {
                r["index"].as_u64() == Some(i as u64)
                    && ids.get(i).is_some_and(|id| r["messageId"] == json!(id))
                    && matches!(
                        r["status"].as_str(),
                        Some("accepted" | "duplicate" | "rejected")
                    )
                    && (r["code"].is_null() || r["code"].is_string())
            })
            && ["accepted", "duplicates", "rejected"]
                .iter()
                .zip(["accepted", "duplicate", "rejected"])
                .all(|(total, status)| {
                    resp[total].as_u64()
                        == Some(results.iter().filter(|r| r["status"] == status).count() as u64)
                })
    };

    anyhow::ensure!(
        valid(&v2["partial"]),
        "receipts_v2.partial must be a valid v2 receipt"
    );
    anyhow::ensure!(
        v2["partial"]["results"][1]["status"] == "accepted"
            && v2["partial"]["results"][1]["code"] == "identity_quarantined",
        "fixture identity_quarantined must be accepted+warning"
    );
    anyhow::ensure!(
        !valid(&v2["invalid_index"]),
        "invalid_index fixture must fail v2 validation"
    );
    anyhow::ensure!(
        !valid(&v2["invalid_id"]),
        "invalid_id fixture must fail v2 validation"
    );
    Ok(())
}

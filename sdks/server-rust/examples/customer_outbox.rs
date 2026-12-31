//! Runnable PostgreSQL transactional-outbox relay example (A07).
//!
//! Apply `examples/outbox.sql` once, then invoke this example from a scheduler:
//!
//! ```sh
//! OPENENGAGE_DATABASE_URL=postgres://... \
//! OPENENGAGE_WRITE_KEY=oe_... \
//! OPENENGAGE_API_HOST=https://api.example.com \
//! cargo run --locked -p open-engage-sdk --example customer_outbox
//! ```
//!
//! Each run claims a short lease (`claim_outbox`, default 1 row / 30 s), sends
//! the frozen envelopes with SDK retries disabled (`max_retries(0)`) so worker
//! and SDK retries do not multiply, and settles every claimed row from the
//! typed per-item outcome:
//!
//! - accepted/duplicate -> `outbox_mark_sent`
//! - rejected (including terminal `id_conflict`) -> `outbox_mark_dead`
//! - ambiguous (network/timeout/5xx/malformed receipt/batch 409) ->
//!   `outbox_mark_ambiguous` with the same `message_id`
//! - unattempted (a later chunk was never sent) -> `outbox_mark_unattempted`
//!
//! Optional env: `OPENENGAGE_RELAY_LIMIT` (default 1),
//! `OPENENGAGE_RELAY_LEASE_SECONDS` (default 30),
//! `OPENENGAGE_RELAY_BACKOFF_SECONDS` (default 60), `OPENENGAGE_PSQL` (default
//! `psql`), or `DATABASE_URL` instead of `OPENENGAGE_DATABASE_URL`.
//!
//! This example shells out to `psql` only to stay dependency-free; a
//! production relay uses its existing database driver for the same function
//! calls. It logs only counts and safe problem codes, never envelope values.

use open_engage_sdk::{BatchItem, Client, ClientConfig, ReceiptItemStatus};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct ClaimedRow {
    outbox_id: i64,
    message_id: String,
    lease_id: String,
    envelope: Value,
}

fn env_value(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn env_i64(name: &str, default: i64) -> Result<i64, String> {
    let Some(raw) = env_value(name) else {
        return Ok(default);
    };
    let value = raw
        .trim()
        .parse::<i64>()
        .map_err(|e| format!("{name} must be an integer: {e}"))?;
    if value < 0 {
        return Err(format!("{name} must not be negative"));
    }
    Ok(value)
}

fn psql(bin: &str, database_url: &str, sql: &str) -> Result<String, String> {
    let mut child = Command::new(bin)
        .args([
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-At",
            database_url,
            "-f",
            "-",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn psql: {e}"))?;
    {
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| "psql stdin unavailable".to_string())?;
        stdin
            .write_all(sql.as_bytes())
            .map_err(|e| format!("write psql stdin: {e}"))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|e| format!("wait psql: {e}"))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
    }
}

fn sql_text(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn uuid_literal(value: &str) -> Result<String, String> {
    Uuid::parse_str(value)
        .map(|id| format!("'{id}'::uuid"))
        .map_err(|e| format!("invalid uuid in outbox row: {e}"))
}

/// Rebuild the SDK item from the frozen envelope without changing its
/// `messageId`, `timestamp`, or payload. The stored envelope's context
/// already contains the SDK `library` member added by `BatchItem` encoding.
fn track_item_from_envelope(envelope: &Value, message_id: &str) -> Result<BatchItem, String> {
    let obj = envelope
        .as_object()
        .ok_or_else(|| "envelope is not an object".to_string())?;
    let kind = obj.get("type").and_then(Value::as_str).unwrap_or_default();
    if kind != "track" {
        return Err(format!("unsupported outbox envelope type: {kind}"));
    }
    let stored_id = obj.get("messageId").and_then(Value::as_str);
    if stored_id != Some(message_id) {
        return Err("envelope messageId does not match the outbox row".to_string());
    }
    let user_id = obj
        .get("userId")
        .and_then(Value::as_str)
        .ok_or_else(|| "envelope missing userId".to_string())?;
    let event = obj
        .get("event")
        .and_then(Value::as_str)
        .ok_or_else(|| "envelope missing event".to_string())?;
    let timestamp = obj
        .get("timestamp")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| "envelope missing frozen timestamp".to_string())?;
    let properties = obj.get("properties").cloned().unwrap_or_else(|| json!({}));
    let mut item = BatchItem::track(user_id, event, properties)
        .with_message_id(message_id)
        .with_timestamp(timestamp);
    if let Some(anonymous_id) = obj.get("anonymousId").and_then(Value::as_str) {
        item = item.with_anonymous_id(anonymous_id);
    }
    if let Some(context) = obj.get("context").filter(|v| v.is_object()) {
        item = item.with_context(context.clone());
    }
    if let Some(integrations) = obj.get("integrations").filter(|v| v.is_object()) {
        item = item.with_integrations(integrations.clone());
    }
    Ok(item)
}

fn outcome_http_status(outcome: &open_engage_sdk::BatchOutcome) -> (String, String) {
    match &outcome.problem {
        Some(problem) => (
            if problem.code.is_empty() {
                "invalid_response".to_string()
            } else {
                problem.code.clone()
            },
            problem.status.to_string(),
        ),
        None => ("invalid_response".to_string(), "0".to_string()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let database_url = env_value("OPENENGAGE_DATABASE_URL")
        .or_else(|| env_value("DATABASE_URL"))
        .ok_or("set OPENENGAGE_DATABASE_URL (or DATABASE_URL)")?;
    let write_key = env_value("OPENENGAGE_WRITE_KEY").ok_or("set OPENENGAGE_WRITE_KEY")?;
    let api_host =
        env_value("OPENENGAGE_API_HOST").unwrap_or_else(|| "http://localhost:8080".to_string());
    let psql_bin = env_value("OPENENGAGE_PSQL").unwrap_or_else(|| "psql".to_string());
    let limit = env_i64("OPENENGAGE_RELAY_LIMIT", 1)?;
    let lease_seconds = env_i64("OPENENGAGE_RELAY_LEASE_SECONDS", 30)?.max(1);
    let backoff_seconds = env_i64("OPENENGAGE_RELAY_BACKOFF_SECONDS", 60)?.max(1);

    let claim_sql = format!(
        "SELECT coalesce(jsonb_agg(to_jsonb(c)), '[]'::jsonb) \
           FROM claim_outbox({limit}, {lease_seconds}) c;"
    );
    let claimed_raw = psql(&psql_bin, &database_url, &claim_sql)?;
    let claimed: Vec<ClaimedRow> = serde_json::from_str(&claimed_raw)
        .map_err(|e| format!("claim_outbox returned invalid JSON: {e}"))?;
    if claimed.is_empty() {
        println!("outbox relay: no claimable rows");
        return Ok(());
    }

    let mut items = Vec::with_capacity(claimed.len());
    for (index, row) in claimed.iter().enumerate() {
        match track_item_from_envelope(&row.envelope, &row.message_id) {
            Ok(item) => items.push(item),
            Err(reason) => {
                for (other_index, other) in claimed.iter().enumerate() {
                    let lease = uuid_literal(&other.lease_id)?;
                    let sql = if other_index == index {
                        format!(
                            "SELECT outbox_mark_dead({}, {}, 'invalid_envelope', NULL);",
                            other.outbox_id, lease
                        )
                    } else {
                        format!(
                            "SELECT outbox_mark_unattempted({}, {});",
                            other.outbox_id, lease
                        )
                    };
                    psql(&psql_bin, &database_url, &sql)?;
                }
                return Err(format!(
                    "outbox row {} has an invalid frozen envelope: {reason}",
                    row.outbox_id
                )
                .into());
            }
        }
    }

    // Caller-owned outbox is the durable retry loop; disable SDK retries so
    // worker and SDK retries do not multiply.
    let client = Client::new(
        ClientConfig::new(write_key)
            .with_api_host(&api_host)
            .with_max_retries(0),
    );
    let outcome = client.batch_with_outcomes(items).await;
    let (error_code, error_status) = outcome_http_status(&outcome);
    let dead_http_status = if error_status == "0" {
        "NULL".to_string()
    } else {
        error_status.clone()
    };

    let mut sent = 0usize;
    let mut dead = 0usize;
    let mut ambiguous = 0usize;
    let mut released = 0usize;

    for receipt in &outcome.confirmed {
        let row = claimed
            .get(receipt.index)
            .ok_or_else(|| format!("confirmed index {} out of range", receipt.index))?;
        if row.message_id != receipt.message_id {
            return Err(format!("confirmed messageId mismatch at index {}", receipt.index).into());
        }
        let lease = uuid_literal(&row.lease_id)?;
        let sent_status = match receipt.status {
            ReceiptItemStatus::Accepted => Some("accepted"),
            ReceiptItemStatus::Duplicate => Some("duplicate"),
            ReceiptItemStatus::Rejected => None,
        };
        if let Some(status) = sent_status {
            let sql = format!(
                "SELECT outbox_mark_sent({}, {}, {});",
                row.outbox_id,
                lease,
                sql_text(status)
            );
            psql(&psql_bin, &database_url, &sql)?;
            sent += 1;
        } else {
            let code = receipt.code.as_deref().unwrap_or("rejected");
            let sql = format!(
                "SELECT outbox_mark_dead({}, {}, {}, {});",
                row.outbox_id,
                lease,
                sql_text(code),
                dead_http_status
            );
            psql(&psql_bin, &database_url, &sql)?;
            dead += 1;
        }
    }

    for item in &outcome.ambiguous {
        let row = claimed
            .get(item.index)
            .ok_or_else(|| format!("ambiguous index {} out of range", item.index))?;
        if row.message_id != item.message_id {
            return Err(format!("ambiguous messageId mismatch at index {}", item.index).into());
        }
        let lease = uuid_literal(&row.lease_id)?;
        let sql = format!(
            "SELECT outbox_mark_ambiguous({}, {}, {}, {}, \
                    now() + make_interval(secs => {backoff_seconds}));",
            row.outbox_id,
            lease,
            sql_text(&error_code),
            error_status
        );
        psql(&psql_bin, &database_url, &sql)?;
        ambiguous += 1;
    }

    for item in &outcome.unattempted {
        let row = claimed
            .get(item.index)
            .ok_or_else(|| format!("unattempted index {} out of range", item.index))?;
        if row.message_id != item.message_id {
            return Err(format!("unattempted messageId mismatch at index {}", item.index).into());
        }
        let lease = uuid_literal(&row.lease_id)?;
        let sql = format!(
            "SELECT outbox_mark_unattempted({}, {});",
            row.outbox_id, lease
        );
        psql(&psql_bin, &database_url, &sql)?;
        released += 1;
    }

    println!(
        "outbox relay: claimed={} confirmed={} ambiguous={} unattempted={} sent={} dead={} pending={} released={}",
        claimed.len(),
        outcome.confirmed.len(),
        outcome.ambiguous.len(),
        outcome.unattempted.len(),
        sent,
        dead,
        ambiguous,
        released
    );
    if let Some(problem) = &outcome.problem {
        eprintln!(
            "outbox relay problem: code={} status={}",
            problem.code, problem.status
        );
    }
    Ok(())
}

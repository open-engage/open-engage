use chrono::{Duration, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;

use open_engage_contracts::Config;
use open_engage_storage::security as store;

use super::erasure::actor_type_of;
use super::*;

// ---------------------------------------------------------------------------
// DSAR export (04 §5.6; bundle keys exact per 01 §6.7)
// ---------------------------------------------------------------------------

pub fn export_info(job: &store::ExportJobRow) -> Value {
    let download_url = if job.status == "completed" {
        json!(format!("/v1/exports/{}", job.export_id))
    } else {
        Value::Null
    };
    json!({
        "export_id": job.export_id.to_string(),
        "kind": job.kind,
        "status": job.status,
        "params": job.params,
        "row_count": job.row_count,
        "file_bytes": job.file_bytes,
        "content_type": job.content_type,
        "download_url": download_url,
        "created_at": job.created_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at,
        "expires_at": job.expires_at,
        "error": job.error,
    })
}

pub async fn create_dsar_export(
    pool: &PgPool,
    caller: &str,
    user_id: &str,
    format: &str,
) -> Result<store::ExportJobRow> {
    if !matches!(format, "json" | "csv") {
        return Err(SecurityError::InvalidInput(
            "format must be json or csv".to_string(),
        ));
    }
    let status = store::profile_status(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    match status.as_deref() {
        Some("erased") => return Err(SecurityError::Erased),
        Some(_) => {}
        None => {
            if store::erasure_completed_exists(pool, user_id)
                .await
                .map_err(SecurityError::from)?
            {
                return Err(SecurityError::Erased);
            }
            return Err(SecurityError::NotFound("profile_not_found".to_string()));
        }
    }
    let content_type = if format == "csv" {
        "text/csv"
    } else {
        "application/json"
    };
    let params = json!({"user_id": user_id, "format": format});
    let mut tx = pool.begin().await.map_err(SecurityError::from)?;
    let export_id = store::insert_export_job(&mut tx, "dsar_access", &params, content_type, caller)
        .await
        .map_err(SecurityError::from)?;
    tx.commit().await.map_err(SecurityError::from)?;
    store::get_export_job(pool, export_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::Storage("export job vanished".to_string()))
}

fn row_id(row: &Value, keys: &[&str]) -> String {
    for k in keys {
        if let Some(v) = row.get(*k) {
            return match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => continue,
            };
        }
    }
    String::new()
}

fn row_timestamp(row: &Value) -> String {
    for k in [
        "occurred_at",
        "created_at",
        "started_at",
        "requested_at",
        "recorded_at",
        "matched_at",
        "received_at",
    ] {
        if let Some(Value::String(s)) = row.get(k) {
            return s.clone();
        }
    }
    String::new()
}

/// CSV formula-injection escape (04 §6.8): prefix `'` when a cell starts
/// with `= + - @`, tab, CR, LF, or full-width variants. Leading whitespace
/// is stripped first so padded formulas cannot slip through.
pub fn escape_csv_cell(cell: &str) -> String {
    let original_first = cell.chars().next();
    let trimmed = cell.trim_start();
    let first = trimmed.chars().next();
    let dangerous = matches!(
        first,
        Some('=')
            | Some('+')
            | Some('-')
            | Some('@')
            | Some('\t')
            | Some('\r')
            | Some('\n')
            | Some('\u{FF1D}')
            | Some('\u{FF0B}')
            | Some('\u{FF0D}')
            | Some('\u{FF20}')
    );
    let original_dangerous = matches!(original_first, Some('\t') | Some('\r') | Some('\n'));
    if original_dangerous {
        format!("'{cell}")
    } else if dangerous {
        format!("'{trimmed}")
    } else {
        trimmed.to_string()
    }
}

fn dsar_to_csv(bundle: &Value) -> Result<Vec<u8>> {
    let mut wtr = csv::Writer::from_writer(Vec::new());
    wtr.write_record(["section", "id", "timestamp", "payload_json"])
        .map_err(|e| SecurityError::Storage(e.to_string()))?;
    let sections: [(&str, &[&str]); 9] = [
        ("profile", &["user_id"]),
        ("identifiers", &["identifier_type", "value"]),
        ("events", &["event_id"]),
        ("consents", &["consent_id"]),
        ("sends", &["message_id"]),
        ("erasure_requests", &["request_id"]),
        ("suppressions", &["channel"]),
        ("segment_memberships", &["segment_id"]),
        ("journey_runs", &["run_id"]),
    ];
    for (section, id_keys) in sections {
        match bundle.get(section) {
            Some(Value::Array(rows)) => {
                for row in rows {
                    wtr.write_record([
                        escape_csv_cell(section),
                        escape_csv_cell(&row_id(row, id_keys)),
                        escape_csv_cell(&row_timestamp(row)),
                        escape_csv_cell(&row.to_string()),
                    ])
                    .map_err(|e| SecurityError::Storage(e.to_string()))?;
                }
            }
            Some(single) => {
                wtr.write_record([
                    escape_csv_cell(section),
                    escape_csv_cell(&row_id(single, id_keys)),
                    escape_csv_cell(&row_timestamp(single)),
                    escape_csv_cell(&single.to_string()),
                ])
                .map_err(|e| SecurityError::Storage(e.to_string()))?;
            }
            None => {}
        }
    }
    let bytes = wtr
        .into_inner()
        .map_err(|e| SecurityError::Storage(e.to_string()))?;
    Ok(bytes)
}

async fn build_dsar_bundle(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    user_id: &str,
) -> Result<Value> {
    let profile = store::dsar_profile(pool, user_id)
        .await
        .map_err(SecurityError::from)?
        .ok_or_else(|| SecurityError::NotFound("profile_not_found".to_string()))?;
    let pii = decrypt_pii(pool, kdl, cfg, user_id)
        .await
        .unwrap_or(Value::Object(serde_json::Map::new()));
    let mut profile_out = profile;
    if let (Value::Object(base), Value::Object(extra)) = (&mut profile_out, &pii) {
        for (k, v) in extra {
            base.insert(k.clone(), v.clone());
        }
    }
    let mut identifiers = store::dsar_identifiers(pool, user_id)
        .await
        .map_err(SecurityError::from)?;
    for ident in &mut identifiers {
        if let Value::Object(m) = ident {
            let kind = m
                .get("identifier_type")
                .and_then(Value::as_str)
                .unwrap_or("");
            if kind == "email" || kind == "phone" {
                if let Some(decrypted) = pii.get(kind).and_then(Value::as_str) {
                    m.insert("value".to_string(), json!(decrypted));
                }
            }
        }
    }
    let hashes = store::recipient_hashes(pool, user_id)
        .await
        .map_err(SecurityError::from)?
        .iter()
        .map(|(_, d)| hex::encode(d))
        .collect::<Vec<_>>();
    Ok(json!({
        "exported_at": Utc::now(),
        "user_id": user_id,
        "profile": profile_out,
        "identifiers": identifiers,
        "events": store::dsar_events(pool, user_id).await.map_err(SecurityError::from)?,
        "consents": store::dsar_consents(pool, user_id).await.map_err(SecurityError::from)?,
        "sends": store::dsar_sends(pool, user_id).await.map_err(SecurityError::from)?,
        "erasure_requests": store::dsar_erasure_requests(pool, user_id).await.map_err(SecurityError::from)?,
        "suppressions": store::dsar_suppressions(pool, &hashes).await.map_err(SecurityError::from)?,
        "segment_memberships": store::dsar_segment_memberships(pool, user_id).await.map_err(SecurityError::from)?,
        "journey_runs": store::dsar_journey_runs(pool, user_id).await.map_err(SecurityError::from)?,
    }))
}

fn bundle_row_count(bundle: &Value) -> i64 {
    let mut n: i64 = 0;
    for key in [
        "identifiers",
        "events",
        "consents",
        "sends",
        "erasure_requests",
        "suppressions",
        "segment_memberships",
        "journey_runs",
    ] {
        if let Some(Value::Array(rows)) = bundle.get(key) {
            n += rows.len() as i64;
        }
    }
    n
}

pub(super) async fn generate_dsar_export(
    pool: &PgPool,
    kdl: &PgPool,
    cfg: &Config,
    job: &store::ExportJobRow,
) -> Result<()> {
    let user_id = job
        .params
        .get("user_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let format = job
        .params
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or("json")
        .to_string();
    {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::mark_export_running(&mut tx, job.export_id)
            .await
            .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
    }
    let result = async {
        let bundle = build_dsar_bundle(pool, kdl, cfg, &user_id).await?;
        let row_count = bundle_row_count(&bundle);
        let (bytes, ext) = if format == "csv" {
            (dsar_to_csv(&bundle)?, "csv")
        } else {
            (
                serde_json::to_vec_pretty(&bundle)
                    .map_err(|e| SecurityError::Storage(e.to_string()))?,
                "json",
            )
        };
        let dir = cfg.export_dir.clone();
        std::fs::create_dir_all(&dir).map_err(|e| SecurityError::Storage(e.to_string()))?;
        let file_path = format!("{}.{}", job.export_id, ext);
        let full = format!("{}/{}", dir.trim_end_matches('/'), file_path);
        std::fs::write(&full, &bytes).map_err(|e| SecurityError::Storage(e.to_string()))?;
        let expires_at = Utc::now() + Duration::days(7);
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        store::complete_export_job(
            &mut tx,
            job.export_id,
            &file_path,
            bytes.len() as i64,
            row_count,
            expires_at,
        )
        .await
        .map_err(SecurityError::from)?;
        store::append_audit(
            &mut tx,
            &store::NewAudit {
                event_type: "privacy.dsar.exported".to_string(),
                actor_type: actor_type_of(job.created_by.as_deref().unwrap_or("system")),
                actor_id: job.created_by.clone(),
                subject_type: Some("profile".to_string()),
                subject_id: Some(user_id.clone()),
                payload: json!({
                    "export_id": job.export_id.to_string(),
                    "format": format,
                    "row_count": row_count,
                }),
            },
        )
        .await
        .map_err(SecurityError::from)?;
        tx.commit().await.map_err(SecurityError::from)?;
        Ok::<(), SecurityError>(())
    }
    .await;
    if let Err(e) = result {
        let mut tx = pool.begin().await.map_err(SecurityError::from)?;
        let _ = store::fail_export_job(&mut tx, job.export_id, &e.to_string()).await;
        let _ = tx.commit().await;
        return Err(e);
    }
    Ok(())
}

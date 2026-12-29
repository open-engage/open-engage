use chrono::Utc;
use serde_json::{Map, Value};
use sqlx::{Acquire, PgPool};
use std::collections::HashSet;
use uuid::Uuid;

use open_engage_storage::imports as db;
use open_engage_storage::imports::{CounterDelta, ImportFile, ImportJob};

use super::checkpoint::{
    bump_error, effective_on_error, stored_pairs, BatchItem, FlushOutcome, Prepared, RunState,
};
use super::*;
use crate::identity::{self, IdentifierInput};

#[allow(clippy::too_many_arguments)]
pub(super) async fn flush_batch(
    pool: &PgPool,
    runtime: &ImportRuntime,
    claimed: &db::ClaimedJob,
    job: &ImportJob,
    mapping: &Mapping,
    ctx: &IdentityCtx<'_>,
    redactor: &Redactor,
    headers: &[String],
    file: &ImportFile,
    items: Vec<BatchItem>,
    new_offset: u64,
    file_done: bool,
    prev_offset: u64,
    state: &mut RunState,
) -> Result<FlushOutcome, ImportError> {
    let dry = job.dry_run;
    let mut delta = CounterDelta {
        bytes_processed: (new_offset as i64 - prev_offset as i64).max(0),
        ..Default::default()
    };
    let mut errors_delta: Map<String, Value> = Map::new();
    let mut new_samples: Vec<Value> = Vec::new();
    let sample_cap = mapping.sample_size();
    let mut conn = pool.acquire().await?;
    let mut tx = conn.begin().await?;
    // Remaining sample budget across batches (first N ok rows overall).
    let existing_samples = db::get_job_conn(&mut tx, job.import_id)
        .await
        .ok()
        .flatten()
        .and_then(|j| j.sample_rows.as_array().map(|a| a.len()))
        .unwrap_or(0);
    let sample_budget = sample_cap.saturating_sub(existing_samples);

    for item in &items {
        delta.rows_read += 1;
        // Helper closures can't borrow tx mutably across awaits easily; inline logic.
        match &item.prepared {
            Prepared::Err(e) => {
                let eff = effective_on_error(mapping, e);
                if eff == "fail" {
                    if dry {
                        state.dry_failed = true;
                        tx.rollback().await?;
                        return Ok(FlushOutcome::DryPassedFalse);
                    }
                    tx.rollback().await?;
                    let last = serde_json::json!({
                        "code": "import_row_error_fail",
                        "message": e.message,
                        "file_index": file.file_index,
                        "row_number": item.vars.row_number,
                        "byte_offset": item.vars.byte_offset,
                        "at": format_ts(Utc::now()),
                        "cause_code": e.code,
                    });
                    return Ok(FlushOutcome::FailJob(last));
                }
                delta.rows_errored += 1;
                if e.code == "import_profile_identity_conflict" {
                    delta.profiles_quarantined += 1;
                }
                bump_error(&mut errors_delta, &e.code);
                if eff == "quarantine" {
                    let raw = match &item.decoded {
                        Some(d) => redactor.redact(mapping, headers, d),
                        None => redactor.redact_lossy(
                            mapping,
                            headers,
                            item.raw_lossy.as_deref().unwrap_or(b""),
                        ),
                    };
                    let (raw_trunc, truncated) = truncate_utf8(&raw, mapping.truncate_bytes());
                    db::insert_error(
                        &mut tx,
                        &db::NewImportError {
                            import_id: job.import_id,
                            file_index: file.file_index,
                            file_name: file.file_name.clone(),
                            row_number: item.vars.row_number,
                            byte_offset: item.vars.byte_offset,
                            error_code: e.code.clone(),
                            message: e.message.clone(),
                            field: Some(e.field.clone()),
                            raw_row: Some(raw_trunc),
                            raw_row_truncated: truncated,
                            dry_run: dry,
                        },
                    )
                    .await?;
                }
            }
            Prepared::Ok(out) => {
                if dry {
                    match dry_row_outcome(&mut tx, runtime, out, &mut delta, state).await {
                        Ok(new_sample) => {
                            if let Some(s) = new_sample {
                                if new_samples.len() < sample_budget {
                                    new_samples.push(s);
                                }
                                delta.rows_ok += 1;
                            } else {
                                delta.rows_skipped += 1;
                            }
                        }
                        Err(dry_err) => {
                            // Convert classification errors into DLQ rows.
                            delta.rows_errored += 1;
                            if dry_err.code == "import_profile_identity_conflict" {
                                delta.profiles_quarantined += 1;
                            }
                            bump_error(&mut errors_delta, &dry_err.code);
                            let raw = match &item.decoded {
                                Some(d) => redactor.redact(mapping, headers, d),
                                None => String::new(),
                            };
                            let (raw_trunc, truncated) =
                                truncate_utf8(&raw, mapping.truncate_bytes());
                            db::insert_error(
                                &mut tx,
                                &db::NewImportError {
                                    import_id: job.import_id,
                                    file_index: file.file_index,
                                    file_name: file.file_name.clone(),
                                    row_number: item.vars.row_number,
                                    byte_offset: item.vars.byte_offset,
                                    error_code: dry_err.code.clone(),
                                    message: dry_err.message.clone(),
                                    field: Some(dry_err.field.clone()),
                                    raw_row: Some(raw_trunc),
                                    raw_row_truncated: truncated,
                                    dry_run: true,
                                },
                            )
                            .await?;
                        }
                    }
                    continue;
                }
                // Real run row.
                match apply_real_row(
                    &mut tx,
                    runtime,
                    ctx,
                    job,
                    out,
                    file,
                    item,
                    &mut delta,
                    &mut new_samples,
                    sample_budget,
                    &mut state.ensured_days,
                )
                .await
                {
                    Ok(()) => {}
                    Err(RowOutcomeError::RowErr(e)) => {
                        let eff = effective_on_error(mapping, &e);
                        if eff == "fail" {
                            tx.rollback().await?;
                            let last = serde_json::json!({
                                "code": "import_row_error_fail",
                                "message": e.message,
                                "file_index": file.file_index,
                                "row_number": item.vars.row_number,
                                "byte_offset": item.vars.byte_offset,
                                "at": format_ts(Utc::now()),
                                "cause_code": e.code,
                            });
                            return Ok(FlushOutcome::FailJob(last));
                        }
                        delta.rows_errored += 1;
                        if e.code == "import_profile_identity_conflict" {
                            delta.profiles_quarantined += 1;
                        }
                        bump_error(&mut errors_delta, &e.code);
                        if eff == "quarantine" {
                            let raw = match &item.decoded {
                                Some(d) => redactor.redact(mapping, headers, d),
                                None => redactor.redact_lossy(
                                    mapping,
                                    headers,
                                    item.raw_lossy.as_deref().unwrap_or(b""),
                                ),
                            };
                            let (raw_trunc, truncated) =
                                truncate_utf8(&raw, mapping.truncate_bytes());
                            db::insert_error(
                                &mut tx,
                                &db::NewImportError {
                                    import_id: job.import_id,
                                    file_index: file.file_index,
                                    file_name: file.file_name.clone(),
                                    row_number: item.vars.row_number,
                                    byte_offset: item.vars.byte_offset,
                                    error_code: e.code.clone(),
                                    message: e.message.clone(),
                                    field: Some(e.field.clone()),
                                    raw_row: Some(raw_trunc),
                                    raw_row_truncated: truncated,
                                    dry_run: false,
                                },
                            )
                            .await?;
                        }
                    }
                    Err(RowOutcomeError::Fatal(e)) => {
                        tx.rollback().await?;
                        return Err(e);
                    }
                }
            }
        }
    }

    let file_state = if file_done { "completed" } else { "running" };
    let file_row_number = items
        .last()
        .map(|i| i.vars.row_number)
        .unwrap_or(file.row_number);
    let applied = db::apply_batch_counters(
        &mut tx,
        job.import_id,
        file.file_index,
        new_offset as i64,
        file_row_number,
        file_state,
        &delta,
        &Value::Object(errors_delta),
        &Value::Array(new_samples),
    )
    .await?;
    if !applied {
        tx.rollback().await?;
        return Ok(FlushOutcome::Paused);
    }
    let renewed = db::renew_lease(&mut tx, claimed.job_id, claimed.lease_id).await?;
    if !renewed {
        tx.rollback().await?;
        return Ok(FlushOutcome::Paused);
    }
    tx.commit().await?;

    // Thresholds after committed batch (real + dry sampling semantics).
    let eh = mapping.dsl.error_handling.as_ref();
    let max_errors = eh.and_then(|e| e.max_errors).unwrap_or(10_000);
    let max_rate = eh.and_then(|e| e.max_error_rate).unwrap_or(0.05);
    let eff_max_rows = opts_max_rows(mapping, job);
    if let Some(fresh) = db::get_job(pool, job.import_id).await? {
        let rate_hit = max_rate > 0.0
            && fresh.rows_read > 0
            && (fresh.rows_errored as f64 / fresh.rows_read as f64) > max_rate;
        let count_hit = max_errors > 0 && fresh.rows_errored > max_errors as i64;
        let rows_hit = fresh.rows_read > eff_max_rows;
        if count_hit || rate_hit || rows_hit {
            if dry {
                state.dry_failed = true;
                return Ok(FlushOutcome::DryPassedFalse);
            }
            let last = serde_json::json!({
                "code": "import_error_threshold_exceeded",
                "message": "error threshold or max_rows exceeded",
            });
            return Ok(FlushOutcome::FailJob(last));
        }
    }
    Ok(FlushOutcome::Committed)
}

pub(super) fn opts_max_rows(mapping: &Mapping, job: &ImportJob) -> i64 {
    let dsl_cap = mapping.max_rows();
    match job.options.get("max_rows").and_then(|v| v.as_i64()) {
        Some(o) if o >= 1 => dsl_cap.min(o),
        _ => dsl_cap,
    }
}

enum RowOutcomeError {
    RowErr(RowErr),
    Fatal(ImportError),
}

#[allow(clippy::too_many_arguments)]
async fn apply_real_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    runtime: &ImportRuntime,
    ctx: &IdentityCtx<'_>,
    job: &ImportJob,
    out: &RowOutcome,
    file: &ImportFile,
    item: &BatchItem,
    delta: &mut CounterDelta,
    new_samples: &mut Vec<Value>,
    sample_cap: usize,
    ensured_days: &mut HashSet<String>,
) -> Result<(), RowOutcomeError> {
    let mut profile_written = false;
    let mut user_id: Option<String> = None;
    if !out.identifiers.is_empty() {
        let pairs = stored_pairs(&out.identifiers, runtime);
        let (kind, _owner) = db::resolve_readonly_diff(tx, &pairs, &out.attributes)
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
        if kind == "erased" {
            return Err(RowOutcomeError::RowErr(RowErr::new(
                "import_row_identifier_erased",
                "profile.identifiers",
                "identifier belongs to an erased profile",
            )));
        }
        let inputs: Vec<IdentifierInput> = out
            .identifiers
            .iter()
            .map(|i| IdentifierInput {
                kind: i.kind,
                value: i.raw.clone(),
            })
            .collect();
        let attrs: Map<String, Value> = out.attributes.clone();
        let vault: Map<String, Value> = out.pii_attributes.clone();
        let resolution = identity::resolve(tx, ctx.keys, &inputs, Some(&attrs), &vault, "system")
            .await
            .map_err(|e| match e {
                identity::IdentityError::Blocked => RowOutcomeError::RowErr(RowErr::new(
                    "identifier_blocked",
                    "profile.identifiers",
                    "identifier value is blocked",
                )),
                identity::IdentityError::Invalid(_) => RowOutcomeError::RowErr(RowErr::new(
                    "import_row_invalid_identifier",
                    "profile.identifiers",
                    "identifier failed normalization or validation",
                )),
                identity::IdentityError::UserErased => RowOutcomeError::RowErr(RowErr::new(
                    "import_row_identifier_erased",
                    "profile.identifiers",
                    "identifier belongs to an erased profile",
                )),
                other => RowOutcomeError::Fatal(ImportError::new(
                    500,
                    "internal_error",
                    &other.to_string(),
                )),
            })?;
        if resolution.quarantined {
            return Err(RowOutcomeError::RowErr(RowErr::new(
                "import_profile_identity_conflict",
                "profile.identifiers",
                "identifiers resolve to different existing profiles",
            )));
        }
        match kind.as_str() {
            "created" => delta.profiles_created += 1,
            "merged" | "conflict" => delta.profiles_merged += 1,
            "unchanged" => {}
            _ => delta.profiles_matched += 1,
        }
        profile_written = kind != "unchanged";
        user_id = Some(resolution.user_id);
    }

    // Consent writes share the row transaction so a consent change and the
    // profile upsert commit (or roll back) together; segment dirty marking
    // rides the same transaction.
    if let Some(uid) = &user_id {
        for consent in &out.consents {
            let latest_status: Option<String> = sqlx::query_scalar(
                "SELECT status FROM identity.consents WHERE user_id = $1 AND channel = $2 AND purpose = $3 \
                 ORDER BY occurred_at DESC, recorded_at DESC LIMIT 1",
            )
            .bind(uid)
            .bind(&consent.channel)
            .bind(&consent.purpose)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?
            .flatten();
            if latest_status.as_deref() == Some(consent.status.as_str()) {
                continue;
            }
            open_engage_storage::identity::insert_consent(
                &mut **tx,
                uid,
                &consent.channel,
                &consent.purpose,
                &consent.status,
                "import",
                consent.occurred_at,
                None,
                &serde_json::json!({ "import_id": job.import_id.to_string() }),
            )
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
            open_engage_storage::segments::upsert_dirty(&mut **tx, uid, &[], "profile")
                .await
                .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
        }
    }

    let mut event_written = false;
    let mut first_event_id: Option<Uuid> = None;
    if let Some(uid) = &user_id {
        for ev in &out.events {
            let day = ev.occurred_at.format("%Y%m%d").to_string();
            if !ensured_days.contains(&day) {
                db::ensure_event_partition(tx, &day)
                    .await
                    .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
                ensured_days.insert(day);
            }
            let inserted = db::insert_import_event(
                tx,
                ev.event_id,
                ev.occurred_at,
                uid,
                &ev.event_type,
                &ev.properties,
                ev.message_id.as_deref(),
                ev.anonymous_id.as_deref(),
                job.import_id,
            )
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
            if inserted {
                delta.events_ingested += 1;
                event_written = true;
            } else {
                delta.events_duplicate += 1;
            }
            if first_event_id.is_none() {
                first_event_id = Some(ev.event_id);
            }
        }
        // Dirty users are recorded even when triggers are suppressed (03 §6.4).
        // With suppress_triggers=false the journey runtime owns signalling;
        // import never writes sends itself.
        open_engage_storage::segments::upsert_dirty(&mut **tx, uid, &[], "event")
            .await
            .map_err(|e| RowOutcomeError::Fatal(e.into()))?;
    }
    delta.events_filtered += out.events_filtered;

    if profile_written || event_written {
        delta.rows_ok += 1;
        if new_samples.len() < sample_cap {
            if let Some(uid) = &user_id {
                new_samples.push(serde_json::json!({
                    "file_index": file.file_index,
                    "byte_offset": item.vars.byte_offset,
                    "row_number": item.vars.row_number,
                    "user_id": uid,
                    "event_id": first_event_id.map(|u| u.to_string()),
                }));
            }
        }
    } else {
        delta.rows_skipped += 1;
    }
    Ok(())
}

async fn dry_row_outcome(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    runtime: &ImportRuntime,
    out: &RowOutcome,
    delta: &mut CounterDelta,
    state: &mut RunState,
) -> Result<Option<Value>, RowErr> {
    let mut profile_would_write = false;
    let mut sample_user: Option<String> = None;
    if !out.identifiers.is_empty() {
        let pairs = stored_pairs(&out.identifiers, runtime);
        let (kind, owner) = db::resolve_readonly_diff(tx, &pairs, &out.attributes)
            .await
            .map_err(|e| {
                RowErr::new("import_batch_failed", "profile.identifiers", &e.to_string())
            })?;
        match kind.as_str() {
            "erased" => {
                return Err(RowErr::new(
                    "import_row_identifier_erased",
                    "profile.identifiers",
                    "identifier belongs to an erased profile",
                ));
            }
            "conflict" => {
                return Err(RowErr::new(
                    "import_profile_identity_conflict",
                    "profile.identifiers",
                    "identifiers resolve to different existing profiles",
                ));
            }
            "merged" => {
                delta.profiles_merged += 1;
                profile_would_write = true;
                sample_user = owner;
            }
            "unchanged" => {
                // Identical identifiers + attributes: counted as skipped by
                // the caller unless the row also carries new events.
                sample_user = owner;
            }
            "created" => {
                // Within-sample: a second row with the same new identifiers
                // would match the profile the first row would have created.
                let seen = out.identifiers.iter().any(|i| {
                    state
                        .seen_created
                        .contains(&(i.kind.as_str().to_string(), i.logical.clone()))
                });
                if seen {
                    delta.profiles_matched += 1;
                } else {
                    delta.profiles_created += 1;
                    for i in &out.identifiers {
                        state
                            .seen_created
                            .insert((i.kind.as_str().to_string(), i.logical.clone()));
                    }
                }
                profile_would_write = true;
            }
            _ => {
                delta.profiles_matched += 1;
                profile_would_write = true;
                sample_user = owner;
            }
        }
    }
    let mut event_would_write = false;
    let mut first_event_id: Option<Uuid> = None;
    for ev in &out.events {
        if state.seen_event_ids.contains(&ev.event_id)
            || db::dedupe_or_event_exists(tx, ev.event_id, ev.occurred_at)
                .await
                .map_err(|e| RowErr::new("import_batch_failed", "events", &e.to_string()))?
        {
            delta.events_duplicate += 1;
        } else {
            delta.events_ingested += 1;
            event_would_write = true;
        }
        state.seen_event_ids.insert(ev.event_id);
        if first_event_id.is_none() {
            first_event_id = Some(ev.event_id);
        }
    }
    delta.events_filtered += out.events_filtered;
    if profile_would_write || event_would_write {
        Ok(Some(serde_json::json!({
            "user_id": sample_user,
            "event_id": first_event_id.map(|u| u.to_string()),
        })))
    } else {
        Ok(None)
    }
}

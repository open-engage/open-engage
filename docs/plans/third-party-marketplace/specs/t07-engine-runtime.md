# t07 — Engine connector worker, PII vault resolution, batch runtime & snapshot backfill

Worker **t07**. Implement the connector execution engine in `crates/engine/src/connectors.rs` and `crates/engine/src/connectors/*.rs` (files pre-created by `t01`). Storage repository (`open_engage_storage::delivery::*`), provider adapters (`open_engage_connectors::providers::*`) and `app.rs` tick registration (`register_worker!(connectors, CONNECTORS)`) are already wired by `t01`. Your module exports `open_engage_engine::connectors::tick(&PgPool, &Config)` called every 1s by `app.rs`.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §3 (exact storage function names/signatures — call them, do NOT write SQL in engine or edit storage!) and §4 (`t07` behavior).
2. `docs/plans/third-party-marketplace/PLAN.md` — §3 architecture & invariants.
3. Code patterns:
   - `crates/engine/src/delivery/recovery.rs` (`tick` loop structure, `claim_jobs` usage: `store::claim_jobs(&mut tx, &["connector.deliver"], job_lease, lease_until, "connector-worker", 1)`)
   - `crates/engine/src/delivery/webhooks.rs` (`process_webhook_job` and `claim_and_deliver` — short claim tx, commit, provider call OUTSIDE any transaction, short finish tx — mirror this discipline!)
   - `crates/engine/src/delivery/dispatch.rs` lines 20–65 (`profile_vault_value` — KDL `crate::security::kdl_pool(pool, cur)` + `crate::security::decrypt_pii` with legacy fallback `store::pii_vault` + `decrypt_pii_vault` — reuse this exact resolution pattern!)
   - `crates/engine/src/delivery.rs` re-exports (`decrypt_secret`, `encrypt_secret`, `decrypt_pii_vault`), `crates/engine/src/lib.rs` (`Result`, `EngineError` — check `EngineError` variants / `From` conversions so `?` works on `sqlx::Error` and `open_engage_storage::StorageError`! Check `crates/engine/src/lib.rs` top 50 lines for `EngineError` enum and existing `From` impls — other engine modules use `store::...(...).await?` directly so `From<StorageError>` and `From<sqlx::Error>` exist).
   - `crates/storage/src/delivery/jobs.rs` (`complete_job(conn, job_id, lease_id, &value)` 4 args; `insert_job(conn, kind, payload, dedupe_key, max_attempts_i32, due_at_opt)` 6 args) and `crates/storage/src/delivery/connectors.rs` (read `t01`'s actual function signatures if present on disk — `t01` completed before you started — verify exact names/fields before calling!).

## You may edit (ONLY these 5 files — pre-created by `t01`)
- `crates/engine/src/connectors.rs`
- `crates/engine/src/connectors/pii.rs`
- `crates/engine/src/connectors/runtime.rs`
- `crates/engine/src/connectors/snapshot.rs`
- `crates/engine/src/connectors/worker.rs`

Do NOT edit `crates/engine/src/lib.rs`, `app.rs`, storage files, `providers` files, or `Cargo.toml`. Keep `connectors.rs` declaring `mod pii; mod runtime; mod snapshot; mod worker;` and `pub use worker::tick;` (you may add pure helpers in `connectors.rs`). `worker::tick` must be `pub async fn tick(pool: &sqlx::PgPool, cfg: &open_engage_contracts::Config) -> crate::Result<()>`.

## Strict invariants
- **PostgreSQL-only**, no SQL strings in engine (use `open_engage_storage::delivery` functions — `store` alias `use open_engage_storage::delivery as store;`). All state transitions via `store::*` helpers from CONTRACTS §3.
- **Never hold a DB transaction across a provider HTTPS call or PII decryption network calls.** Claim in short tx → commit → load/decrypt & HTTPS outside tx → finish in short tx.
- **Never log plaintext PII or credentials** — tracing logs may include `job_id`, `delivery_id`, `connection_id`, `provider`, `status`, never credential values or email/phone. Never log `Err` strings from reqwest that might contain URLs with query strings (adapters already strip URLs from `ProviderError` messages — still only log `e.safe_message()` max length, never `Debug` format of `credentials`).
- Clippy denies `unwrap_used`, `expect_used`, `panic`, `todo!` — use safe pattern matching and `unwrap_or` / `unwrap_or_default`.

## Runtime design

### Shared HTTP client
In `runtime.rs` or `connectors.rs`: `pub(crate) fn http_client() -> &'static reqwest::Client` using `std::sync::OnceLock<reqwest::Client>` with `reqwest::Client::builder().no_proxy().timeout(std::time::Duration::from_secs(30)).redirect(reqwest::redirect::Policy::none()).build().unwrap_or_else(|_| reqwest::Client::new())` (`unwrap_or_else` allowed). Reuse across all ticks!

### `pii.rs` — `load_users`
`pub(crate) async fn load_users(pool: &sqlx::PgPool, cfg: &open_engage_contracts::Config, user_ids: &[String]) -> Vec<providers::UserIdentifiers>`
- Dedupe `user_ids` preserving order (`HashSet` + `Vec`).
- Resolve `kdl` pool ONCE per call: `let kdl = crate::security::kdl_pool(pool, cfg).await.ok();` — pass `kdl.as_ref()` to helper `async fn vault_value(pool, cfg, kdl_opt, user_id) -> Option<Value>` that tries `crate::security::decrypt_pii(pool, kdl, cfg, user_id).await.ok()` when `kdl` is Some, else legacy fallback `store::pii_vault(pool, user_id).await.ok().flatten().and_then(|(ct, nonce, tag)| crate::delivery::decrypt_pii_vault(&cfg.master_key, &ct, &nonce, &tag))` (verify `decrypt_pii_vault` arg order from `crates/engine/src/delivery/message.rs` — read it: `decrypt_pii_vault(master_key, ciphertext, nonce, tag)` — confirm order from signature!). If `decrypt_pii` returns Err, still try legacy fallback like `dispatch.rs::profile_vault_value` does.
- For each `user_id` call `store::profile_info(pool, user_id).await` (default if Err: `store::profile_info` returns `ProfileInfo`; on `Err` build skip if user doesn't exist — handle `Ok(info)` else skip):
  - Set `email` = vault `"email"` string (trim non-empty) else `info.attributes.get("email")` string (trim non-empty).
  - Set `phone` = vault `"phone"` string else `info.attributes.get("phone")` string.
  - Set `external_id` = `info.attributes.get("external_id")` non-empty string (fallback `vault["external_id"]` string if present).
  - `attributes` = `info.attributes` clone (`Value` object).
  - Do NOT filter erased users inside `load_users` itself — instead return all loaded `UserIdentifiers` and let caller filter erased for add/upsert? `load_users` doesn't know `op` — pass `allow_erased: bool`? Changing signature vs spec: `t01` created `pii.rs` EMPTY (stub), so `t07` defines `load_users` signature freely! Use `pub(crate) async fn load_users(pool: &PgPool, cfg: &Config, user_ids: &[String]) -> Vec<(UserIdentifiers, bool /*erased_or_merged_skip*/ )>` OR simpler `pub(crate) struct LoadedUser { pub ids: UserIdentifiers, pub skip_for_send: bool }` where `skip_for_send = !info.exists || info.erased` (`ProfileInfo.erased` covers status `erased` or erasure ledger — also skip `merged` profiles? `profile_info` `exists` true for merged? Check `policy.rs` — keep `skip_for_send = !info.exists || info.erased`). Also check `open_engage_storage::delivery` suppression? Third-party audience sync is governed by `segment` membership & user consent rules already encoded in segment rules + `target.consent` on Google — do NOT apply email-channel suppression to ad audience hashing (marketing consent for ads is separate from email unsubscribe, Google `ad_user_data_consent` handles that explicitly). Keep `skip_for_send` simple.
- Keep PII strictly in memory — never write to logs or store in `connector_deliveries`.

### `worker.rs` — `tick` and job processing
1. `store::recover_stale_deliveries(pool).await?;` at start of `tick`.
2. Loop up to `20` claimed jobs per tick:
   - `job_lease = Uuid::now_v7()`, `lease_until = Utc::now() + chrono::Duration::seconds(300)`.
   - Short tx: `let jobs = store::claim_jobs(&mut tx, &["connector.deliver"], job_lease, lease_until, "connector-worker", 1).await?; tx.commit().await?;` — `tx` type: `let mut tx = pool.begin().await?;` and `claim_jobs` first param `conn: &mut sqlx::PgConnection` → pass `&mut *tx` (check `webhooks.rs` — it passes `&mut tx` or `&mut *tx` — use `&mut *tx` which works for `PgConnection` via Deref from `Transaction`).
   - If `jobs` empty → `break`.
   - `let job = &jobs[0];` — extract `delivery_id` from `job.payload.get("delivery_id").and_then(Value::as_str).and_then(|s| Uuid::parse_str(s).ok())`. If `None` → complete job via `store::complete_job` in short tx and continue.
   - Short tx: `store::claim_delivery(&mut *tx, delivery_id, Uuid::now_v7(), Utc::now() + chrono::Duration::seconds(120)).await?` → commit. If `None` (already delivered/cancelled/processing fresh) → `complete_job` in short tx and continue.
   - Process delivery via `runtime::process_delivery(pool, cfg, &job, job_lease, &delivery, client).await`:
     - Wrap errors so a single bad job doesn't abort remaining jobs in tick: `if let Err(e) = ... { tracing::warn!(delivery_id=%delivery_id, error=%e, "connector delivery processing error"); }` — note `process_delivery` itself handles domain retry/fail states; unexpected DB `Err` inside it may leave job `processing` until its 300s lease expires (then `claim_jobs` — WAIT: check `claim_jobs` SQL in `jobs.rs` earlier: `WHERE kind = ANY($1) AND status IN ('pending','failed') AND due_at <= clock_timestamp()` — **`claim_jobs` does NOT reclaim `processing` jobs on expired lease automatically!** Look at `jobs.rs` line 40 we read earlier: `WHERE kind = ANY($1::text[]) AND status IN ('pending','failed') AND due_at <= clock_timestamp()` — `processing` jobs are recovered by `recover_webhooks` / reconcilers for specific kinds! For `'connector.deliver'` jobs, if a worker crashes mid-processing or `process_delivery` returns `Err` leaving job `processing`, nobody reclaims that job unless we reset it! Important catch:
       **Handle this explicitly**: in `tick` (or `process_delivery` error path), on unexpected `Err` from `process_delivery` after claiming job, run a short tx calling `store::reschedule_job(&mut *tx, job.job_id, job_lease, Utc::now() + chrono::Duration::seconds(30), "worker_error_retry")` — `reschedule_job` resets `status='pending'`, clears lease, decrements attempt back, sets `due_at` (and `reschedule_job` works on `status='processing' AND lease_id=$2` — matches job_lease!). Also reset delivery row back to `'pending'` via `store::reschedule_delivery(&mut *tx, delivery_id, due_at, None, "worker_error_retry", &json!({}))` when job is rescheduled (only if delivery still `processing` — `reschedule_delivery` unconditionally sets status pending — fine since we just held its lease!).
       Also for crash without graceful catch: `recover_stale_deliveries` in storage resets delivery rows whose `lease_until` expired — add safety net in `tick`? We can't add SQL in engine, and storage `recover_stale_deliveries` resets delivery rows to `pending` but leaves job `processing` — then no job would point to it! Solution: avoid orphan jobs by making `process_delivery` catch ALL internal errors and never propagate raw `Err` after claim (return `()` after recording retry state via `reschedule_job` + `reschedule_delivery` inside its own cleanup block!). In `worker.rs` `process_delivery` returns `()` (handles every branch internally; any DB failure in retry/finish path is logged and ALSO best-effort `reschedule_job` called with fresh `due_at = now + 60s` so job never sticks in `processing`!). That guarantees jobs never wedge even without DB reclaim — clean and self-healing!)

### `process_delivery` branches (in `runtime.rs`)
Load `d.flow_id` flow via `store::get_flow(pool, d.flow_id).await` and `conn` via `store::get_connection(pool, d.connection_id).await` (`d.connection_id` populated by join — fallback `flow.connection_id` if `d.connection_id` nil). Handle errors via helper `retry_or_fail_infra` above.
- Guards:
  - flow None or conn None → `finish` via `cancel_delivery` + `complete_job` (`"flow_or_connection_missing"`).
  - `flow.status != "active"` or `conn.status != "connected"` → `cancel_delivery("flow_not_active_or_connection_inactive")` + `complete_job` in one tx, return.
  - `!store::flow_tested_ok(&flow, &conn)` → `cancel_delivery("flow_test_required")` + `update_flow` (`FlowPatch { status: Some("paused".into()), last_error: Some("Settings changed — run flow test before activating".into()), ..Default::default() }`) + `complete_job` in one tx, return.
- Decrypt credentials:
  `crate::delivery::decrypt_secret(&cfg.master_key, &conn.credentials_ciphertext, &conn.credentials_nonce).and_then(|s| serde_json::from_str::<Value>(&s).ok())` — on `None` → `finish_delivery` `status='dead'`, `last_error='credential_decrypt_failed'`, `failure_summary=json!([{"reason":"credential_decrypt_failed","count":d.item_count,"retriable":false}])` + `complete_job`, return.

### Snapshot branch (`d.kind == "audience_snapshot"`) in `snapshot.rs`
- `segment_id = flow.segment_id` — if None → `finish_delivery` `status='dead'`, `last_error='segment_required_for_snapshot'`, `complete_job`.
- Determine child `kind` & `op`:
  - `flow.kind == "audience_sync"` → child `kind = "audience_batch"`, `op` = if `flow.target.get("sync_mode").and_then(Value::as_str) == Some("replace")` then `"replace"` else `"add"` (for TikTok Replace whole-file replace on each batch would wipe earlier batches! For `sync_mode == "replace"` on TikTok: first batch `op="replace"`, subsequent batches `op="add"` (`APPEND`)! Set child `op` accordingly per chunk: first chunk `is_first_batch=true` and if replace mode set child `op = "replace"` on chunk 0 else `"add"`, so `tiktok.rs` receives `AudienceOp::Replace` on chunk 0 (replaces audience) and `AudienceOp::Add` (`APPEND`) on chunks 1..n — **critical edge case solved**! For Meta `usersreplace` same rule applies (chunk 0 `replace`, chunks 1+ `add` so subsequent chunks append rather than replace!). For `record_sync` → child `kind = "record"`, `op = "upsert"`).
- Page with `page_size = 10_000`:
  - `let estimated_total = store::segment_member_count(pool, segment_id).await.unwrap_or(0)` (`unwrap_or` allowed — or `match` to avoid lint on `unwrap_used`? `unwrap_or` IS allowed — only `unwrap()` and `expect()` denied by clippy `unwrap_used`/`expect_used`. Use `.unwrap_or(0)`).
  - Loop pages `let page = store::page_segment_members(pool, segment_id, after_cursor.as_deref(), page_size).await?` (on Err → infra retry path). Break if page empty.
  - Compute chunk size `open_engage_connectors::providers::common::batch_size(&conn.provider, if flow.kind == "record_sync" { "record" } else { "audience" })` (min 1).
  - Track global `batch_seq: i64` starting at 1 and total chunks across pages so `batch_seq` increments monotonically across ALL chunks of the snapshot (Meta session batch_seq must increase 1..N across whole session — use SAME `session_id` for the whole snapshot: generate `let session_id = (Utc::now().timestamp_millis().unsigned_abs() % 9_000_000_000_000) as i64 + 1;` positive i64 < 9e12 and pass `"session_id": session_id` in child `payload` JSON!). Also for each chunk determine `is_last_chunk` — whether this is the very last chunk of the ENTIRE snapshot: you know it's last when `page.len() < page_size` (last page fetched) AND it's the last chunk of that page! Compute `is_final_page = page.len() < page_size`, chunk index `ci` and total chunks in page `c_count` → `last_batch_flag = is_final_page && ci == c_count - 1`. Pass `"session_id": session_id`, `"batch_seq": batch_seq`, `"last_batch_flag": last_batch_flag`, `"is_first_batch": is_first_chunk`, `"estimated_total": estimated_total` inside child `payload` JSON alongside `"user_ids": chunk_vec`! Then `runtime.rs` passes these fields from `d.payload` into `AudienceBatch { session_id, batch_seq, last_batch_flag, is_first_batch, estimated_total, .. }` so Meta/Google/TikTok session semantics are exact! (For non-snapshot regular batches default `session_id: None`, `batch_seq: payload.batch_seq as i64 or 1`, `last_batch_flag: true`, `is_first_batch: true`, `estimated_total: user_ids.len() as i64`).
  - `dedupe_key` for child = `format!("snap:{}:{}", d.delivery_id.simple(), batch_seq)` (unique per parent snapshot & batch_seq, ≤ 100 chars).
  - Insert child deliveries in ONE tx per page: begin tx, loop `store::insert_delivery_and_job(&mut *tx, &NewDelivery { flow_id: flow.flow_id, kind: child_kind, op: child_op, subject_id: None, dedupe_key, payload: child_payload, max_attempts: None, due_at: None, item_count: chunk.len() as i32 })`, commit.
  - Accumulate `total_users` += page.len(), `total_chunks` += chunks_count; advance `after_cursor = page.last().cloned()`; if `is_final_page` break. Safety cap max pages 10,000 (100M users) to prevent infinite loop.
  - `finish_delivery` parent snapshot row: `status = "delivered"`, `item_count = total_users as i32`, `success_count = total_users as i32` (mark queued count or `success_count: 0`? UI shows `item_count` and `success_count` — set `success_count = total_users` for parent snapshot with `provider_ref = Some("snapshot_enqueued".into())` and `response_preview = json!({"enqueued_batches": total_chunks, "users_queued": total_users, "note": "Child batches deliver asynchronously"})` so snapshot summary doesn't look like 0 delivered), `failed_count = 0`, `failure_summary = json!([])`, `request_preview = json!({"kind":"snapshot","flow_id":flow.flow_id.to_string()})`, `last_status_code = None`, `last_error = None` + `set_flow_last_run(&mut tx, flow.flow_id, None)` + `complete_job` → commit.

### Normal batch execution (audience_batch / journey_step / record / event / notification) in `runtime.rs`
1. Build inputs from `d.payload`:
   - `user_ids`: `d.payload.get("user_ids").and_then(Value::as_array)` mapped strings → else `d.payload.get("user_id").and_then(as_str)` → else `d.subject_id` clone → single-element vec.
   - Load users via `pii::load_users(pool, cfg, &user_ids)`.
   - Resolve `is_remove = d.op == "remove"`: filter `LoadedUser` keeping `!u.skip_for_send || is_remove` (for `remove` keep even erased/missing-vault users so adapter removes any remaining identifiers; users with zero identifiers skipped by adapters cleanly).
2. Credentials: `credentials` decrypted Value, `target = flow.target.clone()`, `conn_config = conn.public_config.clone()`.
3. Call adapter by `flow.kind`:
   - `"audience_sync"` (covers delivery kinds `audience_batch` and `journey_step` — route by **`flow.kind`**, NOT `d.kind`! `journey_step` delivery on an `audience_sync` flow must call `send_audience_for` — yes, match on `flow.kind.as_str()` and handle `d.kind == "audience_snapshot"` earlier!):
     - Build `AudienceBatch`:
       - `op`: map `d.op` `"remove"` → `AudienceOp::Remove`, `"replace"` → `AudienceOp::Replace` (only on is_first_batch? Pass `AudienceOp::Replace` and adapter decides — for Meta usersreplace first batch only; since we set `op="replace"` only on chunk 0, adapter receives Replace only on chunk 0 — good), else `AudienceOp::Add`.
       - `users`: filtered loaded users `.map(|l| l.ids)` (also include `external_id` fallback? Keep `external_id` as set in `pii.rs` — adapters handle `Option`).
       - `session_id`: `d.payload.get("session_id").and_then(Value::as_i64)`
       - `estimated_total`: `d.payload.get("estimated_total").and_then(Value::as_i64).unwrap_or(users.len() as i64)`
       - `batch_seq`: `d.payload.get("batch_seq").and_then(Value::as_i64).unwrap_or(1).max(1)`
       - `last_batch_flag`: `d.payload.get("last_batch_flag").and_then(Value::as_bool).unwrap_or(true)`
       - `is_first_batch`: `d.payload.get("is_first_batch").and_then(Value::as_bool).unwrap_or(true)`
       - `target`, `conn_config`, `credentials` cloned/moved appropriately (clone as needed).
     - `providers::send_audience_for(&conn.provider, client, &batch).await`
   - `"event_forward"`:
     - Build `EventItem`:
       - `event_id`: `d.payload.get("event_id").and_then(Value::as_str).unwrap_or(&d.delivery_id.to_string())` — careful temporary lifetime: bind `let default_eid = d.delivery_id.to_string();` then `.unwrap_or(&default_eid)`.
       - `original_name`: `d.payload.get("event_name").and_then(Value::as_str).unwrap_or("event")`.
       - `event_name`: `pcommon::map_event_name(&flow.target, original_name)` (`pcommon` = `open_engage_connectors::providers::common`).
       - `occurred_at`: parse `d.payload["occurred_at"]` string via `DateTime::parse_from_rfc3339(s).ok().map(|dt| dt.with_timezone(&Utc))` or integer unix seconds `as_i64` → `DateTime::from_timestamp(ts, 0)` — fallback `Utc::now()`.
       - `user`: first `LoadedUser.ids` from loaded users (if `user_ids` non-empty and first loaded `Some`), else `None`.
       - `properties`: `d.payload.get("properties").cloned().unwrap_or_else(|| json!({}))`.
       - `extra`: `json!({})` (or copy `fbc`, `fbp`, `ttp` from `properties` into `extra` too — adapters read `properties` as specified in t02/t04 specs, so `json!({})` fine).
       - `event_source_url`: `properties.event_source_url` string option; `ip_address`: `properties.ip_address` string option; `user_agent`: `properties.user_agent` string option.
     - `providers::send_events_for(&conn.provider, client, &EventBatch { target, conn_config, credentials, events: vec![item] }).await`
   - `"record_sync"`:
     - Filter users `!u.skip_for_send` (never upsert erased users into CRM!). Build `RecordBatch { target, conn_config, credentials, op: RecordOp::Upsert, users }`.
     - `providers::send_records_for(&conn.provider, client, &batch).await`
   - `"notification"`:
     - Render `text`: `target["text_template"]` string (default `"Open-Engage alert: {{event_type}} (user {{user_id}})"` when empty/missing) with `vars` = `d.payload` object merged with `properties` object (`let mut vars = json!({});` copy `d.payload` fields and then copy `d.payload["properties"]` scalar fields into top-level so `{{value}}` or `{{segment_id}}` both work) via `pcommon::render_template(&tpl, &vars)`.
     - `NotificationBatch { target, conn_config, credentials, text, user_ids_sample: user_ids.iter().take(5).cloned().collect() }` → `providers::send_notification_for(&conn.provider, client, &batch).await`.

### Result handling (all finish ops inside ONE short transaction with `complete_job`)
On `Ok(outcome: BatchOutcome)`:
1. Pre-tx: if `outcome.target_updates` is non-empty object OR `outcome.new_credentials` is Some → prepare encrypted new credentials `(ct, nonce)` if `outcome.new_credentials` Some via `crate::delivery::encrypt_secret(&cfg.master_key, &val.to_string())` (only when `Some((ct, nonce))`).
2. Begin tx:
   - If `outcome.target_updates` non-empty object: `let merged = store::merge_flow_target(&mut *tx, flow.flow_id, &outcome.target_updates).await?` — on `Some(m)` compute `let fp = store::flow_fingerprint(&m.kind, &m.target, m.connection_id, conn.secret_version);` and call `store::record_flow_test(&mut *tx, flow.flow_id, &fp, true, None).await?` — keeps `tested_config_sha256` in sync with the new `target` that includes auto-created `audience_id`/`user_list_resource_name`!
   - If `outcome.new_credentials` encrypted pair Some: `store::save_connection_credentials(&mut *tx, conn.connection_id, &ct, &nonce).await?` (note: `save_connection_credentials` does NOT bump `secret_version`, so `flow_fingerprint` unchanged — consistent!).
   - Determine `final_status: &str`:
     - if `outcome.failed_count <= 0` → `"delivered"`
     - else if `outcome.success_count > 0` → `"partial"` (some succeeded — don't retry whole batch)
     - else (`failed_count > 0 && success_count == 0`):
       - `let retriable = outcome.failure_summary.as_array().map(|arr| arr.iter().any(|x| x.get("retriable").and_then(Value::as_bool).unwrap_or(false))).unwrap_or(false);`
       - if `retriable && d.attempts < d.max_attempts` → retry path (below)
       - else → `"dead"`.
   - Terminal path (`"delivered"`, `"partial"`, `"dead"`): build `DeliveryFinish` from outcome fields + `status` + `last_error = if status == "delivered" { None } else { top failure reason string or format!("{} failed", outcome.failed_count) }` → `store::finish_delivery(&mut *tx, d.delivery_id, &finish)` → `store::set_flow_last_run(&mut *tx, flow.flow_id, finish.last_error.as_deref())` → `store::complete_job(&mut *tx, job.job_id, job_lease, &json!({"status": final_status, "delivery_id": d.delivery_id.to_string()}))` → commit.
   - Retry path (retryable outcome from provider body): `delay = 30u64` (or 15s), `due_at = Utc::now() + chrono::Duration::seconds(delay as i64)` → call `retry_with_backoff` helper (shared with `Err(ProviderError)` retry path below).
On `Err(e: ProviderError)`:
- If `e.is_auth_invalid()`:
  - Begin tx → `store::mark_connection_auth_failed(&mut *tx, conn.connection_id, &e.safe_message()).await?` → `store::finish_delivery(&mut *tx, d.delivery_id, &DeliveryFinish { status: "dead".into(), last_status_code: e.status_code().map(i32::from), last_error: Some(e.safe_message()), provider_ref: None, item_count: d.item_count, success_count: 0, failed_count: d.item_count, failure_summary: json!([{"reason":"auth_invalid","count":d.item_count,"retriable":false}]), request_preview: json!({}), response_preview: json!({}) })` → `store::set_flow_last_run(&mut *tx, flow.flow_id, Some(&e.safe_message()))` → `store::complete_job(&mut *tx, job.job_id, job_lease, &json!({"error":"auth_invalid"}))` → commit. (Logs non-PII connection_id only.)
- Else if matches `ProviderError::Retryable { .. } | ProviderError::Ambiguous(_)` AND `d.attempts < d.max_attempts`:
  - `let base_delay: u64 = e.retry_after_secs().unwrap_or_else(|| { let shift = (d.attempts - 1).max(0).min(5) as u32; 15u64 << shift });`
  - `let jitter = (d.delivery_id.as_u128() % 7) as u64;`
  - `let delay = (base_delay.min(1800) + jitter).min(1800);` (`15s, 30s, 60s, 120s, 240s, 480s` backoff capped 30min — or use 60s base `60u64 << shift` — either fine, use `30u64 << shift` capped 1800).
  - `let due_at = Utc::now() + chrono::Duration::seconds(delay as i64);`
  - `retry_with_backoff(pool, d, job.job_id, job_lease, due_at, e.status_code().map(i32::from), &e.safe_message(), &json!({"retryable": true})).await` — helper opens ONE tx: `store::reschedule_delivery(&mut *tx, d.delivery_id, due_at, status_code, error, resp_preview)` + `store::complete_job(&mut *tx, job_id, job_lease, &json!({"retry_at": due_at.to_rfc3339()}))` + `store::insert_job(&mut *tx, "connector.deliver", &json!({"delivery_id": d.delivery_id.to_string()}), Some(&format!("connector:retry:{}:{}", d.delivery_id.simple(), d.attempts)), d.max_attempts, Some(due_at))` → commit. (Using `complete_job` on current job + fresh dedupe_key job avoids `fail_job`'s `attempt <= max_attempts` quirk — clean and never wedges!)
  - Also make sure `delivery.jobs` max_attempts for retried job doesn't block `claim_jobs` — `claim_jobs` only checks `status IN ('pending','failed') AND due_at <= now()` (it does NOT filter `attempt <= max_attempts` — verified in `jobs.rs`!), and `complete_job` doesn't check max_attempts — so retry jobs always run.
- Else (Permanent non-auth, Config error like unsupported capability, or retries exhausted):
  - Terminal `finish_delivery` `status = "dead"`, `last_status_code = e.status_code().map(i32::from)`, `last_error = Some(e.safe_message())`, `failure_summary = json!([{"reason": reason_tag, "count": d.item_count.max(1), "retriable": false}])` (`reason_tag` = `"provider_config"` for `Config`, else `"provider_permanent"`, or `"max_attempts_exhausted"` when attempts exhausted), `request_preview` keep `d.request_preview` (preserve existing preview if any — `d.request_preview` may be `{}` on first try, acceptable) and `response_preview` keep `d.response_preview` (adapters' `Err` path doesn't carry `capture` — on `Err` we don't get `capture` from adapter! Should we surface provider error body to Sync Runs inspector? Nice-to-have: `response_preview` fallback `json!({"error": e.safe_message(), "status": e.status_code()})` so Sync Runs inspector shows the error detail in Response preview instead of `{}` — yes! Set `response_preview = json!({"status": e.status_code(), "error": e.safe_message()})` on `Err` — safe because `e.safe_message()` is already redacted by adapters!). + `set_flow_last_run` + `complete_job` in tx.

### Error safety net in `worker.rs`
If any step in `process_delivery` returns unexpected `Err(e)` (e.g. transient DB disconnect mid-way): log non-PII warning, then best-effort in a fresh tx call `store::reschedule_job(&mut *tx, job.job_id, job_lease, Utc::now() + chrono::Duration::seconds(30), "engine error — requeued")` and `store::reschedule_delivery(&mut *tx, delivery_id, Utc::now() + chrono::Duration::seconds(30), None, "engine error — requeued", &json!({}))` (guard `reschedule_delivery` only resets if currently `processing`? Our `reschedule_delivery` SQL in `t01` unconditionally sets `status='pending'` — if `finish_delivery` already ran before the error, resetting delivery to pending would double-run a delivered batch! Prevent that: in `process_delivery` structure code so that once a terminal `finish_delivery` + `complete_job` commits we IMMEDIATELY return `Ok(())` without fallible steps after commit! Then any `Err` propagated out only happens BEFORE terminal commit, meaning delivery is still `processing` and job still `processing` — rescheduling both is 100% safe! Structure code to strictly obey this rule — no fallible `.await?` after terminal commit).

## Optional unit tests
Add pure `#[cfg(test)] mod tests` in `runtime.rs` or `connectors.rs` for pure helpers (`extract_user_ids` from payload variants, `event_occurred_at` RFC3339/int parsing, `backoff_secs` bounds, `notification` template var merge) — write clean tests without DB. DO NOT run `cargo test`.

## Finish rules
- Do NOT run `cargo test` or full workspace builds. You MAY run at most one `cargo check -p open-engage-engine` near the end (ignore compile errors in `apps/` or other WIP files; fix ONLY errors in your 5 files; if `crates/storage` or `crates/connectors` has temporary errors from another worker still mid-edit, note them and don't edit those files!). Note: `t07` may run while `t02`–`t06` are still implementing provider files — their signatures never change, so `open_engage_engine` compiles against `providers::*` signatures regardless!
- Run `rustfmt --edition 2021 --config skip_children=true` on each of your 5 files individually (`rustfmt --edition 2021 --config skip_children=true crates/engine/src/connectors.rs` — `skip_children=true` stops rustfmt from formatting submodules twice or touching outside — pass all 5 paths together with `skip_children=true`).
- Report in `worker_done`: file breakdown, behavior implemented, checks run & results, any assumptions about `t01` storage helpers you verified on disk.

Placement: this machine (local), local workspace shared with coordinator and swarm.

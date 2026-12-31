# t02 — Meta connector adapter (Custom Audiences + Conversions API)

Worker **t02**. Implement Meta (Facebook & Instagram) integration in `crates/connectors/src/providers/meta.rs`. Depends on `t01` which already wrote `providers/common.rs`, `providers/mod.rs`, `oauth.rs` and a compiling stub `meta.rs` with the exact 6 function signatures.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — especially §2 (`common` types/helpers, `BatchOutcome`, `TestOutcome`) and §7 (`meta` `target` fields).
2. `docs/plans/third-party-marketplace/PLAN.md` — Meta research section and invariants.
3. `crates/connectors/src/providers/common.rs` and `crates/connectors/src/providers/meta.rs` (the stub signatures — DO NOT change any signature) and `crates/connectors/src/twilio.rs` (error classification style).

## You may edit (ONLY this one file)
- `crates/connectors/src/providers/meta.rs`

Do NOT touch `mod.rs`, `common.rs`, `Cargo.toml` or any other file. If you think a helper is missing, write a `fn` inside `meta.rs`.

## Exact Meta API behavior to implement (verified from Context7 Meta docs)

### Base URL, version, auth & transport
- `graph_base` = `common::env_base_url("OPENENGAGE_META_BASE_URL", "https://graph.facebook.com")`.
- Graph version `ver` = `target.graph_api_version` || `conn_config.graph_api_version` || `pcommon::GRAPH_API_VERSION_DEFAULT` (`"v25.0"`) — strip leading `/`, ensure no double slashes (`{graph_base}/{ver}/...` — note `graph_base` default has no version suffix; if `graph_base` ends with a `/v\d+...` path already — keep simple: always append `{ver}` from above).
- Access token from `credentials.access_token` (fallback `credentials.token`). If empty/missing → `Err(ProviderError::Config("meta access_token is required"))`.
- Pass access token as **query param `access_token`** (documented Meta API convention for Marketing & Conversions APIs) OR `Authorization: Bearer` header — pick ONE consistently: use **`Authorization: Bearer <token>` header** on Graph API calls where Meta accepts it (Graph API v2.6+ supports `Authorization: Bearer` on Marketing API and `/events` CAPI endpoints!), **AND** for CAPI `/events` also append `?access_token=...`? No — don't duplicate! Meta Marketing API & Graph API universally accept `access_token` query param or `Bearer` header; choose `access_token` query parameter for `/oauth/access_token` (already in oauth.rs) and **`Authorization: Bearer <token>` header** for `/users`, `/usersreplace`, `/events`, `/{id}` reads — cleaner and avoids token in URL! (Meta docs confirm Bearer header works on Graph endpoints.) Never write the full URL with query into `request_preview` (`common::safe_url_no_query`).
- App secret proof: if `credentials.app_secret` non-empty (optional), compute `appsecret_proof` = HMAC-SHA256 hex of access_token using app_secret as key (`hmac` and `sha2` are in `crates/connectors/Cargo.toml`) and add as query param `appsecret_proof` — optional nicety, include cleanly without errors.
- Pass `secrets` slice to `common::execute_request` containing the access token (and `app_secret` if used) so any response echo is redacted. Never follow redirects manually.
- For `POST` JSON bodies pass `serde_json::to_vec(&body)` with `content_type: Some("application/json")`. Meta also accepts JSON payloads (`payload` can be JSON object in POST body — Meta Graph API accepts JSON body `{"payload": {...}, "session": {...}}` directly on `/users`, `/usersreplace`, `DELETE /users`!). Note for `DELETE /{audience_id}/users`: reqwest `.body(Vec<u8>)` works on DELETE via `HttpRequestSpec` `method: reqwest::Method::DELETE` and `body: Some(...)` — yes, reqwest supports bodies on DELETE.

### Hashing & normalization (Meta Custom Audiences & CAPI)
- Email: `pcommon::normalize_email(email)` (lowercase + trim) → `pcommon::sha256_hex(...)` (lowercase hex).
- Phone: `pcommon::normalize_phone_digits(phone)` (E.164 digits without `+` or punctuation) → `sha256_hex`. Skip empty result after digits filter.
- External ID: trim string (do NOT lowercase) → `sha256_hex`.

### `test_connection(client, conn_config, credentials)`
- If `conn_config.ad_account_id` non-empty: normalize ad account id (`act_<digits>` — if value consists only of digits prepend `"act_"`, if already starts with `act_` keep) and `GET {graph_base}/{ver}/{ad_id}?fields=id,name` with Bearer header. On `reply.ok` → `Ok(TestOutcome { ok: true, latency_ms, detail: format!("Ad account {} reachable{}", name_part, ...), provider_ref: response id or ad_account_id, new_credentials: None })`.
- Else: `GET {graph_base}/{ver}/me?fields=id,name` with Bearer header → on `reply.ok` return detail `"Token valid (me endpoint reachable)"` + name if present. (Mention in detail when ad account isn't set yet so user knows to add it for audience flows.)
- On failure: parse Meta error JSON `{ "error": { "message", "type", "code", "error_subcode", "fbtrace_id" } }`.
  - HTTP 401, 403, or error `code == 190` (OAuthException / expired token) or `type == "OAuthException"` → `Err(ProviderError::Permanent { status: Some(reply.status), reason: "auth_invalid", message: msg_redacted, auth_invalid: true })`.
  - Rate limit: HTTP 429, or `code` in `[4, 17, 32, 613]` → `Err(ProviderError::Retryable { status: Some(reply.status), message, retry_after_secs: reply.retry_after.parse().ok() })` (also code 1/2 `"unknown error"`/`"service unavailable"` transient → `Retryable`).
  - Other → `Err(common::classify_http_error(reply.status, reply.retry_after.as_deref(), &reply.body, &secrets))` (ensure `classify_http_error` doesn't lose `auth_invalid: true` when body had `code: 190` — handle Meta codes BEFORE falling back to `classify_http_error`!). Write one private `fn map_meta_error(reply: &common::HttpReply, secrets: &[&str]) -> ProviderError` used by all Meta calls so every endpoint classifies Meta error codes identically!

### `test_target(client, target, conn_config, credentials)` (non-destructive — NEVER adds/removes users)
- Determine flow capability from `target`: for audience flow `target` has segment/audience fields; for `test_target` callers pass `flow.target` directly without `kind` field! How does `test_target` know whether flow is `audience_sync` or `event_forward`? Check fields present in `target` (`pixel_id` or `pixel_id` in `conn_config` AND `audience_id` absent? Ambiguous if both set!). Let's handle robustly: `target` may contain `"kind"`? It doesn't (flow record has `kind`). Resolution order in `meta.rs::test_target`:
  1. If `target.pixel_id` non-empty OR (`target.audience_id` empty AND `conn_config.pixel_id` non-empty AND `target.audience_name` empty): treat as **CAPI check** → verify pixel `GET {graph_base}/{ver}/{pixel_id}?fields=id,name` (Bearer header). If pixel read fails with permission error `(#200)` due to restricted pixel read perms, fall back to token validity check `GET .../me?fields=id` and report `"Token valid; pixel {id} configured (pixel metadata read restricted)"` ONLY for non-auth errors — never mask `auth_invalid` (`code == 190` or HTTP 401)! If auth invalid → return `Err`.
  2. Else (audience flow):
     - If `target.audience_id` non-empty → `GET {graph_base}/{ver}/{audience_id}?fields=id,name,approximate_count_lower_bound` → verify 200 and return `TestOutcome` with audience name & approx count in `detail` (`provider_ref = Some(audience_id)`).
     - Else → check ad account reachable (`ad_account_id` from `target.ad_account_id` else `conn_config.ad_account_id`; if present `GET .../act_...?fields=id,name`; else `GET .../me?fields=id,name`) → detail `"Ad account reachable — a new Custom Audience will be created on first sync"`.
- Always return `Err(map_meta_error(...))` on failures (redact secrets, cap detail 300 chars).

### `send_audience(client, batch: &AudienceBatch)` (Custom Audiences)
- `target`/`conn_config` resolve `ad_account_id` (`act_` normalization).
- If `batch.op == AudienceOp::Replace`:
  - Requires `audience_id` (`target.audience_id` non-empty string) — if empty and `users` non-empty, create audience first via `POST {graph_base}/{ver}/{ad_account_id}/customaudiences` JSON `{"name": target.audience_name or "Open-Engage Audience", "subtype": "CUSTOM", "customer_file_source": "USER_PROVIDED_ONLY"}` (parse `id` from response → `created_audience_id`). For empty users with Replace and no audience: return `Ok(BatchOutcome)` no-op with detail — avoid creating empty audience unnecessarily when `users.is_empty()` (early return `BatchOutcome { item_count: 0, success_count: 0, failed_count: 0, ... }`).
- If `audience_id` is empty (and op is not handled by early return): create Custom Audience first via `POST {graph_base}/{ver}/{ad_id}/customaudiences` with body `{"name": <target.audience_name or default "OE Audience">, "subtype": "CUSTOM", "customer_file_source": "USER_PROVIDED_ONLY"}` (Bearer header, JSON body). Parse `"id"` string from JSON (`body["id"]` string or number → string). On error → `Err(map_meta_error(...))`. If still no id → `Err(ProviderError::Permanent { reason: "audience_create_failed", ... })`. Set `target_updates = json!({"audience_id": created_id})` and use `created_id` for subsequent upload.
- Identifier schema & payload rows:
  - Schema selection:
    - Determine `schema` from `batch.target.identifier_priority` (array of `"email"`, `"phone"`, `"external_id"`) default `["email","phone","external_id"]` — for Custom Audiences API pick ONE schema per `/{audience_id}/users` call (`EMAIL_SHA256`, `PHONE_SHA256`, or `EXTERN_ID`) because `payload.schema` is a single string per call (or multi-key array — keep single-key cleanest & most compatible!). Choose primary kind = first item of `identifier_priority` for which AT LEAST ONE user has that identifier (`email` → `EMAIL_SHA256`, `phone` → `PHONE_SHA256`, `external_id` → `EXTERN_ID`); group users by their first available identifier in `identifier_priority` order so users missing email fall back to phone (`PHONE_SHA256` group) rather than being dropped — OR simpler & exact: build groups by schema (`EMAIL_SHA256`, `PHONE_SHA256`, `EXTERN_ID`) where each user contributes their best identifier in priority order, then send one `payload` call per non-empty group (max 3 groups). Grouping per schema is clean and avoids dropping phone-only users! Do that.
  - `payload.data` = array of rows: Meta docs show `[["<hash>"], ["<hash>"]]` (each user row an array of 1 hash for single-key schema, or string in `data`? Context7 doc shows `data: [["<HASHED_DATA>"], ...]` array-of-arrays — use array of single-element arrays `json!([[hash]])` — matches official doc example!).
  - Remove groups with zero valid hashes: note `skipped` count (users with no usable identifier).
- Endpoints per group:
  - `AudienceOp::Add` → `POST {graph_base}/{ver}/{audience_id}/users` JSON body:
    `{"payload": {"schema": schema_str, "data": rows}, "session": {"session_id": <batch.session_id or deterministic derived positive i64 from hash>, "estimated_num_total": <batch.estimated_total max rows len>, "batch_seq": <batch.batch_seq max 1>, "last_batch_flag": <batch.last_batch_flag>}}`
    (Use `batch.session_id` if Some, else generate a positive 63-bit session id from current time millis so session_id is int64 positive; `batch_seq` from `batch.batch_seq` — for delta single-user/batch groups with multiple schema groups in one call, increment `batch_seq` per group request and set `last_batch_flag = true` only on final group request!).
  - `AudienceOp::Remove` → `DELETE {graph_base}/{ver}/{audience_id}/users` JSON body `{"payload": {"schema": schema_str, "data": rows}}` (session optional on delete — omit session for DELETE which Meta docs use, or include payload only).
  - `AudienceOp::Replace` → `POST {graph_base}/{ver}/{audience_id}/usersreplace` JSON body `{"session": {...session with batch_seq and last_batch_flag...}, "payload": {"schema": schema_str, "data": rows}}` — for multi-group replace, each group is its own replace? Careful: `usersreplace` replaces ENTIRE audience on first session! If users split across multiple schema groups, calling `usersreplace` for group 2 would wipe group 1! Solution: for `Replace` do `POST /{audience_id}/usersreplace` ONCE for the primary/first non-empty group with `session.last_batch_flag = (only one group)` — or cleaner: for `Replace` use single schema only (first identifier kind in `identifier_priority` that has data) via `usersreplace` (documented full-replace semantics), and only do multi-group chunking for `Add`/`Remove`! Keep `Replace` to one schema group — clean and never wipes previous group!
  - `usersreplace` response from Meta may include `session_id` / `session` — capture `reply` ref.
- Aggregate `BatchOutcome` across group HTTP calls:
  - `item_count` = `batch.users.len()` (`i32`), `success_count` = sum of users in groups that succeeded, `failed_count` = `item_count - success_count`.
  - Each failed group increments failure counter keyed by `{reason, retriable}` (from `ProviderError`: auth_invalid → reason `"auth_invalid"`, retriable false — AND if ANY group returns auth_invalid error and NO groups succeeded, return `Err(ProviderError::Permanent { auth_invalid: true, ... })` immediately so engine marks connection `needs_attention` and pauses flows! If partial auth failure rare, still return Err auth_invalid on auth_invalid — auth failure means token broken for all subsequent groups too, so **on `ProviderError::Permanent { auth_invalid: true, .. }` abort remaining groups and return `Err(e)` immediately**; on `Retryable` error: record group failure retriable true — if ALL groups failed and `success_count == 0` return `Err(e)` so engine's retry/backoff handles whole batch cleanly; if some succeeded return `Ok(BatchOutcome)` partial with `failure_summary` entries!).
  - `provider_ref`: session id string (`format!("session:{session_id}")`) or Meta response id.
  - `request_preview`: `{"method": "POST", "endpoint": safe_url_no_query(url), "schema": schema_used_or_first, "rows_in_batch": users.len(), "sample_hashes": first 2 hashes (hash strings are non-reversible — showing 2 full hashes or 16-char prefix is safe; show first 16 chars + "…" for compactness)}` — never plaintext email/phone.
  - `response_preview`: `common::capture_json(&last_reply.capture)` — `capture.body` already redacted.

### `send_events(client, batch: &EventBatch)` — Meta Conversions API
- `pixel_id` = `target.pixel_id` (non-empty string) else `conn_config.pixel_id` — if neither → `Err(ProviderError::Config("meta pixel_id required for event_forward"))`.
- Build `data` array of event JSON objects (max 1,000 per HTTP request — engine sends ≤200, but sub-chunk defensively at 1,000 inside `meta.rs`):
  - `event_name`: `ev.event_name`
  - `event_time`: `ev.occurred_at.timestamp()` (unix seconds i64 — integer)
  - `event_id`: `ev.event_id` (string — always include for deduplication!)
  - `action_source`: `target.action_source` non-empty string else `"website"`
  - `event_source_url`: from `ev.event_source_url` or `ev.properties.event_source_url` string if non-empty (optional key, omit when None)
  - `user_data`: build object:
    - `em`: array of 1 hashed normalized email (`[sha256_hex(normalize_email(email))]`) if user has email
    - `ph`: array of 1 hashed digits-only phone if user has phone
    - `external_id`: array of 1 `sha256_hex(external_id.trim())` if external_id non-empty (or `external_id` fallback from `properties.external_id`? Use `user.external_id` — plus if `user_data` ends up completely empty (no `em`, `ph`, `external_id`, `fbc`, `fbp`, `client_ip_address`, `client_user_agent`), Meta rejects event with missing user_data — handle: omit invalid event from batch and count in `failure_summary` `{"reason":"no_user_identifier","count":n,"retriable":false}` — do NOT send invalid empty user_data that fails whole batch! Meta CAPI docs: if one event in batch invalid, whole batch returns error — pre-filtering events without any user_data keeps valid events flowing!).
    - `fbc`: from `ev.properties.fbc` or `ev.extra.fbc` string if non-empty (string, NOT array)
    - `fbp`: from `ev.properties.fbp` or `ev.extra.fbp` string if non-empty
    - `client_ip_address`: from `ev.ip_address` or `ev.properties.ip_address` or `ev.extra.ip_address` string if non-empty
    - `client_user_agent`: from `ev.user_agent` or `ev.properties.user_agent` or `ev.extra.user_agent` string if non-empty
  - `custom_data`: build object from `target.param_mapping` (`{from_prop_key: to_custom_data_key}` — for each `(from, to)` if `ev.properties[from]` exists and is scalar, insert `custom_data[to] = ev.properties[from]`). ALSO default pass-through if `param_mapping` absent/empty: include `value` (number or string), `currency` (string — Meta expects uppercase 3-letter ISO currency, uppercase string via `.to_uppercase()` if len==3 else as-is), `content_ids` (array of strings or string), `content_type` (string), `order_id` (string) when present in `ev.properties` (NEVER pass `email`, `phone`, `password`, `token`, `secret` into `custom_data` — always filter destination custom_data keys against PII names too, and skip source keys containing `email`/`phone`/`token`/`secret`/`password` even if mapped!). Exclude `value` non-numeric strings? Pass `value` as-is if JSON number, else if string parseable f64 convert to number.
- Request body: `{"data": [...]}` plus `"test_event_code": <target.test_event_code string>` when `target.test_event_code` non-empty!
- `POST {graph_base}/{ver}/{pixel_id}/events` with Bearer header and `Content-Type: application/json`.
- On `reply.ok` (200..300): parse `{"fbtrace_id": ..., "received": n, "messages": [...]}` — `messages` array in Meta CAPI 200 response can contain warnings; if `messages` non-empty put brief note in failure_summary? Keep `success_count` = events count in that batch, `provider_ref` = `fbtrace_id` (string) or last `fbtrace_id`, detail recorded in `response_preview` (`capture_json` already holds truncated redacted body).
- On failure: use `map_meta_error` (`code == 190` / 401 / `OAuthException` → auth_invalid → return `Err(Permanent{auth_invalid:true})` immediately so connection marked `needs_attention`). If sub-chunk fails with `Retryable` → return `Err(Retryable)` when `success_count == 0`, else partial `BatchOutcome` with `retriable: true` failure_summary.
- `request_preview`: `{"method":"POST", "endpoint": safe_url_no_query(url), "event_count": data.len(), "test_event_code_set": !test_event_code_empty, "sample_event": first built event JSON (already only hashed identifiers — safe to include one full hashed sample!)}` — verify no access_token anywhere in preview.

### Other 3 functions (`send_records`, `send_notification`)
- Return `Err(ProviderError::Config("unsupported_capability:record_sync".into()))` and `"unsupported_capability:notification"` respectively.

## Rules
- Do NOT run `cargo test`, full builds, or edit any other file. You may run one `cargo check -p open-engage-connectors` at the end (ignore errors in other provider files — only fix errors in `meta.rs`).
- You MAY add `#[cfg(test)] mod tests` inside `meta.rs` testing pure builders/classification (hashing vectors, payload shaping) — write them well; do NOT run `cargo test`.
- Clippy denies `unwrap`/`expect`/`panic`/`todo!`. Run `rustfmt --edition 2021 crates/connectors/src/providers/meta.rs` when done.
- Report in `worker_done`: endpoints implemented, pure tests added, `cargo check` result for your file, any notes.

Placement: this machine (local), local workspace shared with coordinator and swarm.

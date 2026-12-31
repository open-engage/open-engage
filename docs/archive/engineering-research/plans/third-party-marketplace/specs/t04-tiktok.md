# t04 — TikTok connector adapter (DMP Custom Audiences + Pixel Track Events API)

Worker **t04**. Implement TikTok for Business integration in `crates/connectors/src/providers/tiktok.rs`. `t01` already created `common.rs` and a stub `tiktok.rs` with exact signatures.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §2 types/helpers and §7 `tiktok` `target` fields.
2. `docs/plans/third-party-marketplace/PLAN.md` — TikTok research section (source-verified SDK details).
3. `crates/connectors/src/providers/common.rs` (`multipart_file_body`, `md5_hex`, `sha256_hex`, `normalize_email`, `normalize_phone_digits`, `execute_request`, `HttpRequestSpec`) and `crates/connectors/src/twilio.rs` for style.

## You may edit (ONLY this one file)
- `crates/connectors/src/providers/tiktok.rs`

Do NOT touch any other file or `Cargo.toml` (reqwest `multipart` feature is NOT enabled — always use `pcommon::multipart_file_body` for file upload!).

## Verified TikTok Business API v1.3 facts (verified via Context7 `read-code` of official TikTok SDK `attribute_map` and API paths)
- Base URL: `base` = `common::env_base_url("OPENENGAGE_TIKTOK_BASE_URL", "https://business-api.tiktok.com/open_api")`. Paths below append `/v1.3/...` to `base` (so default is `https://business-api.tiktok.com/open_api/v1.3/...` and env override works cleanly with local mock server `http://127.0.0.1:PORT` or `http://127.0.0.1:PORT/open_api`).
- **Auth header**: `Access-Token: <access_token>` (NOT `Authorization: Bearer`). Also `Content-Type: application/json` on JSON calls. Accept `Access-Token` from `credentials.access_token` (fallback `credentials.token`) — if missing → `Err(ProviderError::Config("tiktok access_token is required"))`.
- **Envelope**: TikTok returns HTTP 200 with JSON body `{"code": 0, "message": "OK", "data": {...}, "request_id": "..."}` — **`code == 0` is required for success**; `code != 0` is an error even on HTTP 200!
  - Envelope helper `fn tiktok_envelope_error(reply: &common::HttpReply, access_token: &str) -> Option<ProviderError>` returns `None` when `reply.ok` AND parsed JSON `code` == 0 (`code` as i64/u64 == 0). Otherwise returns `Some(classified_error)`:
    - If `!reply.ok` → `classify_http_error(reply.status, reply.retry_after.as_deref(), &reply.body, &secrets)` (401/403 already → `auth_invalid`).
    - If HTTP 2xx and `code != 0` (or body unparseable JSON on HTTP 200 — treat unparseable body as `Err(Permanent { reason: "invalid_response", message: "unparseable provider response" })`): build `msg` = JSON `message` string (redacted of `access_token` via `pcommon::redact_secrets`, max 400 chars) with code number:
      - Auth errors: `code` in `[40103, 40105, 40106, 40107, 40108]` OR lowercased `msg` contains `"access token"` and (`"invalid"`, `"expired"`, `"unauthorized"`, or `"not exist"`) → `ProviderError::Permanent { status: Some(reply.status), reason: "auth_invalid", message: format!("tiktok code {code}: {msg}"), auth_invalid: true }`.
      - Rate limit: `code` in `[40100, 40002, 40001]` or lowercased `msg` contains `"rate limit"`/`"too many"` → `ProviderError::Retryable { status: Some(reply.status), message: format!("tiktok code {code}: {msg}"), retry_after_secs: reply.retry_after.as_deref().and_then(|s| s.trim().parse().ok()) }`.
      - Min-size constraint: lowercased `msg` contains `"1,000"` or `"1000"` → `ProviderError::Permanent { status: Some(reply.status), reason: "audience_min_size", message: format!("TikTok audience minimum is 1,000 users: {msg}"), auth_invalid: false }` (non-retriable!).
      - Other `code != 0` → `ProviderError::Permanent { status: Some(reply.status), reason: "provider_error", message: format!("tiktok code {code}: {msg}"), auth_invalid: false }`.
- **Secret redaction**: pass `secrets = &[access_token]` to `execute_request` on every call so `capture` and any echoed strings redact the token. NEVER include `access_token` header value or URL with secrets in previews/errors.

## JSON field names for DMP (source-verified `attribute_map` from `custom_audience_update_body.py`)
- Update body JSON keys are **snake_case**: `advertiser_id`, `custom_audience_id`, `action`, `file_paths` (NOT camelCase — earlier portal example had camelCase, SDK `attribute_map` proves snake_case on REST!). Also `calculate_type` and `custom_audience_name` snake_case on create (`attribute_map` in `custom_audience_create_body.py` is snake_case too — `advertiser_id`, `custom_audience_name`, `calculate_type`, `file_paths`). Optional fields like `retention_in_days` omit.
- Multipart file upload form field names (verified SDK): `advertiser_id`, `calculate_type`, `file_name`, `file_signature`, and file part field name **`file`**. Header `Access-Token` + Content-Type from `multipart_file_body`.

## Exact functions

### `test_connection(client, conn_config, credentials)`
- Resolve `access_token` (required).
- Resolve `advertiser_id` from `conn_config.advertiser_id` (string — also accept number as string) else `conn_config.advertiser_ids[0]` (first element of array, string or number → string).
- If `advertiser_id` present:
  - `GET {base}/v1.3/advertiser/info/?advertiser_ids=[{advertiser_id}]` — `advertiser_ids` query param: JSON array string e.g. `advertiser_ids=%5B%227291840012%22%5D` — build URL with `reqwest::Url::parse(&format!("{base}/v1.3/advertiser/info/"))` and `.query_pairs_mut().append_pair("advertiser_ids", &format!("[\"{}\"]", advertiser_id))` (encode numeric-safe advertiser id: keep only `[0-9A-Za-z_-]` chars for id). Header `Access-Token`.
  - On envelope success (`code == 0`): extract `data.list` array first element `name` (string optional) → return `Ok(TestOutcome { ok: true, latency_ms, detail: format!("Advertiser {advertiser_id} accessible{}", name.map(|n| format!(" ({n})")).unwrap_or_default()), provider_ref: Some(advertiser_id), new_credentials: None })`.
  - On `Some(err)` from `tiktok_envelope_error` → `Err(err)`.
- If `advertiser_id` empty: return `Err(ProviderError::Config("advertiser_id is required in connection settings (Step 1/2) to test TikTok".into()))`.

### `test_target(client, target, conn_config, credentials)` (non-destructive)
- `access_token` and `advertiser_id` (`target.advertiser_id` non-empty string || `conn_config.advertiser_id` || `conn_config.advertiser_ids[0]`) required — missing `advertiser_id` → `Err(Config("advertiser_id is required for TikTok flows"))`.
- Determine flow kind heuristically from `target`: Events flow has `pixel_code` (in `target` or `conn_config`) and NO `audience_id`/`audience_name`? Ambiguity possible if pixel_code set on connection while flow is audience_sync. Better heuristic:
  - If `target.audience_id` non-empty → GET custom audience:
    `GET {base}/v1.3/dmp/custom_audience/get/` with query pairs `advertiser_id` = advertiser_id, `custom_audience_ids` = audience_id (single value — verified `collection_formats` `multi` accepts repeated or single value, single value `custom_audience_ids=<id>` works for one id) and header `Access-Token`. Verify envelope success and `data.list` non-empty (if `data.list` empty or missing but code==0, treat as `Permanent { reason: "audience_not_found", message: "Custom audience not found for this advertiser" }`). Return `TestOutcome` with audience `name`/`audience_name` from `data.list[0]` and `provider_ref = Some(audience_id)`.
  - Else if `target.audience_name` non-empty OR (`target.pixel_code` is None and `conn_config.pixel_code` is None) → new audience flow: verify advertiser reachable via same `advertiser/info/` call (proves token + advertiser valid; return detail `"Advertiser reachable — new TikTok Custom Audience will be created on first sync"`). Also include detail note `"TikTok requires 1,000+ users after updates"` — put helpful note in `detail`.
  - Else (event flow — `target.pixel_code` or `conn_config.pixel_code` set and `audience_name` empty and `audience_id` empty):
    - Verify advertiser reachable via `advertiser/info/` (safe non-posting check — NEVER send a test conversion to live pixel during non-destructive `test_target`!). Return `Ok(TestOutcome { ok: true, detail: format!("TikTok token & advertiser verified for pixel {}", pixel_code), provider_ref: Some(pixel_code), new_credentials: None })`.
    - Note: `send_test_event: true` (explicit button) for TikTok is not called by HTTP test handler (CONTRACTS only special-cases Meta & Slack for `send_test_event: true` — TikTok flow test stays non-destructive).

### `send_audience(client, batch: &AudienceBatch)`
- `advertiser_id` = `target.advertiser_id` non-empty || `conn_config.advertiser_id` || `conn_config.advertiser_ids[0]` — required.
- `calculate_type`:
  - `target.calculate_type` if `"EMAIL_SHA256"` or `"PHONE_SHA256"` → use it.
  - Else look at `target.identifier_priority` first item: `"phone"` → `"PHONE_SHA256"` else `"EMAIL_SHA256"` (default `EMAIL_SHA256`).
- Build hash file content:
  - For each `user` in `&batch.users`:
    - If `calculate_type == "EMAIL_SHA256"`: `user.email` (non-empty after trim) → `pcommon::normalize_email(email)` → `pcommon::sha256_hex(...)`.
    - Else `PHONE_SHA256`: `user.phone` → `pcommon::normalize_phone_digits` (non-empty after digits filter) → `pcommon::sha256_hex(...)`.
    - Collect unique hashes in a `std::collections::HashSet<String>` (also preserve order via `Vec` + `HashSet` dedupe or just BTreeSet `std::collections::BTreeSet<String>` — BTreeSet dedupes & sorts deterministically so file signature deterministic!). Skip users missing that identifier (`skipped` count).
  - If hashes empty → return `Ok(BatchOutcome { status_code: 200, provider_ref: None, item_count: batch.users.len(), success_count: 0, failed_count: 0, failure_summary: json!([{"reason":"no_matching_identifier","count": skipped,"retriable":false}]), request_preview: json!({"provider":"tiktok","note":"no users with required identifier"}), response_preview: json!({}), target_updates: json!({}), new_credentials: None })` — never upload an empty file to TikTok. (`item_count` input count, `success_count=0`, `failed_count=0` → engine `failed_count == 0` marks `delivered` — better set `item_count = 0` when nothing uploaded? Engine status rule uses `failed_count == 0` → `delivered`, and UI shows `item_count` & `success_count` — set `item_count = 0`, `success_count = 0`, `failed_count = 0`, and `failure_summary` has the `no_matching_identifier` informational note? If `failure_summary` non-empty UI shows count as failure reason — clear enough! Keep `item_count = batch.users.len()`, `success_count = 0`, `failed_count = 0` so no false failure status and summary records skip count.)
- Build file bytes: hashes joined by `\n` + final `\n` (`hashes.iter().map(String::as_str).collect::<Vec<_>>().join("\n") + "\n"` into bytes).
- `file_name` = `format!("oe_audience_{}.txt", batch.batch_seq.max(1))` (safe ASCII).
- `file_signature` = `pcommon::md5_hex(&file_bytes)`.
- Boundary = `format!("----OpenEngageBoundary{:x}", chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default().unsigned_abs())` (deterministic prefix + random/timestamp suffix — no unwrap! `timestamp_millis()` unsigned cast `as u128` formatted `{:x}` is simplest: `format!("----OpenEngageBoundary{:x}{:x}", ...)` — avoid `unwrap_or_default` on Option<i64> is fine too — `unwrap_or_default()` allowed).
- Build multipart with text fields:
  `&[("advertiser_id", advertiser_id.as_str()), ("calculate_type", calculate_type), ("file_name", file_name.as_str()), ("file_signature", file_signature.as_str())]`
  file field `"file"`, file name `file_name.as_str()`, bytes `&file_bytes`.
  `POST {base}/v1.3/dmp/custom_audience/file/upload/` with headers `[("Access-Token", access_token.to_string())]`, `content_type: Some(multipart_content_type)` (from `multipart_file_body` return — `multipart_file_body` returns `(content_type_header_value, body_bytes)` — pass `Some(ct_header)` to `HttpRequestSpec.content_type` and leave `Content-Type` out of `headers` so `execute_request` sets it!). Check `execute_request` implementation in `common.rs` to be sure how `content_type` param applies (read it — `t01` sets header from `spec.content_type`).
- Check upload envelope (`tiktok_envelope_error`) → on Err return `Err(e)`. Extract `file_path`:
  `body_json["data"]["file_path"]` string (also accept `body_json["data"]["filePath"]` string fallback; also if `data` is array take `data[0]["file_path"]` — defensive but clean). Missing `file_path` → `Err(Permanent { reason: "upload_failed", message: "TikTok file upload returned no file_path", ... })`.
- Then create OR update:
  - If `target.audience_id` non-empty (`audience_id` string):
    - `action` = match `batch.op` { `Add` → `"APPEND"`, `Remove` → `"REMOVE"`, `Replace` → `"REPLACE"` }.
    - `POST {base}/v1.3/dmp/custom_audience/update/` JSON snake_case:
      `{"advertiser_id": advertiser_id, "custom_audience_id": audience_id, "file_paths": [file_path], "action": action}`
    - Check envelope → on Err return `Err(e)`. `target_updates = json!({})`.
  - Else create:
    - `name` = `target.audience_name` non-empty string (truncate to 128 chars on char boundary via `.chars().take(128).collect::<String>()`) else `format!("OE Audience {}", &audience_or_hash_short)` (default `"OE Custom Audience"` + first 8 chars of `sha256_hex` of file bytes so unique per first batch without colliding with existing names!). `custom_audience_name` max 128 chars.
    - `POST {base}/v1.3/dmp/custom_audience/create/` JSON snake_case:
      `{"advertiser_id": advertiser_id, "custom_audience_name": name, "calculate_type": calculate_type, "file_paths": [file_path]}`
    - Check envelope → on Err return `Err(e)`. Extract `data.audience_id` (string or number → string; helper `fn json_id_str(v: &Value) -> Option<String>` handling `as_str()` and `as_u64`/`as_i64`). Missing `audience_id` → `Err(Permanent { reason: "create_failed", ... })`.
    - `target_updates = json!({"audience_id": created_audience_id})`.
- Return `BatchOutcome`:
  - `status_code` = last HTTP status (200)
  - `provider_ref` = `Some(format!("file:{}", file_path))` (or audience id — `provider_ref` can be `audience_id` on create or `format!("tiktok:{}", file_path)` — use `audience_id` if created else `file_path`; both helpful — use `provider_ref: Some(format!("{}:{}", if created {"aud"} else {"file"}, ref_str))`).
  - `item_count` = `batch.users.len()`, `success_count` = unique hashes uploaded count (`hashes.len() as i32` — capped at item_count), `failed_count` = `skipped` (`item_count - success_count`? Careful: dedupe of identical emails across two profiles shouldn't count as failure — set `success_count = batch.users.len() as i32 - skipped` (users who HAD the required identifier) and `failed_count = skipped`? If `failed_count > 0` with `retriable: false` and `success_count > 0` → engine marks `"partial"` — showing skipped-missing-email users as partial is accurate & informative (`missing_email` skip reason!). Let's do: `success_count = submitted_users_count` (users with that identifier, before dedupe), `failed_count = skipped` and `failure_summary` includes `{"reason":"missing_identifier","count":skipped,"retriable":false}` when `skipped > 0` — sum matches `failed_count`! (Engine rule: `failed_count > 0 && success_count == 0` only fails batch when all users missing identifier AND reason `missing_identifier` has `retriable: false` — then engine marks `"dead"` — hmm, all users missing identifier being marked `dead` is slightly harsh but visible; for the special zero-hashes early return we set `failed_count: 0` so early return stays `delivered` — consistent.) For non-empty uploads with `skipped` set `success_count` and `failed_count` as above with `retriable: false` — engine marks `partial` (not retried, visible in UI). Good!
  - `request_preview`: `{"endpoint": safe_url_no_query(url), "calculate_type": calculate_type, "action": action_or_create, "hash_count": hashes.len(), "file_signature_md5": file_signature, "sample_hashes": hashes.iter().take(2).map(|h| format!("{}…", &h[..16])).collect::<Vec<_>>()}` — never plaintext PII, never `Access-Token`.
  - `response_preview`: `pcommon::capture_json(&last_reply.capture)` (contains redacted `code`/`message`/`data` — note TikTok response has no access_token).
  - `target_updates`, `new_credentials: None`.

### `send_events(client, batch: &EventBatch)` — TikTok Events API (`POST /open_api/v1.3/pixel/track/`)
Source-verified from `event_callback_api.py` and `PixelTrackBody.md`:
- ONE HTTP request per event: body is a **single JSON object** (`PixelTrackBody`), NOT an array and NOT `{data: [...]}`!
- `pixel_code` = `target.pixel_code` non-empty string else `conn_config.pixel_code` — required else `Err(Config("pixel_code is required for TikTok event_forward"))`.
- For each `ev` in `&batch.events`:
  - `body` = JSON object:
    - `"pixel_code"`: pixel_code
    - `"event"`: `ev.event_name` (already mapped by engine via `map_event_name`)
    - `"event_id"`: `ev.event_id` (string)
    - `"timestamp"`: `ev.occurred_at.to_rfc3339()` (ISO 8601 string — matches `PixelTrackBody.md` `"ISO 8601 format"`)
    - `"context"`: `{"user": user_obj}` where `user_obj` has (only keys present with non-empty values):
      - `"email"`: `sha256_hex(normalize_email(email))` (hashed! `PixelContextUser` docs explicitly say client-side SHA-256)
      - `"phone_number"`: `sha256_hex(normalize_phone_digits(phone))` (hashed!)
      - `"external_id"`: `sha256_hex(external_id.trim())` (hashed per `PixelContextUser` doc!)
      - `"ttp"`: raw `ttp` cookie value from `ev.properties.ttp` or `ev.extra.ttp` (string, NOT hashed)
      Include `"context"` only if `user_obj` non-empty.
    - `"properties"`: build JSON object:
      - From `target.param_mapping` (`{from_prop: to_prop}`): for each mapping if `ev.properties[from]` is scalar (string/number/bool) and `from`/`to` don't contain PII/secret names (`email`, `phone`, `password`, `token`, `secret`), insert `properties[to] = value` (numbers stay numbers!). Never map source keys named `email` or `phone` into `properties`.
      - Also pass `value` (as number if numeric string/number) and `currency` (string) from `ev.properties` when present and not already set by mapping. Never include `email` or `phone` inside `properties`.
      Include `"properties"` only if non-empty.
  - POST to `{base}/v1.3/pixel/track/` with header `Access-Token`, `Content-Type: application/json`, `body: serde_json::to_vec(&body)`.
  - Check envelope `tiktok_envelope_error`:
    - If auth_invalid → count auth failure; since token is invalid for all events, **abort loop immediately and return `Err(e)`** so engine pauses flows (`mark_connection_auth_failed`).
    - Other errors → record failure count into failure buckets keyed by `(reason, retriable)` and keep going (or if `Retryable` and `success_count == 0` and it's a rate limit/network-wide failure, still finish remaining or break? Keep looping for all `events` (batch size is only 20) accumulating `retryable` failures — simpler and deterministic).
- Aggregate into `BatchOutcome`:
  - `item_count` = `batch.events.len()` (`i32`), `success_count` = successful events count, `failed_count` = `item_count - success_count`.
  - `failure_summary` = array of `{"reason": reason, "count": count, "retriable": retriable}` from accumulated buckets (sum of `count` == `failed_count`).
  - `status_code` = last HTTP status (200 if all ok), `provider_ref` = first successful `request_id` from response body `request_id` if present else `None`.
  - `request_preview` = `{"endpoint": safe_url_no_query(last_url), "event_count": batch.events.len(), "sample_event": first_sent_body_or_first_body}` (sample body contains only hashed user fields — verify no raw email/phone!).
  - `response_preview` = capture_json of last reply.
  - `target_updates = json!({})`, `new_credentials: None`.
- Note: for single-event `send_events` (engine sends 1 per job) if it fails with `Retryable` → `Ok(BatchOutcome)` with `success_count=0, failed_count=1, failure_summary=[{"reason": msg, "count": 1, "retriable": true}]` → engine sees `failed_count > 0 && success_count == 0` and checks `retriable: true` in `failure_summary` → triggers retry path! Make sure `failure_summary` `reason` string is short & stable (e.g. `"retryable_provider_error"` or short reason tag like `"rate_limited"`/`"network_error"` rather than full 300-char message — put short tag in `"reason"` and full detail in `last_error` via engine or response_preview! CONTRACTS `failure_summary` schema is `{reason, count, retriable}` — use short snake_case reason tags like `"rate_limited"`, `"retryable_error"`, `"invalid_request"`, `"audience_min_size"`, `"missing_identifier"`, `"auth_invalid"` so UI grouping looks clean like Stitch (`rate_limit_exceeded`, `invalid_access_token`, `invalid_property_format`)! Great — use clean short reason tags for `failure_summary[].reason`!). Apply clean reason tags in Meta/Google too (in `meta.rs`/`google_ads.rs` you used short tags mostly — fine).

### Other functions
- `send_records` and `send_notification` → `Err(ProviderError::Config("unsupported_capability:record_sync"/"notification"))`.

## Rules
- Edit ONLY `crates/connectors/src/providers/tiktok.rs`. Do NOT run `cargo test` or full builds. One `cargo check -p open-engage-connectors` optional at end (ignore other files' WIP errors).
- Optional `#[cfg(test)] mod tests` in `tiktok.rs` testing pure helpers (`tiktok_envelope_error` mapping codes 40105 → auth_invalid, 40100 → retryable, min size message → audience_min_size; hash content building & snake_case bodies) — write clean tests, do NOT run them.
- Never `.unwrap()`, `.expect()`, `panic!`, `todo!`.
- Run `rustfmt --edition 2021 crates/connectors/src/providers/tiktok.rs`. Report summary in `worker_done`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

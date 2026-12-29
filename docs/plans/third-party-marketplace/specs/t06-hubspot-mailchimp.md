# t06 — HubSpot CRM (Contact upsert) and Mailchimp (List member sync) adapters

Worker **t06**. Implement `hubspot.rs` and `mailchimp.rs` in `crates/connectors/src/providers/`. `t01` wrote `common.rs` and compiling stubs with exact signatures.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §2 types/helpers and §7 `target` fields + field mapping direction convention (`source → destination` for `field_mappings` and `merge_fields`).
2. `docs/plans/third-party-marketplace/PLAN.md` — HubSpot and Mailchimp research rows.
3. `crates/connectors/src/providers/common.rs` and stubs `hubspot.rs`, `mailchimp.rs`. Also check `crates/connectors/Cargo.toml` for `base64` (yes — `base64 = { workspace = true }` is already a dependency of `open-engage-connectors`).

## You may edit (ONLY these two files)
- `crates/connectors/src/providers/hubspot.rs`
- `crates/connectors/src/providers/mailchimp.rs`

Do NOT edit any other file or `Cargo.toml`. Never `.unwrap()`, `.expect()`, `panic!`, `todo!`.

---

## A. `hubspot.rs` — HubSpot CRM Contact Batch Upsert

Verified facts:
- Auth: Private App token `Authorization: Bearer <token>` where token = `credentials.access_token` (fallback `credentials.api_key`) — non-empty else `Err(Config("hubspot private app token (access_token) is required"))`.
- Base URL: `hub_base` = `pcommon::env_base_url("OPENENGAGE_HUBSPOT_BASE_URL", "https://api.hubapi.com")`.
- API version path segment: `ver` = `conn_config.api_version` non-empty string (validated `[A-Za-z0-9-]` chars only) else `"v3"` (so paths `/crm/v3/objects/contacts/...`; docs latest also show `2026-09` — configurable via `api_version`). Default path `format!("{hub_base}/crm/{ver}/objects/contacts")`.
- Batch upsert endpoint: `POST {base_crm}/contacts/batch/upsert` (`POST {hub_base}/crm/{ver}/objects/contacts/batch/upsert`) with `Content-Type: application/json` JSON body:
  ```json
  {
    "inputs": [
      { "idProperty": "email", "id": "<email>", "properties": { "firstname": "...", "lastname": "..." } }
    ]
  }
  ```
  Max **100** `inputs` per request (sub-chunk `.chunks(100)` defensively).
  Note from docs: `idProperty: "email"` partial upsert not supported — properties not included are simply not updated; send all mapped properties present for that contact (don't send empty/null values in `properties` except values explicitly present in `default_properties` which user explicitly configured).
- Error classification (`fn hubspot_error(reply: &common::HttpReply, secrets: &[&str]) -> ProviderError`):
  - Parse JSON `{ "status": "error", "message": "...", "category": "...", "errors": [{"message": "...", "code": "..."}] }` or generic `message` / `error`. Redact secrets via `redact_secrets`, cap message 400 chars, append first error `code` if present for helpful `reason`.
  - HTTP 401 → `Permanent { auth_invalid: true, reason: "auth_invalid", ... }`; HTTP 403 → `Permanent { auth_invalid: false, reason: "missing_scope", message: format!("HubSpot permission denied (check crm.objects.contacts write scope): {msg}"), status: Some(403) }` (`category == "FORBIDDEN"` same handling — keep `auth_invalid: false` on 403 so missing scope is surfaced as scope issue).
  - HTTP 429 or `category == "RATE_LIMITS"` → `Retryable` (`retry_after_secs` from `retry_after` header — HubSpot returns seconds to wait or date; parse u64 seconds else None).
  - HTTP 408 or 5xx → `Retryable`.
  - Other → `Permanent { auth_invalid: false, reason: "invalid_request", ... }`. Also HubSpot batch responses can return HTTP 207 Multi-Status (`status` 207 with `errors` array for partial item errors and `results` for successes — 207 is 2xx so `reply.ok` is true! Parse `results` and `errors` arrays to count successes/failures accurately!). Also HTTP 409 `CONFLICT` for duplicate emails in one batch — treat conflict `duplicate` per-item in `errors` or as non-retriable `Permanent` unless `retryable` — map 409 without `category` to `Permanent` unless `category == "RATE_LIMITS"` (keep 409 non-retryable for HubSpot to avoid hammering duplicate conflicts).
- `properties` building per `UserIdentifiers` (`fn contact_properties(target: &Value, user: &UserIdentifiers) -> Map<String, Value>` — pure helper):
  - Source resolution `fn attr_value(user: &UserIdentifiers, key: &str) -> Option<String>`:
    - `"email"` → `user.email` (trim non-empty) else `user.attributes["email"]` string
    - `"phone"` → `user.phone` (trim non-empty) else `user.attributes["phone"]` string
    - `"user_id"` → `user.user_id`
    - any other key → `user.attributes.get(key)` (string verbatim if non-empty; number or bool via `.to_string()`; skip null/arrays/objects).
  - `field_mappings`: object `{ "<source_attr>": "<hubspot_property>" }` — for each `(from, to)` where `to` is non-empty HubSpot property name (alphanumeric/underscore/dot max 100 chars — filter `to` chars to safe property-name subset or use as-is if matches `^[A-Za-z0-9_.]+$` — validate with simple char check to avoid injection of weird JSON keys — JSON keys are safe anyway, just cap `to` length ≤ 100 and skip empty), set `properties[to] = json!(attr_value(user, from))` when `attr_value` returns Some. Do NOT log values.
  - Also apply `default_properties` object (`{ "<hubspot_property>": "<string value>" }` — values from `default_properties` inserted as strings, keys validated same way, max 50 properties total per contact).
  - Never auto-map `email`/`phone` into arbitrary HubSpot fields unless explicitly in `field_mappings`/`default_properties` — except `id` below.
- `test_connection(client, conn_config, credentials)`:
  - `GET {hub_base}/crm/{ver}/objects/contacts?limit=1` with Bearer header (read-only!). Measure `latency_ms`.
  - On HTTP 2xx → `Ok(TestOutcome { ok: true, latency_ms, detail: format!("HubSpot private app token valid ({} contacts sampled)", body.results.len() or 0 — phrase as "HubSpot CRM contacts API reachable (portal OK)"), provider_ref: body.results[0].id string optional or None, new_credentials: None })`.
  - Else → `Err(hubspot_error(&reply, &secrets))`.
- `test_target(client, target, conn_config, credentials)`:
  - Verify token via same `GET .../contacts?limit=1` call (proves `crm.objects.contacts` read scope; if target uses `id_property` non-email custom property we can note in detail `"Contact upsert by {id_property} — custom unique property must exist in HubSpot"`).
  - Return `Ok(TestOutcome { ok: true, detail: format!("HubSpot token verified for contact upsert (idProperty: {id_prop}); dry run only"), provider_ref: None, new_credentials: None })` on 2xx; `Err(hubspot_error(...))` on failure. Never write contacts during `test_target`.
- `send_records(client, batch: &RecordBatch)`:
  - `id_property` = `batch.target.id_property` non-empty string default `"email"`.
  - Build inputs from `batch.users`:
    - `id` value = `attr_value(user, id_property)` — for `id_property == "email"` uses normalized email? HubSpot accepts email case-insensitively — use `attr_value` trimmed string; if missing (`None`) skip user and count `skipped_missing_id` with `failure_summary` entry `{"reason":"missing_id_property","count": skipped_missing_id,"retriable":false}` (`failed_count` includes skipped!).
    - `properties` = `contact_properties(&batch.target, user)` — ensure `properties` contains `id_property` when `id_property != "email"` (if `properties` lacks `id_property` add it from `id` value so HubSpot sets the custom unique property on create!).
    - Input JSON: `{"idProperty": id_property, "id": id_val, "properties": properties}`.
  - If `inputs.is_empty()` → return `Ok(BatchOutcome { status_code: 200, provider_ref: None, item_count: batch.users.len(), success_count: 0, failed_count: skipped as i32, failure_summary: json!([{"reason":"missing_id_property","count": skipped,"retriable":false}]), request_preview: json!({"note":"no contacts had id property"}), response_preview: json!({}), target_updates: json!({}), new_credentials: None })` (when `skipped == 0` `failure_summary = json!([])`).
  - Send POST `/contacts/batch/upsert` per ≤100 chunk with Bearer header, JSON body. Pass `secrets = &[token]` to `execute_request`.
  - Handle HTTP response:
    - If `reply.status == 207` (partial success) or (2xx with `errors` non-empty array): parse `results` array length as accepted count for chunk (`success_in_chunk`), count failures from `errors` array length (or `chunk.len() - results.len()` if `results` present) → aggregate into `failure_summary` grouped by `reason` (`code` from `errors[0].code` or `category` e.g. `"CONFLICT"` → reason `"hubspot_conflict"`, retriable false unless message contains `"rate"`/`"try again"`). Extract first `errors[].id` or context optional — do NOT store raw emails in `failure_summary` (`errors[].context` can contain email values — do NOT copy raw `context` into stored fields!). Keep only short reason codes.
    - On full 2xx (200/201) without errors → `success_in_chunk = inputs_in_chunk.len()`, `results` count as `success_in_chunk` (use `results.len()` if `results` array present else chunk len — note batch/upsert returns `results` array of upserted contacts).
    - On non-2xx (and not 207): build `e = hubspot_error(...)` — if `success_count == 0` and chunk is only chunk OR all chunks failed: return `Err(e)` directly so engine handles auth pause / backoff cleanly. If partial across chunks: accumulate chunk's items into failure bucket with `retriable` = `matches!(e, ProviderError::Retryable{..})` and reason tag (`"auth_invalid"` if `e.is_auth_invalid()` → actually auth failure means token broken: abort remaining chunks and return `Err(e)` immediately when `e.is_auth_invalid()`!).
  - Aggregate `BatchOutcome`:
    - `item_count = batch.users.len() as i32`, `failed_count` = sum of all failure bucket counts (including `missing_id_property`), `success_count = (item_count - failed_count).max(0)` (clamp i32 ≥ 0).
    - `provider_ref` = last response `correlationId` header or body `correlationId` string if present else `None` (`reply` capture headers allow-lists `content-type`, `retry-after`, `date`, `server` and `x-*` non-token — `correlationId` header may not be captured — read `body_json.get("correlationId").and_then(as_str)` for `provider_ref`).
    - `request_preview` = `{"method":"POST", "endpoint": safe_url_no_query(&url), "id_property": id_property, "input_count": total_inputs, "sample_property_keys": first contact's properties.keys() sorted up to 20 — keys ONLY, not values, so no PII values leak into preview!}` — extra safe: store property KEYS + `id_property`, never raw contact values in `request_preview`! Good rule for HubSpot CRM previews.
    - `response_preview` = `pcommon::capture_json(&last_reply.capture)` — `capture.body` of HubSpot batch upsert response contains `results` with `"properties"` including email/values (up to 4KB)! **Privacy catch**: `capture_response` truncates body to 4KB but doesn't redact emails inside response JSON — for HubSpot and any CRM responses containing user contact values, **scrub `response_preview.body`**! Build `safe_response_preview` helper (in `hubspot.rs` and reuse pattern in `mailchimp.rs`/`meta` not needed for meta since hashes) that replaces `capture.body` with a compact summary JSON string `format!("{{\"received_results\": {}, \"errors\": {}, \"status\": {}}}", results_count, errors_count, status)` (valid JSON string, zero contact PII!) and sets `body` to that summary — 100% PII-free response previews while keeping HTTP status & headers. Do that for both HubSpot and Mailchimp!
- `send_audience`, `send_events`, `send_notification` → `Err(ProviderError::Config("unsupported_capability:<kind>"))`.

---

## B. `mailchimp.rs` — Mailchimp Marketing API (List Audience sync)

Verified / standard Mailchimp API facts:
- `api_key` from `credentials.api_key` — format `<secret>-<dc>` e.g. `1234abcd-us21`. Non-empty else `Err(Config("mailchimp api_key is required"))`.
- `dc` (server prefix): resolve in order `batch.target.server_prefix` (or `conn_config.server_prefix` on test fns) non-empty → else part after last `-` in `api_key` (`api_key.rsplit_once('-').map(|(_, dc)| dc)` — validate `dc` chars alphanumeric, max 10 chars) → else `Err(Config("could not determine Mailchimp datacenter from api_key (expected format key-us21) or server_prefix"))`.
- Base URL:
  - If `std::env::var("OPENENGAGE_MAILCHIMP_BASE_URL")` set non-empty → use it (trim trailing `/`).
  - Else `format!("https://{dc}.api.mailchimp.com")` (trim trailing `/`).
- Auth header: HTTP Basic `Authorization: Basic <base64>` where base64 = base64 of `"anystring:" + api_key` using `base64::engine::general_purpose::STANDARD` (`use base64::Engine;`). Never log this header value; pass `secrets = &[api_key]` (and base64 encoded credential string!) to `execute_request` so neither plaintext nor base64 form appears in captures!
- Endpoints:
  - `GET {base}/3.0/?fields=account_name,email` — account info (`test_connection`). `fields` query string value `account_name` simple: use `reqwest::Url` `query_pairs_mut` to set `fields = "account_name"`.
  - `GET {base}/3.0/lists/{list_id}?fields=id,name,stats.member_count` — list check (`test_target`). URL path segment `{list_id}`: sanitize `list_id` to `[A-Za-z0-9]` alphanumeric (Mailchimp list IDs are hex alphanumeric — reject or strip anything else: validate `list_id.chars().all(|c| c.is_ascii_alphanumeric()) && !list_id.is_empty()` — if invalid return `Err(Config("invalid Mailchimp list_id"))` — prevents path traversal!).
  - Member hash: subscriber hash = **lowercase hex MD5 of lowercase trimmed email**: `pcommon::md5_hex(pcommon::normalize_email(email).as_bytes())` — `common::md5_hex` returns lowercase hex (verify `t01`'s `md5_hex` returns `hex::encode` lowercase — read `common.rs` to confirm, and ensure output lowercase via `.to_lowercase()` to be safe).
  - Upsert member: `PUT {base}/3.0/lists/{list_id}/members/{subscriber_hash}` JSON:
    ```json
    {
      "email_address": "<normalized email>",
      "status": "subscribed",
      "status_if_new": "<target.status_on_add or 'subscribed'>",
      "merge_fields": { "FNAME": "...", "LNAME": "..." }
    }
    ```
    Note Mailchimp `PUT` upsert docs: for NEW members use `status_if_new`, and `status` for updates — Mailchimp `PUT /lists/{list_id}/members/{hash}` accepts both `status_if_new` and `status` (if you want existing unsubscribed users to re-subscribe vs not: setting `"status": "subscribed"` resubscribes people on sync — respect compliance: default `status` on update to `"subscribed"` only if `target.resubscribe_on_update == true`, else omit `"status"` and only send `"status_if_new"`! Sending `status_if_new` without `status` keeps existing member's current status untouched while setting status for new members — safer default! Let's do: body always has `email_address` and `status_if_new` (`target.status_on_add` in `["subscribed","pending"]` default `"subscribed"`), and ONLY include `"status"` if `target.resubscribe_on_update == true` (set `"status": status_if_new`) — avoids unwanted resubscription of unsubscribed contacts! Include `merge_fields` only when non-empty!).
  - Remove on exit (`AudienceOp::Remove`):
    - If `target.unsubscribe_on_remove` != false (default true): `PUT {base}/3.0/lists/{list_id}/members/{subscriber_hash}` JSON `{"email_address": email_norm, "status": "unsubscribed"}` — keep suppression history (email marketing best practice, never hard-delete on segment exit by default).
    - If `target.unsubscribe_on_remove` == false: `DELETE {base}/3.0/lists/{list_id}/members/{subscriber_hash}` (no body — `body: None`, `content_type: None`). Note Mailchimp DELETE member returns 200 or 204 — both 2xx success; `204` has empty body (don't require JSON on success, just `reply.ok`!).
  - `merge_fields` mapping from `target.merge_fields` (`{ "<profile_attr_key>": "<Mailchimp tag>" }` — source → destination!): for each `(from_attr, tag)` where `tag` non-empty (alphanumeric/underscore, uppercase as given — Mailchimp tags like `FNAME`, `LNAME` — keep tag uppercase via `.to_uppercase()`? Use `tag` as user typed trimmed, letters/digits/`_` only, max 10 chars — Mailchimp merge tags max 10 chars!), read source value: `"email"`→`user.email`, `"phone"`→`user.phone`, else `user.attributes.get(from_attr)` scalar (string/number/bool → string, numbers/bools `to_string()`). Only insert into `merge_fields` object when value is non-empty. Never include `EMAIL` merge tag manually if already `email_address` (skip `tag == "EMAIL"` or allow — skip `EMAIL` in `merge_fields` since top-level `email_address` carries it).
  - Users without a non-empty email are skipped (`skipped_no_email` counter) — never send a request with missing/invalid email (also basic sanity check `email.contains('@')` before sending!). Users without email cannot be hashed/addressed in Mailchimp so skip cleanly.
- Response handling for Mailchimp (`fn mailchimp_error(reply: &common::HttpReply, secrets: &[&str]) -> ProviderError`):
  - Mailchimp error JSON `{ "type": "https://mailchimp.com/developer/marketing/docs/errors/", "title": "Invalid Resource", "status": 400, "detail": "...", "instance": "..." }` — message = `title` + `: ` + `detail` (redacted of `api_key` and base64 auth, cap 300 chars). Never persist `detail` raw if it could contain an email — replace email addresses in `detail` with `"[email]"` via simple scan (`fn mask_emails_in_text(s: &str) -> String` — mask token substrings containing `@` between whitespace/quotes — write a small pure helper that replaces runs of non-space characters containing `@` with `"[redacted-email]"` — prevents member email leakage in error messages & previews!). Put `mask_emails_in_text` in BOTH `hubspot.rs` and `mailchimp.rs` (local helper) and apply to any error message string AND `capture.body` in `response_preview` — belt-and-suspenders PII masking!
  - Status mapping: HTTP 401 → `Permanent { auth_invalid: true, reason: "auth_invalid", ... }`; HTTP 403 → `Permanent { auth_invalid: false, reason: "forbidden", ... }`; HTTP 429 or `title` contains `"Rate Limit"` (case-insensitive) → `Retryable` (`retry_after` header u64); HTTP 5xx or 408 → `Retryable`; `Member Exists` or HTTP 409 → `Permanent` non-retriable (or treat as benign skip in upsert — Mailchimp `PUT` rarely 400s Member Exists); other → `Permanent { auth_invalid: false, reason: "invalid_request", ... }`.
- `test_connection`: `GET {base}/3.0/?fields=account_name` → on `reply.ok` parse `account_name` → `Ok(TestOutcome { ok: true, latency_ms, detail: format!("Connected to Mailchimp account {}", account_name.unwrap_or_else(|| "default".into())), provider_ref: Some(format!("dc:{dc}")), new_credentials: None })` else `Err(mailchimp_error(...))`.
- `test_target`:
  - `list_id` = `target.list_id` non-empty string else `Err(ProviderError::Config("Mailchimp list_id is required in flow target"))`.
  - Validate alphanumeric `list_id`, call `GET {base}/3.0/lists/{list_id}?fields=id,name` with Basic auth → on `reply.ok` parse `name` → `Ok(TestOutcome { ok: true, detail: format!("Mailchimp list verified: {}", name.unwrap_or_else(|| list_id.clone())), provider_ref: Some(list_id), new_credentials: None })` else `Err(mailchimp_error(...))`.
- `send_audience` (`AudienceOp::Add` and `AudienceOp::Remove` and `AudienceOp::Replace`):
  - `Replace` for Mailchimp: not supported as full list replace safely — treat `Replace` same as `Add` upsert (or return `Err(Config("unsupported_capability:replace"))`? Engine only sets `op='replace'` when `target.sync_mode == "replace"` — for Mailchimp map `Replace` → upsert add (safer than wiping a list) — implement `AudienceOp::Add | AudienceOp::Replace` → upsert path, `AudienceOp::Remove` → unsubscribe/delete path).
  - Loop over `batch.users` sequentially (batch size from `common::batch_size("mailchimp","audience")` is 25 — keep sequential 25 HTTPS calls per delivery job so no rate-limit burst; each call timeout is controlled by engine's client 30s). Do NOT build new `reqwest::Client` inside loop — use `client` param!
  - For each user with valid email:
    - Build URL & request, call `execute_request(client, &spec, &secrets).await`:
      - Transport `Err(e)` → record failure bucket (`retryable` = matches Retryable/Ambiguous, reason `"network_error"`), increment failed, continue to next user.
      - `reply.ok` → `success_count += 1` (for DELETE treat 200 or 204 `reply.ok` as success), store last `reply` for `status_code` and `response_preview` (masked!).
      - `!reply.ok` → `me = mailchimp_error(&reply, &secrets)` — if `me.is_auth_invalid()` → abort loop and return `Err(me)` immediately (connection needs attention). Else record failure bucket: reason = short tag from `me` (e.g. `"rate_limited"` if `Retryable`, `"member_invalid"` if 400/`detail` mentions invalid email — generic `"provider_rejected"` non-retriable is fine — keep simple tags `"rate_limited"` / `"server_error"` / `"rejected"`), `retriable` = `matches!(me, ProviderError::Retryable{..})`.
  - Aggregate `BatchOutcome`:
    - `item_count` = `batch.users.len() as i32`, `failed_count` = sum of bucket counts (`skipped_no_email` included via bucket `{"reason":"missing_email","count":skipped_no_email,"retriable":false}`), `success_count` = successes (ensure `success_count + failed_count <= item_count` and `success_count` counted directly from successful HTTP calls — use direct counters: `successes` incremented on 2xx, buckets summed for non-skipped failures + `skipped` — compute `failed_count = item_count - successes` and bucket `count`s may not sum identically if rounding — compute buckets carefully so `sum(bucket.count) == failed_count`: build `failure_summary` from buckets and set `failed_count = buckets.sum()`, `success_count = (item_count - failed_count).max(0)` — clean and guaranteed consistent!).
    - `provider_ref` = None (or last `instance` from error / `"mailchimp"` — use None or last successful member request `list_id`: set `provider_ref = Some(format!("list:{list_id}"))`).
    - `request_preview` = `{"method": method_str, "endpoint": pcommon::safe_url_no_query(&last_url_without_member_hash? — safe_url_no_query keeps /members/<md5hash> in path — MD5 hash of email in path! Mask hash in path: replace last segment `/members/...` with `/members/<sha-md5>` in preview string so we don't store subscriber hashes in URLs? MD5 hashes are low-sensitivity but trivial to mask: build preview endpoint via helper `preview_url(url)` that replaces `/members/{segment}` with `/members/[redacted-hash]` in the path string before storing! Easy string replace on last path segment — clean!), "list_id": list_id, "processed_users": batch.users.len(), "skipped_no_email": skipped_no_email}` — NO raw emails in preview!
    - `response_preview` = `capture_json` with `.body` masked via `mask_emails_in_text` (and subscriber `id` hashes in body — mask `detail` or just store summary JSON `{"last_status": status, "ok": bool}` — cleanest: for Mailchimp store `response_preview = json!({"status_code": last_status, "last_response_ok": last_ok})` or capture_json with `body` masked — capture_json headers allow-listed safe; mask `body` with `mask_emails_in_text` and regex-like hash mask not needed — fine!).
- `send_events`, `send_records`, `send_notification` → `Err(ProviderError::Config("unsupported_capability:<kind>"))`.

## Tests & finish
- Optional in-file pure unit tests (`hubspot.rs` for `contact_properties` mapping & PII safety, `mailchimp.rs` for `dc` extraction from `key-us21` and email masking / md5 hash known vector `md5_hex(b"example@example.com")`) — write tests, do NOT run `cargo test`.
- Do NOT run `cargo test` or full builds. One optional `cargo check -p open-engage-connectors` at end — only fix errors in `hubspot.rs` and `mailchimp.rs`.
- Run `rustfmt --edition 2021 crates/connectors/src/providers/hubspot.rs crates/connectors/src/providers/mailchimp.rs`. Report summary in `worker_done`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

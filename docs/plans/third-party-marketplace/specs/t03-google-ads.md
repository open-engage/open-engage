# t03 — Google Ads connector adapter (Customer Match via Offline User Data Jobs)

Worker **t03**. Implement Google Ads Customer Match in `crates/connectors/src/providers/google_ads.rs`. `t01` already created `providers/common.rs`, `providers/oauth.rs` (including `google_access_token`) and a stub `google_ads.rs` with exact signatures.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §2 types/helpers and §7 `google_ads` target/credential fields.
2. `docs/plans/third-party-marketplace/PLAN.md` — Google Ads research section.
3. `crates/connectors/src/providers/common.rs` and `crates/connectors/src/providers/oauth.rs` (exact signature of `google_access_token(client, credentials) -> Result<(String, Option<Value>), ProviderError>` — returns `(access_token, Some(updated_creds_if_refreshed))`).

## You may edit (ONLY this one file)
- `crates/connectors/src/providers/google_ads.rs`

Do NOT touch any other file, `Cargo.toml`, or `oauth.rs`.

## Verified Google Ads REST contract (from `googleapis` proto HTTP annotations & Context7 docs)
- Base URL: `base` = `common::env_base_url("OPENENGAGE_GOOGLE_ADS_BASE_URL", "https://googleads.googleapis.com/v26")` — includes `/v26` by default; override env replaces full prefix so tests can point to `http://127.0.0.1:PORT/v26` or `http://127.0.0.1:PORT`.
- Auth headers on EVERY Google Ads API request:
  - `Authorization: Bearer <access_token>`
  - `developer-token: <developer_token>` — resolve in order: `batch.credentials["developer_token"]` (or `credentials` in test fns) non-empty string → else `std::env::var("OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN")` non-empty. If missing → `Err(ProviderError::Config("Google Ads developer token missing — set OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN or provide developer_token"))`.
  - `login-customer-id` — ONLY when `conn_config.login_customer_id` (or `target.login_customer_id` fallback) is non-empty after stripping `-` and spaces (digits only — validate digits, omit non-digit formatting). Header value = digits-only customer ID.
  - `Content-Type: application/json` for POST bodies.
- Getting access token:
  - Call `super::oauth::google_access_token(client, &credentials_clone_with_developer_token_if_needed).await?` — note `google_access_token` refreshes using `credentials.refresh_token` + OAuth client env creds and returns `(access_token, Option<updated_credentials>)`. Pass through its returned `updated_credentials` into `BatchOutcome.new_credentials` (on `send_*`) or `TestOutcome.new_credentials` (on `test_connection` / `test_target`) whenever it is `Some(...)` so caller persists the refreshed token! Pass `&credentials` as-is to `google_access_token` (it reads `access_token`, `refresh_token`, `expires_at` and optional `client_id`/`client_secret` — do NOT strip fields before passing; clone Value and pass reference).
- Error classification (private `fn map_google_ads_error(reply: &common::HttpReply, secrets: &[&str]) -> ProviderError`):
  - Parse Google RPC error JSON `{"error": {"code": 401, "message": "...", "status": "UNAUTHENTICATED"|"PERMISSION_DENIED"|"RESOURCE_EXHAUSTED"|"INVALID_ARGUMENT", "details": [...]}}`.
  - `auth_invalid` (`Permanent`) when: HTTP 401, or `status` == `"UNAUTHENTICATED"`, or HTTP 403 with `PERMISSION_DENIED` (`reason: "permission_denied"`, `auth_invalid: true` — Google Ads permission denied often means customer not accessible by this OAuth user; also developer-token invalid errors — Google returns `DEVELOPER_TOKEN_NOT_APPROVED` or `CUSTOMER_NOT_FOUND` as `PERMISSION_DENIED`/`NOT_FOUND` — map `CUSTOMER_NOT_FOUND` (404) to `Permanent { auth_invalid: false, reason: "customer_not_found" }` so user fixes customer_id rather than marking token broken; map `DEVELOPER_TOKEN` errors in message to `auth_invalid: false, reason: "developer_token_invalid"` with clear message). Keep `auth_invalid: true` for 401 / `UNAUTHENTICATED` / `"invalid_grant"` / OAuth token invalid — precise auth classification prevents pausing flows for a typo'd customer ID!
  - Rate limit / quota: HTTP 429, `status == "RESOURCE_EXHAUSTED"`, or `resourceExhausted` error code → `Retryable` with `retry_after_secs` from `retry_after` header or `retryDelay` string (`"30s"`) in details.
  - HTTP 408, 5xx → `Retryable`.
  - Other 4xx → `Permanent { auth_invalid: false, reason: "invalid_request", message (redacted, include Google error message + first error code from details if present) }`.
  - Pass `secrets = [access_token, refresh_token from credentials, developer_token]` into `execute_request` and error mapper so none can ever leak.

## Customer ID & UserList helpers (pure `fn`s in `google_ads.rs`)
- `fn clean_customer_id(raw: &str) -> String` — keep only ASCII digits (`filter(|c| c.is_ascii_digit())`).
- `customer_id` for target calls = `target.customer_id` non-empty string else `conn_config.customer_id` — clean digits; if empty → `Err(ProviderError::Config("customer_id is required for Google Ads Customer Match (set on connection or flow target)"))`.
- `fn user_identifier_json(user: &UserIdentifiers, priority: &[String]) -> Option<Value>`:
  - Build `userIdentifiers` array using Google `UserIdentifier` fields (`userIdentifierSource: "FIRST_PARTY"` optional — include `"userIdentifierSource":"FIRST_PARTY"` or omit, omit is standard):
    - Hashed email: `pcommon::sha256_hex(pcommon::normalize_email_google(email))` → key `"hashedEmail"` (Google requires Gmail-specific normalization: lowercase, trim, `googlemail.com`→`gmail.com`, strip dots and `+tag` in gmail local part — `common::normalize_email_google` implements exactly this!).
    - Hashed phone: `pcommon::sha256_hex(pcommon::normalize_phone_digits(phone))` → key `"hashedPhoneNumber"` (E.164 digits without `+`).
    - Respect `priority` (default `["email","phone"]`): build `userIdentifiers` containing the FIRST matching identifier type (Google recommends not mixing email and phone in one `UserData` for Customer Match — pick first available from priority!). Return `None` if user has neither.
  - `UserData` object: `{"userIdentifiers": [identifier]}`.

## `test_connection(client, conn_config, credentials)` (non-destructive)
- Get token via `oauth::google_access_token` (propagate `Err`), remember `new_credentials`.
- Resolve `developer_token` (if missing return `Err(Config(...))` — clear message).
- If `customer_id` non-empty (clean digits): `POST {base}/customers/{cid}/googleAds:searchStream` JSON `{"query": "SELECT customer.id, customer.descriptive_name FROM customer LIMIT 1"}` → on `ok` return `TestOutcome { ok: true, latency_ms, detail: format!("Customer {cid} accessible ({name if parsed})"), provider_ref: Some(format!("customer:{cid}")), new_credentials }`. (`searchStream` returns JSON array of batches with `results` — parse defensively, even empty `results` with 200 means customer reachable.)
- If `customer_id` empty: `GET {base}/customers:listAccessibleCustomers` with headers → on `ok` return `TestOutcome { ok: true, detail: format!("Token valid — {} accessible customer(s); set customer_id for Customer Match", resourceNames.len()), provider_ref: None, new_credentials }` (`resourceNames` array length).
- On failure → `Err(map_google_ads_error(...))`.

## `test_target(client, target, conn_config, credentials)` (non-destructive — `validateOnly: true`)
- Resolve token, `developer_token`, `customer_id` (missing customer_id → `Err(Config(...))`).
- Headers include `Authorization`, `developer-token`, optional `login-customer-id`, `Content-Type`.
- Determine `user_list` resource name: `target.user_list_resource_name` non-empty string → validate format contains `userLists/` (accept any non-empty string — Google validates it); else build candidate validation: call `offlineUserDataJobs:create` with `validateOnly: true`? `validateOnly: true` on create still requires a valid existing `userList` resource name — if user intends to auto-create a list (`user_list_resource_name` empty), creating a throwaway UserList would create real data (avoid!). So when `user_list_resource_name` is empty, validate Customer access via `googleAds:searchStream` (`SELECT user_list.id, user_list.name FROM user_list LIMIT 5` — proves Customer Match query access and lists visibility!). When `user_list_resource_name` non-empty, verify the specific user list via `searchStream` query `SELECT user_list.id, user_list.name, user_list.resource_name FROM user_list WHERE user_list.resource_name = '<escaped resource name>'` (escape `'` in string literal safely — resource names only have digits/slashes — sanitize to `[A-Za-z0-9/_-]` chars before interpolating into GAQL string!). If `results` array non-empty (or array-of-batches `[{"results":[...]}]` non-empty) → `Ok(TestOutcome { ok: true, detail: format!("Customer Match user list verified: {name_or_id}"), provider_ref: Some(user_list_resource_name), new_credentials })`; if HTTP ok but `results` empty → `Err(ProviderError::Permanent { status: Some(200), reason: "user_list_not_found", message: format!("User list {user_list_resource_name} not found in customer {customer_id}"), auth_invalid: false })`. This verifies the exact target list exists (Segment flow step "verifies ID against Facebook/Google before saving" pattern!).

## `send_audience(client, batch: &AudienceBatch)` — Offline User Data Job pipeline
1. Resolve token (`oauth::google_access_token` — capture `new_credentials` for outcome), `developer_token`, `customer_id`, headers (`login-customer-id` if set).
2. Resolve `user_list` resource name:
   - `target.user_list_resource_name` non-empty → use it.
   - Else create a new Customer Match UserList via `POST {base}/customers/{cid}/userLists:mutate` JSON:
     `{"operations": [{"create": {"name": <target.user_list_name non-empty or format!("Open-Engage Customer Match {}", short_uuid_or_timestamp)>, "membershipLifeSpan": <target.membership_life_span u64 clamp 0..540 else 30>, "crmBasedUserList": {"uploadKeyType": "CONTACT_INFO"}}}]}`
     (Note `membershipLifeSpan` is int64 → JSON number; Google also accepts string for int64 — send number as integer).
     Parse `results[0].resourceName` (string). If missing on 200 → `Err(Permanent { reason: "user_list_create_failed", ... })`. Record `target_updates = json!({"user_list_resource_name": resource_name})` and use `resource_name` for job creation below.
3. `target_updates` (whether list pre-existing or newly created): include `{"user_list_resource_name": resolved_user_list}` ONLY when it was newly created (or always — merging same value into `target` is harmless and keeps `target` self-contained! Include `{"user_list_resource_name": resolved_user_list}` always — engine merges and keeps fingerprint consistent). Wait — if flow was originally tested with `user_list_resource_name` empty and first `send_audience` writes `user_list_resource_name` into `target`, fingerprint changes — CONTRACTS §4 step 8 says engine updates `tested_config_sha256` after `merge_flow_target` in same tx so test stays valid. Good!
4. Build operations array from `batch.users`:
   - `AudienceOp::Add` → `{"create": {"userIdentifiers": [...]}}`
   - `AudienceOp::Remove` → `{"remove": {"userIdentifiers": [...]}}`
   - `AudienceOp::Replace` → supported for Customer Match via first operation `{"removeAll": true}` (only when `batch.is_first_batch` is true; if `!batch.is_first_batch` skip `removeAll` so subsequent chunks don't wipe earlier chunks!) followed by `create` operations. Include `{"removeAll": true}` ONLY if `batch.op == Replace && batch.is_first_batch`.
   - Skip users where `user_identifier_json` returns `None` — count `skipped_no_id`. If `operations.is_empty()`:
     - If `Replace && batch.is_first_batch` still proceed to create/add `removeAll`? If no users and `Replace`, clearing list is destructive on empty identifier extraction — avoid wiping on empty extraction: return early `Ok(BatchOutcome { item_count: users.len(), success_count: 0, failed_count: 0, failure_summary: json!([{"reason":"no_matching_identifier","count": skipped_no_id,"retriable":false}]), provider_ref: None, request_preview, response_preview: json!({}), target_updates, new_credentials })` — do NOT create an OfflineUserDataJob with 0 operations! Engine rule: `failed_count == 0` → `delivered` (summary shows `no_matching_identifier` count — safe and non-retriable).
5. Create OfflineUserDataJob:
   `POST {base}/customers/{cid}/offlineUserDataJobs:create` JSON:
   ```json
   {
     "job": {
       "type": "CUSTOMER_MATCH_USER_LIST",
       "customerMatchUserListMetadata": {
         "userList": "<resolved_user_list>",
         "consent": { "adUserData": "<target.ad_user_data_consent or GRANTED>", "adPersonalization": "<target.ad_personalization_consent or GRANTED>" }
       }
     }
   }
   ```
   Parse `resourceName` (string) from response — e.g. `"customers/1234567890/offlineUserDataJobs/987654321"`. Keep `job_id` for URL path (`job_resource_name` full string — use `{job_resource_name}` in URL `{base}/{job_resource_name}:addOperations` and `{base}/{job_resource_name}:run` — matches proto HTTP annotation `post: "/v26/{resource_name=customers/*/offlineUserDataJobs/*}:addOperations"`!).
   If create fails → `Err(map_google_ads_error)` (set `new_credentials` not needed on Err — caller gets auth failure classification directly).
6. Add operations (in chunks of max 5,000 operations per request — `batch.users` is already ≤5,000 from `batch_size`, still `.chunks(5000)` loop for safety):
   `POST {base}/{job_resource_name}:addOperations` JSON:
   ```json
   {
     "resourceName": "<job_resource_name>",
     "operations": [ ...chunk... ],
     "enablePartialFailure": true
   }
   ```
   **CRITICAL**: JSON field name is `enablePartialFailure` (proto `enable_partial_failure`), NOT `partialFailure`!
   Parse response: `partialFailureError` object (`{"code": ..., "message": "...", "details": [...]}`) — when present and non-null and `code != 0` (or `details` non-empty array): extract error count from `details[0].details`? Google's `GoogleAdsFailure` proto details structure: `details: [{"@type": "type.googleapis.com/google.ads.googleads.v26.errors.GoogleAdsFailure", "errors": [{"message": "...", "errorCode": {...}}]}]` — parse defensively: look for array `"errors"` inside `details` items (`d.get("errors").and_then(as_array)`), take count (else default `1` or chunk len if unparseable — use extracted count if >0 else 1) and first few error `message` strings (max 3, joined & redacted, ≤400 chars) as `reason` (`"partial_failure: <first message>"`). Accumulate `partial_failed_count` and build `failure_summary` entries `[{"reason": msg_redacted, "count": n, "retriable": false}]` (partial failures on invalid emails are non-retriable data issues; if `partialFailureError` message mentions rate/quota/internal mark `retriable: true`). Do NOT fail whole batch when `partialFailureError` present — those operations with errors are skipped by Google while valid ones execute! Track `partial_errors` separately from `item_count`.
7. Run job (if `batch.target.validate_only` == true? Support `target.validate_only` boolean → when true pass `"validateOnly": true` in job create and skip `:run` — nice extra, default false):
   `POST {base}/{job_resource_name}:run` JSON `{"resourceName": job_resource_name}` (body `{"resourceName": ...}` — proto `RunOfflineUserDataJobRequest` has `resource_name`; also works with `{}` — send `{"resourceName": job_resource_name}`).
   If `:run` returns non-2xx → `Err(map_google_ads_error)` (or if partial adds already ran? Job doesn't execute until `:run` so nothing partially committed externally — safe to return `Err`!).
   Note: do NOT poll for completion synchronously (Google docs warn jobs can take hours — `:run` returns Operation `{name: ...}` immediately). Offline jobs are asynchronous by Google design.
8. Return `BatchOutcome`:
   - `status_code` = last HTTP status (e.g. 200)
   - `provider_ref` = `Some(format!("job:{}", job_resource_name))` (or just `job_resource_name` — use `job_resource_name` so users can query it in Google Ads UI/API; document it's an OfflineUserDataJob resource name).
   - `item_count` = `batch.users.len()`, `success_count` = uploaded valid operations count minus `partial_failed_count` (approx — Google executes valid operations; use `users.len() - skipped_no_id` as submitted, and set `failed_count` = `skipped_no_id + partial_failed_count` — if `partial_failed_count` retriable false then `failed_count > 0 && success_count > 0` → engine marks `"partial"` — clear and accurate!).
   - `failure_summary`: include `{"reason":"partial_failure_error","count": partial_failed_count,"retriable": ...}` when > 0 and optionally `{"reason":"missing_identifier","count": skipped_no_id,"retriable":false}` when `skipped_no_id > 0` — ensure `failed_count == sum of failure_summary counts` so counts stay consistent! (`failed_count = skipped_no_id + partial_failed_count`, `success_count = users.len() - failed_count` — clamp `success_count >= 0`).
   - `request_preview`: `{"method":"POST", "endpoint": safe_url_no_query(run_or_add_url), "user_list": resolved_user_list, "job_resource_name": job_resource_name, "operation_count": ops.len(), "sample_operation": first op (contains only hashed identifiers — safe!)}`
   - `response_preview`: `common::capture_json(&run_reply.capture)`
   - `target_updates`: `json!({"user_list_resource_name": resolved_user_list})`
   - `new_credentials`: from `google_access_token` result.

## Other functions
- `send_events`, `send_records`, `send_notification` → `Err(ProviderError::Config("unsupported_capability:<kind>".into()))`.

## Rules
- Edit ONLY `crates/connectors/src/providers/google_ads.rs`. Do NOT run `cargo test` or full builds. One `cargo check -p open-engage-connectors` optional at end (ignore other providers' WIP errors).
- Optional `#[cfg(test)] mod tests` in `google_ads.rs` for pure GAQL escaping, normalization, error mapping and operation JSON shapes — write clean tests, don't run.
- No `.unwrap()`, `.expect()`, `panic!`, `todo!`.
- Run `rustfmt --edition 2021 crates/connectors/src/providers/google_ads.rs`. Report summary in `worker_done`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

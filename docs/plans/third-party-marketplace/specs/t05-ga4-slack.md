# t05 — Google Analytics 4 (Measurement Protocol) and Slack adapters

Worker **t05**. Implement `ga4.rs` and `slack.rs` in `crates/connectors/src/providers/`. `t01` wrote `common.rs` and compiling stubs with exact signatures.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §2 types/helpers and §7 (`google_analytics`, `slack` `target` fields).
2. `docs/plans/third-party-marketplace/PLAN.md` — GA4 and Slack research rows.
3. `crates/connectors/src/providers/common.rs` and the stubs `ga4.rs`, `slack.rs`.

## You may edit (ONLY these two files)
- `crates/connectors/src/providers/ga4.rs`
- `crates/connectors/src/providers/slack.rs`

Do NOT edit `mod.rs`, `common.rs` or any other file. Never `.unwrap()`, `.expect()`, `panic!`, `todo!`.

---

## A. `ga4.rs` — Google Analytics 4 Measurement Protocol

Verified facts:
- Production endpoint: `POST https://www.google-analytics.com/mp/collect?measurement_id={id}&api_secret={secret}` — JSON `{"client_id": "<id>", "user_id"?: "<id>", "events": [{"name": "<name>", "params": {...}}]}`. **Max 25 events per request** (MP limit). `mp/collect` returns `204` (or 2xx) with empty body even on many errors — real requests go to `/mp/collect`.
- Test/validation endpoint: `POST https://www.google-analytics.com/debug/mp/collect?measurement_id={id}&api_secret={secret}` — same body shape; returns HTTP 200 `{"validationMessages": [...]}` on valid/invalid payloads (non-empty `validationMessages` = errors like `MEASUREMENT_ID`/`API_SECRET` issues or field validation problems!). **Use `/debug/mp/collect` for `test_connection` and `test_target`** so tests NEVER pollute real analytics reports.
- Base URL override for tests: `mp_base` = `pcommon::env_base_url("OPENENGAGE_GA4_MP_BASE_URL", "https://www.google-analytics.com")` — build URLs as `format!("{mp_base}/mp/collect")` and `format!("{mp_base}/debug/mp/collect")` and append query params with `reqwest::Url::parse` + `.query_pairs_mut().append_pair("measurement_id", ...).append_pair("api_secret", ...)`. **CRITICAL SECURITY RULE**: `api_secret` travels in query string (MP protocol requirement) — NEVER put that full URL in `request_preview`, `ProviderError` messages, `failure_summary`, or logs! Always call `pcommon::safe_url_no_query(&full_url)` for `request_preview.endpoint` (yields `https://www.google-analytics.com/mp/collect` with NO query!). Pass `secrets = &[api_secret]` to `execute_request` so response bodies redact secret echoes too.
- `api_secret` resolution: `credentials.api_secret` non-empty string (fallback `credentials.api_key` for resilience) else `Err(Config("google_analytics api_secret is required"))`.
- `measurement_id` resolution: `target.measurement_id` (in `send_events`) or `conn_config.measurement_id` — `target` then `conn_config` fallback — trim non-empty, else `Err(Config("measurement_id is required in connection or flow target"))`.
- `test_connection`: `measurement_id` from `conn_config.measurement_id` (if missing → `Err(Config("measurement_id is required in connection settings for GA4 test"))`). Build minimal valid test payload:
  `{"client_id": "555555555.1700000000", "events": [{"name": "openengage_test", "params": {"engagement_time_msec": 1}}]}` — POST to `/debug/mp/collect`. Measure `Instant` for `latency_ms`.
  - If HTTP non-2xx → `Err(pcommon::classify_http_error(reply.status, reply.retry_after.as_deref(), &reply.body, &[api_secret]))` (401/403 from invalid secret handling — GA4 debug usually returns 200 with `validationMessages` describing bad `api_secret` or 400).
  - Parse JSON `validationMessages` (array — absent means empty = valid!):
    - If empty or missing → `Ok(TestOutcome { ok: true, latency_ms, detail: format!("GA4 Measurement Protocol validated for measurement {measurement_id} (debug endpoint — no live event recorded)"), provider_ref: Some(measurement_id), new_credentials: None })`.
    - If non-empty → concatenate up to 3 `message`/`validationMessage` fields from items into a redacted detail string → `Err(ProviderError::Permanent { status: Some(reply.status), reason: "validation_failed", message: format!("GA4 validation failed: {joined}"), auth_invalid: false })`.
- `test_target(client, target, conn_config, credentials)`: resolve `measurement_id` = `target.measurement_id` || `conn_config.measurement_id` (required) and run the exact same `/debug/mp/collect` validation (plus if `target.event_mappings` non-empty and client wants mapping validation — debug endpoint accepts arbitrary event names, so base validation on `/debug/mp/collect` suffices; mention mapped event count in `detail`).
- `send_events(client, batch: &EventBatch)`:
  - Resolve `measurement_id` and `api_secret` (above).
  - Build events array from `batch.events` (sub-chunk at 25 events per HTTP call with `.chunks(25)` so any larger batch is still legal):
    - Event name: `ev.event_name` (GA4 event names max 40 chars — truncate safely with `.chars().take(40).collect()` if longer).
    - `client_id` (required by GA4 MP):
      1. `target.client_id_property` if set and `ev.properties[key]` non-empty string → use it.
      2. `ev.properties.client_id` non-empty string → use it.
      3. Deterministic numeric GA4-format client_id derived from stable user/event id: take `sha256_hex` of `ev.user.as_ref().map(|u| u.user_id.as_str()).unwrap_or(&ev.event_id)`, take first 16 hex chars → two u32 values → format `"{n1}.{n2}"` where `n1` = u32 from first 8 hex chars % 900000000 + 100000000, `n2` = u32 from next 8 hex chars % 900000000 + 100000000 — guarantees digits.digits format and stable per user! (Write tiny pure helper `fn ga4_client_id(u: Option<&UserIdentifiers>, event_id: &str, props: &Value, target: &Value) -> String` — no `unwrap`, hex parsing via `u32::from_str_radix(...).unwrap_or(123456789)` — `unwrap_or` is allowed.)
    - `user_id`: include top-level `"user_id"` when `target.user_id_property` maps to a string in `ev.properties` (use that string, truncated 36 chars) else `ev.user.user_id` if non-empty (GA4 `user_id` must NOT contain PII like email — user_id here is our opaque internal ID `usr_...` which is non-PII, safe!). Omit if empty.
    - `params` object for each event:
      - Start with `target.param_mapping` (`{from_prop: to_param}`): copy scalar `ev.properties[from]` into `params[to]` when source key doesn't contain `email`/`phone`/`token`/`secret`/`password` and destination key doesn't either.
      - If `param_mapping` empty/absent: pass safe scalar params from `ev.properties` excluding keys with PII names (`email`, `phone`, `password`, `token`, `secret`), `client_id`, `user_id`, `fbc`, `fbp`, and internal `__oe_` keys (use `pcommon::non_pii_props` with max 20 keys / max 256 char strings and then filter out `fbc`/`fbp` if desired — keep `value` and `currency` intact!). Cap total `params` to ≤25 keys (GA4 limit 25 params per event!).
      - Always ensure `"engagement_time_msec": 1` (number) in `params` if not present — GA4 uses it for engagement metrics on server events; including default `engagement_time_msec: 1` is standard practice. Also include `"session_id"` only if mapped/present.
      - Remove `__oe_` prefixed keys from params. Do NOT include `event_id` in `params` unless mapped (GA4 dedupes ecommerce via `transaction_id` — pass `transaction_id` automatically if present in `ev.properties` and scalar, so purchases dedupe in GA4!). Explicitly pass `transaction_id` when present even if `param_mapping` set (unless `transaction_id` already mapped).
  - Top-level body per chunk: `{"client_id": <client_id of first event in chunk or connection client_id>, "events": [...]}` — NOTE: MP request top-level `client_id` applies to ALL events in the `events` array! Therefore if events in `batch` have different `client_id`s, group events by `client_id` (`BTreeMap<String, Vec<(event_json, user_id_opt)>>`) and send one `/mp/collect` request per `client_id` group (≤25 events per request)! Grouping by `client_id` is clean and correct (GA4 MP processes each event with request's top-level `client_id`; you can also put `"user_id"` per event inside event object — GA4 allows `user_id` inside individual event object! Yes, GA4 MP event objects accept `user_id` at event level — put `"user_id"` inside each event JSON object AND top-level `client_id` per group!). Sub-chunk each client's events to 25 per POST.
  - Send POST to `{mp_base}/mp/collect?measurement_id=...&api_secret=...` with `Content-Type: application/json` and NO auth header needed (secret in query). `execute_request` with `secrets = &[api_secret]`.
  - Aggregate results: GA4 `/mp/collect` returns 2xx (usually 204) for accepted batches → count `success_count` += chunk.len(). For non-2xx HTTP errors: classify with `classify_http_error`; if ALL chunks fail with same Retryable error and `success_count == 0` → return `Err(e)` so engine backoff works; otherwise record `failure_summary` `{"reason": short_reason_tag, "count": failed_in_chunk, "retriable": is_retriable}` and `failed_count` accordingly. Never include `api_secret` anywhere in output — `request_preview = {"method":"POST", "endpoint": pcommon::safe_url_no_query(&url), "event_count": total_sent_or_batch, "sample_events": first up to 2 event JSON objects (contain no PII — `params` scrubbed!)}`, `response_preview` = `pcommon::capture_json(&last_reply.capture)` (note `capture.body` is `""` on 204 — fine), `status_code` = last HTTP status, `provider_ref` = None (GA4 MP has no response ID), `target_updates = json!({})`, `new_credentials = None`.
- `send_audience`, `send_records`, `send_notification` → `Err(ProviderError::Config("unsupported_capability:<kind>"))`.

---

## B. `slack.rs` — Slack Web API (`chat.postMessage` + `auth.test`)

Verified facts:
- Base URL: `slack_base` = `pcommon::env_base_url("OPENENGAGE_SLACK_BASE_URL", "https://slack.com/api")` (override env for tests).
- `POST {slack_base}/chat.postMessage` with headers `Authorization: Bearer <access_token>`, `Content-Type: application/json`, body `{"channel": target.channel, "text": text}`.
  - `access_token` = `credentials.access_token` (fallback `credentials.token` or `api_key`) — trim non-empty else `Err(Config("slack bot token (access_token) is required"))`.
  - **Slack returns HTTP 200 with `{"ok": false, "error": "..."}` for application errors!** Always parse JSON `"ok"` boolean — success ONLY when `reply.ok` (HTTP 2xx) AND `body_json["ok"] == true`! Extract `ts` (string) for `provider_ref` on success.
  - Error mapping when `ok != true` or HTTP non-2xx (write pure helper `fn slack_error(reply: &common::HttpReply, secrets: &[&str]) -> ProviderError`):
    - Slack `error` string or HTTP status:
      - `error` in `["invalid_auth", "token_revoked", "token_expired", "account_inactive", "not_authed", "missing_scope"]` or HTTP 401 or 403 → `ProviderError::Permanent { status: Some(reply.status), reason: "auth_invalid", message: format!("Slack {err}"), auth_invalid: true }` (for `missing_scope` include channel invite/bot scope hint in message, `auth_invalid: true` triggers reconnect flow — reasonable, or keep `missing_scope` auth_invalid false reason `missing_scope` so user adds scope rather than re-authorizing — either fine; use `auth_invalid: true` for `invalid_auth`/`token_revoked`/`token_expired`/`account_inactive`/`not_authed` and `auth_invalid: false, reason: "missing_scope"` for `missing_scope`, HTTP 401 `auth_invalid: true`, HTTP 403 `auth_invalid: false, reason: "forbidden"` — even cleaner!).
      - `channel_not_found` → `Permanent { auth_invalid: false, reason: "channel_not_found", message: "Slack channel not found or bot not invited to channel" }` (helpful hint!).
      - `not_in_channel` → `Permanent { auth_invalid: false, reason: "not_in_channel", message: "Bot is not in the Slack channel — invite the bot to the channel first" }`.
      - `ratelimited` or HTTP 429 → `Retryable { status: Some(reply.status), message: "Slack rate limited".into(), retry_after_secs: reply.retry_after.parse().ok() }`.
      - HTTP 5xx → `Retryable` via `classify_http_error`.
      - Other `ok: false` errors → `Permanent { auth_invalid: false, reason: "slack_error", message: format!("Slack error: {err}"), status: Some(reply.status) }` (redact `access_token` from message via `redact_secrets`).
- `test_connection(client, conn_config, credentials)`:
  - `POST {slack_base}/auth.test` with header `Authorization: Bearer <token>` and `Content-Type: application/json` and empty JSON body `{}` (`body: Some(b"{}".to_vec())`, `content_type: Some("application/json")`). Measure `latency_ms`.
  - On HTTP 2xx and `ok == true`: `team` = `body.team` string, `team_id` = `body.team_id` string, `user` = `body.user` string → `Ok(TestOutcome { ok: true, latency_ms, detail: format!("Connected to Slack workspace {team} (bot {user})"), provider_ref: team_id, new_credentials: None })`.
  - Else → `Err(slack_error(&reply, &secrets))`.
- `test_target(client, target, conn_config, credentials)` (non-destructive — NEVER posts a message):
  - Validate `target.channel` non-empty string (`Err(ProviderError::Config("slack channel is required in flow target"))` if missing/empty).
  - Call `auth.test` first (proves token valid — if fails return `Err(slack_error)`).
  - Channel membership check: try `GET {slack_base}/conversations.info?channel={urlencoded channel}` with Bearer header (`conversations.info` may need `channels:read` scope — if it returns `missing_scope` or `channel_not_found`? `channel_not_found` on `conversations.info` can also mean private channel bot isn't in or wrong ID — do NOT fail test_target hard on scope limitations!). Implement gracefully:
    - If `conversations.info` returns `ok == true` → detail includes channel name if present.
    - If it returns `channel_not_found` → return `Err(ProviderError::Permanent { status: Some(200), reason: "channel_not_found", message: format!("Slack channel {} not found — check channel ID and invite the bot", target.channel), auth_invalid: false })` (only when `ok==false && error=="channel_not_found"` on `conversations.info` — helpful catch!).
    - If it returns `missing_scope` or any other non-auth failure → treat as "token valid, channel membership not probed (missing `channels:read` scope)" — return `Ok(TestOutcome { ok: true, detail: format!("Slack token valid (workspace {team}); channel {channel} will be verified on first message — make sure bot is invited"), provider_ref: team_id, new_credentials: None })` (never hide auth failures: if `auth.test` itself failed we already returned Err above).
- `send_notification(client, batch: &NotificationBatch)`:
  - `channel` = `batch.target.channel` non-empty string else `Err(Config("slack channel is required"))`.
  - `text` = `batch.text` (trimmed non-empty else default `"Open-Engage notification"`; cap to 3900 chars on char boundary via `.chars().take(3900).collect::<String>()`).
  - POST `chat.postMessage` JSON `{"channel": channel, "text": text}` (do NOT send `mrkdwn` unless default — Slack defaults fine).
  - On `ok == true` (and HTTP 2xx) → `BatchOutcome { status_code: reply.status, provider_ref: body.ts string or None, item_count: 1, success_count: 1, failed_count: 0, failure_summary: json!([]), request_preview: json!({"method":"POST", "endpoint": safe_url_no_query(url), "channel": channel, "text_preview": first 200 chars of text, "text_truncated": text.chars().count() > 200}), response_preview: pcommon::capture_json(&reply.capture), target_updates: json!({}), new_credentials: None }`.
    (Text sent to Slack is non-PII rendered template — showing 200 chars of own template text in `request_preview` is fine.)
  - On error `e = slack_error(...)` → return `Err(e)` (engine handles retry/auth marking — Slack notifications are 1 message per delivery, so returning `Err` directly gives clean retry/backoff behavior!).
- `send_audience`, `send_events`, `send_records` → `Err(ProviderError::Config("unsupported_capability:<kind>"))`.

## Tests (write in-file `#[cfg(test)]` — do NOT run `cargo test`)
Add small pure unit tests in `slack.rs` (`slack_error` maps `invalid_auth` → `auth_invalid: true`, `ratelimited`/429 → `Retryable`, `channel_not_found` reason) and `ga4.rs` (GA4 client_id format digits.digits & deterministic, PII stripped from params). `slack_error` and helpers can be private `fn` tested in child `mod tests` (`use super::*;`).

## Finish
- Optional one `cargo check -p open-engage-connectors` at end — ignore errors in other providers' files (`meta.rs`, `tiktok.rs`, `google_ads.rs`, `hubspot.rs`, `mailchimp.rs` owned by other workers); fix ONLY `ga4.rs` / `slack.rs` errors.
- Run `rustfmt --edition 2021 crates/connectors/src/providers/ga4.rs crates/connectors/src/providers/slack.rs`.
- Report summary in `worker_done`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

# Third-Party Integrations Marketplace — Master Implementation Plan

Date: 2026-12-29
Status: Approved direction (user-requested swarm implementation)
Stitch project: `16224502689391426209` (https://stitch.google.com/projects/16224502689391426209) — **Open-Engage Platform Dashboard**
Internal infrastructure constraint: **PostgreSQL only** (state, credentials, outbox, queue, dedupe, audit, sync history all in PostgreSQL; existing `delivery.jobs` queue; NO Redis/Kafka/SQS/ClickHouse/Snowflake internal infra; no new Rust/npm dependencies, no `Cargo.toml` changes).

---

## 1. Research synthesis (Context7 MCP + source verification)

Sources queried via Context7 (`resolve-library-id`, `query-docs`, `grep-code`, `read-code`):

| Source / docs | Context7 ID | Findings applied to Open-Engage |
| --- | --- | --- |
| Twilio Segment (Connections & Engage destinations) | `/websites/twilio_segment` | Destination catalog → Add Destination → Settings (account ID, enable toggle) → Mappings (`Sync Audience` action with field mappings) → connect an Engage audience to a destination (`Audience Entered` / `Audience Exited` triggers, existing audience ID verified before save, or create new audience). |
| Customer.io (Data Out + Reporting Webhooks) | `/websites/customer_io` | Add Integration → configure → Enable Integration → **Actions** tab with default triggers and live data preview. Reporting webhooks use `object_type` + `metric` and HMAC signature headers. |
| Braze (Technology Partners & Canvas Audience Sync) | `/websites/braze` | Partner tile → OAuth (`Connect` button opening partner OAuth → redirect back to select ad accounts) or API token + Advertiser ID → connected accounts list → use in a **Canvas Audience Sync step**. **Invalid OAuth token → active Canvases/journeys using that partner show errors and cannot sync users until reconnected.** |
| Hightouch (Reverse ETL sync modes & logs) | `/websites/hightouch` | Sync modes (`insert`/`update`/`upsert`), explicit delete/remove behavior, batched `add`/`change`/`remove` returning per-row rejections `{id, reason, retriable}`, sync run history grouped by failure reason. |
| Meta Custom Audiences (Marketing API) | `/websites/developers_facebook_ads-commerce_marketing-api` | OAuth `https://www.facebook.com/{ver}/dialog/oauth` (`ads_management`, `business_management`), token exchange `GET /{ver}/oauth/access_token`, long-lived exchange (`fb_exchange_token`), scopes `ads_management,business_management`. Add users `POST /{audience_id}/users` (`payload.schema` = `EMAIL_SHA256` / `PHONE_SHA256` / `EXTERN_ID`, `payload.data` arrays; `session` `{session_id, estimated_num_total, batch_seq, last_batch_flag}` required for large uploads, max **10,000 users/request**). Remove users `DELETE /{audience_id}/users`. Replace `POST /{audience_id}/usersreplace`. Normalization: lowercase+trim email; E.164 digits phone; SHA-256 hex. |
| Meta Conversions API | `/websites/developers_facebook_ads-commerce_conversions-api` | `POST https://graph.facebook.com/{ver}/{pixel_id}/events` with `access_token` (pass in query on wire, **never in stored/logged URLs**). Body `{data: [...], test_event_code?}` up to **1,000 events/request** (recommend smaller batches e.g. 200 for prompt delivery). Each item: `event_name`, `event_time` (unix seconds), `event_id` (**deduplication key with event_name**), `action_source` (`website` etc.), `event_source_url` optional, `user_data` (`em`, `ph`, `external_id` SHA-256 arrays, `fbc`, `fbp`, `client_ip_address`, `client_user_agent`), `custom_data` (`value`, `currency`, `content_ids`...). Safe batch retries because Meta deduplicates on `(event_name, event_id)`. |
| TikTok Business API (source-verified via SDK `attribute_map` & API files) | `/tiktok/tiktok-business-api-sdk`, `/websites/business-api_tiktok_portal` | Auth header is **`Access-Token: <token>`** (NOT Bearer). Base `https://business-api.tiktok.com/open_api/v1.3`. JSON bodies are **snake_case** (`advertiser_id`, `custom_audience_id`, `calculate_type`, `file_paths`, `action`). Responses use envelope `{code: 0, message: "OK", data: ...}` — HTTP 200 with `code != 0` IS an error. Token exchange `POST /open_api/v2.0/oauth2/access_token/` (`app_id`, `secret`, `auth_code`, `is_long_term: true`, `return_advertiser_ids: true`) returns `data.access_token`, `data.advertiser_ids`, `refresh_token`/`expires_in`. Custom Audience is **file-based**: 1) `POST /dmp/custom_audience/file/upload/` (`multipart/form-data` fields `advertiser_id`, `calculate_type` (`EMAIL_SHA256`/`PHONE_SHA256`), `file_name`, `file_signature` MD5, file part `file` containing SHA-256 hex lines) → `data.file_path`; 2) create `POST /dmp/custom_audience/create/` `{advertiser_id, custom_audience_name, calculate_type, file_paths: [...]}` → `data.audience_id`; or update `POST /dmp/custom_audience/update/` `{advertiser_id, custom_audience_id, file_paths, action: "APPEND"|"REMOVE"|"REPLACE"}`. **Provider constraint: operations fail if audience size becomes < 1,000.** Audience get `GET /dmp/custom_audience/get/?advertiser_id=...&custom_audience_ids=...` (multi query). Events API: `POST /open_api/v1.3/pixel/track/` header `Access-Token`, JSON **single `PixelTrackBody` object per request** (`{pixel_code, event, event_id, timestamp (ISO 8601), context: {user: {email, phone_number, external_id, ttp}}}`, `properties` — `email`/`phone_number`/`external_id` SHA-256 hex). |
| Google Ads API (Customer Match + REST auth) | `/websites/developers_google_google-ads_api` | Headers: `Authorization: Bearer <oauth2 token>`, **`developer-token`** (from env `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN` or connection config), `login-customer-id` optional (manager MCC, digits only, no hyphens). OAuth scope `https://www.googleapis.com/auth/adwords`, token endpoint `https://oauth2.googleapis.com/token` (supports `refresh_token` grant). Create user list `UserListService` (`userLists:mutate`, `crmBasedUserList.uploadKeyType = CONTACT_INFO`, `membershipLifeSpan` 0–540). Offline jobs: create `offlineUserDataJobs` (`type = CUSTOMER_MATCH_USER_LIST`, `customerMatchUserListMetadata.userList` + `consent.adUserData` / `adPersonalization` `GRANTED`), addOperations with `partialFailure: true` and `operations` of `{create: {userIdentifiers: [{hashedEmail}/{hashedPhoneNumber}]}}` or `{remove: ...}` (batch ≤ 10,000, use 5,000), run job (`:run`), poll status via GAQL searchStream (`offline_user_data_job.status`, `failure_reason`) — offline jobs can take hours. Email normalization for Google: lowercase, trim, `googlemail.com`→`gmail.com`, strip `.` and `+tag` local part for gmail.com, SHA-256 hex. |
| Google Analytics 4 Measurement Protocol | `/websites/developers_google_analytics_devguides_collection_protocol_ga4` | `POST https://www.google-analytics.com/mp/collect?measurement_id=...&api_secret=...` body `{client_id, user_id?, events: [{name, params}]}` (**max 25 events/request**; `mp/collect` returns 2xx even on bad payloads). Validation/test endpoint **`/debug/mp/collect`** returns `{"validationMessages": [...]}` — use `/debug/mp/collect` for non-destructive connection/flow tests so tests never pollute real analytics! Never log query string (`api_secret`). |
| Slack Web API | `/websites/slack_dev` | `POST https://slack.com/api/chat.postMessage` `Authorization: Bearer xoxb-...`, JSON `{channel, text}` — response is HTTP 200 with `{"ok": true, "ts": ...}` or `{"ok": false, "error": "channel_not_found"}` (**must check `ok` flag**). Test via `POST https://slack.com/api/auth.test` (non-destructive, returns team/user info). Rate limit via HTTP 429 + `Retry-After` and `error: "ratelimited"`. |
| HubSpot CRM | `/websites/developers_hubspot` | Private app bearer token `Authorization: Bearer ...`. Contact batch upsert `POST /crm/v3/objects/contacts/batch/upsert` (API version path prefix configurable via `OPENENGAGE_HUBSPOT_BASE_URL` default `https://api.hubapi.com`, version segment `v3` documented; docs latest also show `2026-09` — allow `conn_config.api_version` override default `"v3"`) body `{inputs: [{idProperty: "email", id: "<email>", properties: {...}}]}` (max **100 inputs/request**, batch size 100). Test `GET /crm/v3/objects/contacts?limit=1`. |

---

## 2. Current system audit (what exists in `rudderfish` today)

- **Stack**: Rust workspace (edition 2021 for crates, `apps/openengage` edition 2024), `laravel-rust 0.7` web framework, Inertia React (`apps/openengage/resources/js`), SQLx + PostgreSQL 18 (`PgPool`), background ticks in `apps/openengage/src/app.rs` (`segments`, `journeys`, `delivery`, `security`, `import_engine` each every 1s).
- **Marketplace today**: `apps/openengage/src/http/handlers/dashboard/integrations.rs` builds a read-only catalog of **7 cards only** (`http-sdk-ingestion`, `file-imports`, `signed-webhooks`, `ses-email`, `twilio-sms`, `push-notifications`, `in-app-messages`) — environment-presence flags and `delivery.destinations` webhook counts only. UI `Integrations.tsx` renders cards with an expandable `<details>` block. There is **no third-party app connection storage, no OAuth for 3rd parties, no audience sync, no third-party event forwarding, no connector run history**.
- **Signed webhooks**: `delivery.destinations` is strictly `type IN ('webhook')`, `signing_secret_ciphertext NOT NULL`, fixed `event_types` subset. Leave `delivery.destinations` and `/v1/destinations` **completely unchanged** (webhooks stay on existing pages, surfaced in Marketplace as a built-in card).
- **Reusable infrastructure we keep and reuse**:
  - `delivery.jobs` queue (`insert_job`, `claim_jobs`, `complete_job`, `fail_job`, `reschedule_job`; `FOR UPDATE SKIP LOCKED`, lease recovery in `claim_jobs` on `pending`/`failed` with `due_at <= now()`). `kind` CHECK constraint expanded idempotently with `'connector.deliver'`.
  - AES-GCM secret encryption `open_engage_engine::delivery::encrypt_secret(master_key, plaintext) -> Option<(Vec<u8>, Vec<u8>)>` / `decrypt_secret(...)` (12-byte nonce — same key hierarchy used for webhook signing secrets).
  - PII vault decryption `crate::security::kdl_pool(pool, cfg)` + `crate::security::decrypt_pii(pool, &kdl, cfg, user_id) -> Result<Value>` (erasure/DEK-ledger aware) with legacy fallback `decrypt_pii_vault` and `store::profile_info` (`attributes.email` / `attributes.phone`). Pattern at `crates/engine/src/delivery/dispatch.rs:24-65`.
  - Hash-chained audit log `open_engage_storage::delivery::insert_audit(conn, event_type, actor_type, actor_id, subject_type, subject_id, payload)` (must be called inside a transaction).
  - Bounded response capture `open_engage_connectors::capture_response(status, headers, body)` (header allow-list, 4KB truncation — we additionally redact token/secret substrings).
  - Outbound lifecycle fan-out choke point `crates/storage/src/delivery/outbox.rs::enqueue_events` (all `journey.*`, `message.*`, `segment.membership.changed`, `profile.deleted` events) and custom event choke point `crates/storage/src/ingestion.rs::insert_journey_signal` (called for every ingested `track` event inside the ingestion transaction, with `event_id`, `user_id`, `event_type`, `occurred_at`, `payload = {"event_type", "properties"}`).
  - Segment membership table `segments.segment_membership (segment_id, user_id, rule_version, ...)` and transition events `{segment_id, user_id, action: "entered"|"exited", rule_version, changed_at}` emitted with `user_id` text primary key in `identity.profiles`.
  - Session/OAuth redirect pattern `apps/openengage/src/http/handlers/webauthn_oidc.rs` (HMAC-signed state `<nonce>.<exp>.<mac>` over `master_key`, 302 via `json_resp(json!({}), 302).with_status(302).with_header("location", url)`), `request_base(&request)` for building callback URLs.
  - React helpers: `apiGet/apiPost/apiPatch/apiDelete` with `{ csrf, quiet: true }` where `csrf` comes from `usePermissions()` (`session.ts`); CSRF header `X-CSRF-Token` on `/v1` calls. `Idempotency-Key` header is optional in middleware. `DashboardLayout` provides the dark Open-Engage shell (logo, sidebar, topbar — never rebuild it on pages).

---

## 3. Target architecture (PostgreSQL-only)

```
                         ┌──────────────────────────────────────────────┐
 Browser (Inertia React) │ DashboardLayout (unchanged dark shell)        │
 /integrations           │  - Integrations.tsx (Discover + Connected +   │
 /integrations/setup     │     Flows + provider cards + Sheets/Dialogs)  │
 /integrations/sync-runs │  - ConnectorSetup.tsx (4-step wizard)         │
 Journey Canvas node     │  - ConnectorRuns.tsx (Runs & Inspector)       │
                         └──────────────────┬───────────────────────────┘
                                            │ /v1/connectors/* (session/API key, Scope::Read / Scope::Admin, CSRF)
                                            ▼
 PostgreSQL (ONLY state & queue)    ┌───────────────────────────────┐
 delivery.connector_connections ◄───┤ Rust API handlers (connectors) │
  (AES-GCM creds, public_config)    │ - connections + test + CRUD   │
 delivery.connector_flows       ◄───┤ - flows CRUD + test + activate│
  (kind, target, segment_id, fp)    │ - oauth start + callback      │
 delivery.connector_deliveries  ◄───┤ - deliveries list/replay      │
  (outbox ledger, previews, DLQ)    └──────────────┬────────────────┘
 delivery.jobs ('connector.deliver') ◄─────────────┤ transactional insert
         ▲                                        ▲
         │ fan-out in SAME DB transaction          │
 ┌───────┴────────────────────────────────────────┴───────────────┐
 │ outbox::enqueue_events → fan_out_lifecycle (segment enter/exit, │
 │   journey.*/message.*, profile.deleted erasure removal)         │
 │ ingestion::insert_journey_signal → fan_out_tracked_event        │
 │   (custom tracked events → event_forward / notification flows)  │
 │ journeys engine `partner_sync` node → enqueue_partner_sync_node │
 └─────────────────────────────────────────────────────────────────┘
                                            │
 apps/openengage tick (1s) → engine::connectors::tick(pool, cfg)
   claim delivery.jobs ('connector.deliver') FOR UPDATE SKIP LOCKED
   → decrypt credentials (AES-GCM) + resolve PII from vault at send time
   → batch by provider limits → open_engage_connectors::providers::*
   → record status, redacted previews, failure_summary, provider_ref
   → auto-merge created audience_id / user_list_resource_name into target
   → on auth_invalid: connection → needs_attention, active flows paused
                                            │
                                            ▼
                              External 3rd-party HTTPS APIs:
                    Meta Graph (CAPI + Custom Audiences), Google Ads,
                    GA4 MP, TikTok Business (DMP + Pixel Track),
                    HubSpot CRM, Mailchimp, Slack
```

### Non-negotiable invariants
1. **PostgreSQL only** — no new services, no new crates, no new npm packages, no `Cargo.toml` edits.
2. **Zero plaintext credentials at rest or in API props/logs** — credentials stored only as AES-GCM `(ciphertext, 12-byte nonce)`. `ConnectionRecord` intentionally does **not** implement `Serialize`; API serializes via `conn_json` (`common.rs`) which never touches ciphertext or credentials. `public_config` rejects any key containing `secret`, `token`, `password`, `credential`, `api_key`, `private_key`.
3. **Query strings never persisted in logs** — log only `scheme://host/path` (strip `?access_token=...`, `?api_secret=...`). `capture_response` output passes through secret-value redaction (replaces known secret substrings in body text with `[redacted]`).
4. **No PII in connector tables** — `connector_deliveries.payload` stores `user_id` / `user_ids` references and non-PII scalar event params (strip keys containing `email`, `phone`, `token`, `secret`, `password`; string values truncated to 256 chars, max 16 keys). PII (email/phone) is decrypted from the vault **only in memory inside the worker immediately before the provider HTTPS call**; erased users (vault destroyed / profile erased) are skipped for `add`/`upsert`/`send`.
5. **Test-before-activate with stale-proof fingerprints** — new flows start `paused`. Activating (`status='active'`) requires `flow.tested_config_sha256 == flow_fingerprint(flow, connection)` (hash covers `connection_id`, `kind`, canonical `target` JSON, and connection credentials ciphertext+nonce). Changing target or rotating credentials automatically invalidates the old test fingerprint — even without background cascade writes. Worker also checks fingerprint before sending and refuses/cancels stale untested batches.
6. **Non-destructive tests** — `Test connection` / `Test flow` never adds real users to audiences and never sends live analytics/conversions unless an explicit `test_event_code` (Meta Test Events) is provided by the user: Meta tests call `GET` ad account / audience / pixel metadata; Google Ads tests `searchStream` customer query; TikTok tests `advertiser/info` or `custom_audience/get`; GA4 tests `/debug/mp/collect`; Slack tests `auth.test`; HubSpot tests `contacts?limit=1`; Mailchimp tests account or `lists/{id}`. `test` returns latency, status, provider detail (safe), never secrets.
7. **Provider-native idempotency + DB dedupe** — DB UNIQUE `(flow_id, dedupe_key)` on `connector_deliveries`, `delivery.jobs` `(kind, dedupe_key)` unique partial index; Meta `event_id` per event and `session.batch_seq` per audience session; Google `OfflineUserDataJob` idempotent per created job; TikTok `file_signature` + deterministic file content; HubSpot upsert by `email`.
8. **Error semantics map to UI state** — `auth_invalid` (Meta code 190 / 401, Google 401/`invalid_grant`, TikTok codes `40103`/`40105`/token codes & `code != 0`, HubSpot 401, Mailchimp 401, Slack `invalid_auth`/`token_revoked`) → mark connection `needs_attention` and **pause its active flows** (`mark_connection_auth_failed`), mark current delivery `dead` (non-retriable until reconnect+retest). Rate limits (HTTP 429, Meta codes 4/17/32/613, TikTok `40100`) and 5xx/timeouts → exponential backoff (`min(60 * 2^attempt, 1800)s` + jitter or provider `Retry-After`). Partial failures record `failure_summary: [{reason, count, retriable}]` and status `partial`.

---

## 4. Data model (PostgreSQL, schema `delivery`)

Authoritative base DDL goes in `docs/specs/02-database-schema.sql` (embedded by `crates/migrators`) and an idempotent `CONNECTOR_MARKETPLACE_UPGRADE` in `crates/migrators/src/lib.rs` executed via `sqlx::raw_sql` in both branches of `up()` (fresh and `AlreadyApplied`). `delivery.jobs` `kind` CHECK replaced via `DO $$` block that drops the existing check constraint on `delivery.jobs` mentioning `delivery.webhook` and adds `delivery_jobs_kind_check` including `'connector.deliver'` plus all 11 existing kinds (verified from current SQL: `'delivery.send','delivery.webhook','journey.advance','segment.reconcile','segment.snapshot','partition.maintenance','retention.purge','erasure.step','export.csv','import.batch','maintenance.cleanup'`). Note `crates/migrators/src/lib.rs` line 53 also references `delivery.outbound_webhook_events` event_types — leave that untouched.

Tables (exact DDL in `CONTRACTS.md` §1):
- `delivery.connector_connections` — `connection_id`, `provider` CHECK (`meta`, `google_ads`, `google_analytics`, `tiktok`, `hubspot`, `mailchimp`, `slack`), `name`, `status` CHECK (`connected`, `needs_attention`, `paused`, `disconnected`), `auth_type` (`oauth`, `token`, `api_key`, `basic`), `credentials_ciphertext bytea NOT NULL`, `credentials_nonce bytea NOT NULL CHECK (octet_length=12)`, `public_config jsonb`, `last_tested_at`, `last_test_status`, `last_test_error`, `last_test_latency_ms`, `health_detail`, `created_by`, `created_at`, `updated_at`.
- `delivery.connector_flows` — `flow_id`, `connection_id` FK CASCADE, `name`, `kind` CHECK (`audience_sync`, `event_forward`, `record_sync`, `notification`), `status` CHECK (`active`, `paused`, `error`), `segment_id` nullable FK `segments.segment_defs(segment_id)` ON DELETE CASCADE, `target jsonb`, `tested_config_sha256 text`, `last_run_at`, `last_error`, `created_at`, `updated_at`.
- `delivery.connector_deliveries` — `delivery_id`, `flow_id` FK CASCADE, `kind` (`audience_batch`, `audience_snapshot`, `event`, `record`, `notification`, `journey_step`), `op` (`add`, `remove`, `replace`, `upsert`, `send`), `subject_id`, `dedupe_key`, `payload jsonb`, `status` CHECK (`pending`, `processing`, `delivered`, `partial`, `failed`, `dead`, `cancelled`), `attempts`, `max_attempts`, `due_at`, `lease_id`, `lease_until`, `last_status_code`, `last_error`, `provider_ref`, `item_count`, `success_count`, `failed_count`, `failure_summary jsonb`, `request_preview jsonb`, `response_preview jsonb`, `replay_of`, timestamps, `delivered_at`, UNIQUE `(flow_id, dedupe_key)`, indexes for queue claim and list filters. **`ON DELETE CASCADE` chain** means deleting a connection cleanly removes flows and deliveries while stale jobs become harmless no-ops.

---

## 5. Providers & flow capability matrix

| ID | Display name | Category | Auth methods | Flow kinds (real, implemented) | Batch size |
| --- | --- | --- | --- | --- | --- |
| `meta` | Meta (Facebook & Instagram) | Ads & audiences | OAuth (env `OPENENGAGE_META_APP_ID`/`_APP_SECRET`) or manual access token (`token`) | `audience_sync` (Custom Audiences add/remove/replace; auto-create audience from name; returns created `audience_id`), `event_forward` (Conversions API to `pixel_id`, `event_mappings`, `test_event_code`) | audience 2,500 (≤10k API max), events 200 (≤1,000 max) |
| `google_ads` | Google Ads | Ads & audiences | OAuth (env `OPENENGAGE_GOOGLE_CLIENT_ID`/`_CLIENT_SECRET` + `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN`) or refresh token / access token (`token`) | `audience_sync` (Customer Match user list auto-create or existing resource name, `OfflineUserDataJob` create → addOperations `partialFailure` → run, stores job resource name in `provider_ref`, auto-saves `user_list_resource_name`) | 5,000 |
| `tiktok` | TikTok for Business | Ads & audiences | OAuth (env `OPENENGAGE_TIKTOK_APP_ID`/`_SECRET` — token exchange via `/open_api/v2.0/oauth2/access_token/`) or manual `Access-Token` (`token`) | `audience_sync` (DMP multipart file upload → create `custom_audience` or update `APPEND`/`REMOVE`/`REPLACE`, single `calculate_type` `EMAIL_SHA256` or `PHONE_SHA256`, auto-saves `audience_id`, 1,000-user floor surfaced), `event_forward` (`POST /pixel/track/` one `PixelTrackBody` per call per event) | audience file rows 5,000 (1 file per batch), events 20 sequential calls/job |
| `google_analytics` | Google Analytics 4 | Analytics | Manual Measurement Protocol `api_secret` + `measurement_id` (`api_key`) | `event_forward` (`/mp/collect`, mapped event names and params, deterministic numeric `client_id` from hash if not mapped, `user_id` from user_id, max 25 events/call) | 25 (also sub-batch internally if needed) |
| `hubspot` | HubSpot | CRM | Private App token (`api_key` / `token`) | `record_sync` (Contact batch upsert `POST /crm/v3/objects/contacts/batch/upsert` by `idProperty` default `email`, `field_mappings` from profile attributes/vault keys + `default_properties`) | 100 |
| `mailchimp` | Mailchimp | Messaging & email | API key (`key-usXX`) (`api_key`) | `audience_sync` (List member upsert `PUT /3.0/lists/{list_id}/members/{md5}` with `status_if_new`, merge fields from attributes, exit → unsubscribe `PUT` `status="unsubscribed"` or `DELETE` per `unsubscribe_on_remove`) | 25 sequential calls/job |
| `slack` | Slack | Messaging & email | Bot token `xoxb-...` (`token`) | `notification` (`chat.postMessage` `channel` + rendered `text` template on segment entry or lifecycle `event_types`) | 10 sequential calls/job |
| Built-in / Developer cards | Signed Webhooks, HTTP API & SDKs, File imports, SES Email, Twilio SMS, Push, In-app | Built-in | Existing env / console setup | Existing real features — cards deep-link to `/destinations`, `/usage?tab=keys`, `/imports`, `/sends`, `/delivery-logs` | unchanged |
| Roadmap cards (`coming_soon` flag) | LinkedIn Ads, X (Twitter), Pinterest, Snapchat, Klaviyo, Salesforce | Roadmap | none | Display-only roadmap strip/cards with `status: "coming_soon"`, disabled Connect (honest label `Coming soon`, no fake flow) | n/a |

### Base URL override for tests (mandatory in every adapter)
Every provider module reads `std::env::var("OPENENGAGE_<KEY>_BASE_URL")` (and `oauth.rs` reads `OPENENGAGE_OAUTH_<PROVIDER>_TOKEN_URL` / `_AUTH_URL`) with production default:
- `OPENENGAGE_META_BASE_URL` → `https://graph.facebook.com` (paths `/v25.0/...` using `graph_api_version`)
- `OPENENGAGE_GOOGLE_ADS_BASE_URL` → `https://googleads.googleapis.com/v26`
- `OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL` → `https://oauth2.googleapis.com/token` (in `oauth.rs`)
- `OPENENGAGE_GA4_MP_BASE_URL` → `https://www.google-analytics.com` (paths `/mp/collect`, `/debug/mp/collect`)
- `OPENENGAGE_TIKTOK_BASE_URL` → `https://business-api.tiktok.com/open_api` (paths `/v1.3/...`, OAuth `/v2.0/oauth2/access_token/` via `OPENENGAGE_TIKTOK_OAUTH_TOKEN_URL` default `https://business-api.tiktok.com/open_api/v2.0/oauth2/access_token/`)
- `OPENENGAGE_HUBSPOT_BASE_URL` → `https://api.hubapi.com`
- `OPENENGAGE_MAILCHIMP_BASE_URL` → `https://{dc}.api.mailchimp.com` (unless `server_prefix`/`OPENENGAGE_MAILCHIMP_BASE_URL` set)
- `OPENENGAGE_SLACK_BASE_URL` → `https://slack.com/api`

### `reqwest` & HTTP rules for adapters
- Workspace `reqwest` features are `rustls-tls`, `json` (NO `multipart` feature) — use `common::multipart_file_body` for TikTok file upload.
- Build one `reqwest::Client` per call OR cached client: build with `reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(30)).redirect(reqwest::redirect::Policy::none())` — never follow redirects with Authorization headers!
- Clippy workspace denies `unwrap_used`, `expect_used`, `panic` — use `?`, `map_err`, pattern matching, `.unwrap_or_default()` (allowed), never `.unwrap()`, `expect()`, `panic!`, `todo!`, `unimplemented!`.
- Never spawn blocking work or hold DB transactions across provider HTTP calls (claim in short tx → commit → HTTPS → short tx to persist result).

---

## 6. User flows & Stitch screen mapping (project `16224502689391426209`)

Stitch AI-generation endpoints (`generate_screen_from_text`, `generate_variants`, `edit_screens`) are disabled for this DESIGN_V2 project (`Precondition check failed`), so designs were authored via Stitch MCP `update_screen` (`html_code`) inside the screens' exact dark Open-Engage shell (`#09090B`, sidebar `w-[232px]`, brand header, sticky 52px top bar, `font-headline`/`font-label` tokens). Original `<main>` and page scripts were preserved losslessly inside `<template id="archived-original-main">` on repurposed screens. All 7 screens also gained an `Integrations` item in the sidebar Operations group.

| Stitch canvas label | Position on canvas | Screen instance id | Flow it specifies |
| --- | --- | --- | --- |
| `Marketplace — Discover & Connected Apps` | x=1060, y=2130 | `node_7996641846208419697` | `/integrations` — KPIs (connected apps, active flows, profiles synced 24h, needs attention), Discover / Connected apps tabs, search, category chips, 7 real 3rd-party cards with capabilities/status/`Connect`/`Manage`/`Reconnect`, Signed Webhooks & HTTP API built-in cards, roadmap strip, Connected apps table (account, active flows, last test, status, actions). |
| `Connector Setup — Connect Meta (Wizard)` | x=2600, y=2130 | `node_8255014988110076207` | `/integrations/setup?provider=meta` — 4-step stepper (1 Connect, 2 Target, 3 Map & test [shown active], 4 Review & activate), OAuth/system-token summary, capability tabs (Custom Audience sync / Conversions API events), segment + audience mapping, identifier priority, remove-on-exit & erasure toggles, event mapping table (`order_completed`→`Purchase`, etc.), hashed sample payload preview, non-destructive Connection test card (`Test passed` with latency + `Run test again`), Meta Test Events `test_event_code` field, initial backfill option, `Create & activate flow` / `Save paused` / `Back`. |
| `Sync Runs & Delivery Inspector` | x=4140, y=2130 | `node_1265031626732512867` | `/integrations/sync-runs` — KPIs (delivered 24h + success %, queued/in-flight, retrying, needs action), provider & status filters, batches table (flow/partner, type, items, status pill `Delivered`/`Running`/`Retry 2/6`/`Auth failed`/`Partial`, provider ref), Delivery Inspector panel with redacted request preview (hashed `em`, stripped auth/query params), failures grouped by reason with `retriable` label, `Replay batch` and `Replay retriable` buttons. |
| `Journey Canvas — Partner Sync Step` | x=4140, y=70 | `node_16262879468712407063` | `partner_sync` journey node (`flow_id`, `op` `add`/`remove`, error behavior `fail` vs `continue` — note: queue-based async sends record errors on flows/runs without stalling user progression by default; `on_error` `continue` default skips sync if flow inactive, `fail` fails run step like `webhook` node) and continuous segment sync bindings panel (`Add destination`, per-segment status/progress, `Sync now`, erasure removal note). |
| `Governance — Team, Roles & OAuth Apps` | x=5680, y=70 | `node_1306407409869331517` | OAuth app env configuration indicators, callback URL to register in Meta/Google/TikTok developer consoles, scopes, developer token presence status, audit log guarantee. |

*(Existing `Overview`, `Segment Builder` and `Governance` Team section remain intact. Segment-level sync is reached from Integrations `/integrations?tab=flows&segment_id=<uuid>` filter or Connector detail flows; we do not edit `SegmentDetail.tsx` so existing uncommitted segment work stays untouched.)*

### End-to-end user journeys supported
1. **OAuth connect → flow activate**: Admin opens Marketplace → Meta `Connect` → `/integrations/setup?provider=meta` → clicks `Connect with Meta` (plain `<a href="/v1/connectors/oauth/meta/start">` 302 redirect) → Meta consent → `GET /integrations/oauth/callback` verifies HMAC state + expiry, exchanges code, exchanges long-lived token, stores AES-GCM encrypted connection row, audits `connector.oauth.connected`, 302 redirects to `/integrations/setup?provider=meta&connection_id=<id>` → wizard loads connection and advances to Step 2 → user picks segment & capability, maps identifiers/events → `Save draft & test` → Test passes → Step 4 chooses `Sync current members now` and clicks `Activate` → flow `active`, optional snapshot job enqueued immediately → user watches `Sync Runs & Delivery Inspector`.
2. **Manual token/API key connect**: Same wizard Step 1 with provider-specific credential fields (token/API key shown only as password input and sent once to `POST /v1/connectors/connections` over same-origin TLS, never written to localStorage/sessionStorage or analytics).
3. **Continuous segment sync**: Segment `High-value cart abandoners` bound to Meta Custom Audience. User enters segment → `segment.membership.changed` (`entered`) in same tx creates `connector_deliveries` (`op='add'`) + job → worker batches ≤2,500 hashed emails → Meta `/{audience_id}/users` with session tracking. User exits → `op='remove'` → Meta `DELETE /{audience_id}/users`. Profile GDPR-erased → `profile.deleted` triggers audience `remove` (and cancels pending adds on recovery where applicable).
4. **Real-time event forwarding**: `order_completed` ingested via `/v1/track` → inside ingestion tx `insert_journey_signal` fans out to active `event_forward` flows matching `target` → worker builds CAPI/TikTok/GA4 payloads with `event_id` dedupe and hashed vault identifiers → delivers and records previews in `connector_deliveries`.
5. **CRM record sync & team alerts**: HubSpot `record_sync` upserts contacts on segment entry or `Sync now` snapshot (100/call); Slack `notification` posts formatted alert on segment entry or lifecycle event.
6. **Token expiry handling**: Meta/TikTok/Google returns invalid-token error → worker marks connection `needs_attention` and pauses its active flows, surfaces banner + `Reconnect` in Marketplace and `Auth failed` in Sync Runs → user reconnects via OAuth or new token → `Test connection` passes → re-`Test flow` (required because fingerprint changed) → reactivate.
7. **Journey step**: Journey builder adds `partner_sync` node (`flow_id` of an `audience_sync` flow, `op` `add` or `remove`) with `next` outgoing edge → when a user traverses the node, `enqueue_partner_sync_node` inserts `journey_step` delivery + job transactionally with run lease check and advances node to `next`.

---

## 7. API surface (`/v1` prefix, `Scope::Read` for GET, `Scope::Admin` for mutations; OAuth callback in plain routes)

Exact JSON shapes in `CONTRACTS.md` §8. Summary:
- `GET /v1/connectors/catalog` — `{data: [...catalog entries...], env: {meta_oauth, google_oauth, google_developer_token, tiktok_oauth}}` (booleans only).
- `GET /v1/connectors/connections` — `{data: [...conn_json...]}`.
- `POST /v1/connectors/connections` — `{provider, name, auth_type?, credentials: {...}, public_config?: {...}}` → `201` `conn_json`.
- `GET /v1/connectors/connections/{connection_id}` — `{connection: conn_json, flows: [flow_json...]}`.
- `PATCH /v1/connectors/connections/{connection_id}` — `{name?, public_config?, credentials?}` → `conn_json` (rotating credentials re-encrypts, updates nonce, clears test fields, returns updated `conn_json`).
- `DELETE /v1/connectors/connections/{connection_id}` — `204` (or `409` if active flows exist and `?force=true` not given — default refuse active flows with clear error code `active_flows_exist`, `?force=true` deletes connection and cascades flows/deliveries).
- `POST /v1/connectors/connections/{connection_id}/test` — runs provider `test_connection` (and refreshes OAuth token if needed, persisting refreshed encrypted token) → `{ok: true, latency_ms, detail, provider_ref?}` or HTTP 200 with `{ok: false, ...}`? Use **HTTP 200 `{ok: bool, status, latency_ms, detail, tested_at}`** so UI renders pass/fail card cleanly without toast errors (pass `quiet: true` from UI). Always updates `last_test_*` on connection.
- OAuth (session `Scope::Admin` required for start; callback verifies HMAC state):
  - `GET /v1/connectors/oauth/{provider}/start` (`provider` in `meta`, `google_ads`, `tiktok`) → `302 Location` to provider dialog. Redirect URI = `{base}/integrations/oauth/callback` where `{base}` = `OPENENGAGE_PUBLIC_URL` env if set else `request_base(&request)`. State = HMAC-signed `nonce.exp.mac` binding `provider` + actor id. Also PKCE S256 for Google (`code_challenge`, `code_challenge_method=S256` with verifier inside signed state or cookie — keep stateless signed state carrying random verifier? Simpler: omit PKCE for confidential server clients using client_secret — Meta, Google web client and TikTok all support standard client_secret code exchange without PKCE; Google OAuth works with `access_type=offline&prompt=consent` to obtain `refresh_token`).
  - `GET /integrations/oauth/callback` (registered via `register_plain`) — exchanges code via `open_engage_connectors::providers::oauth`, encrypts tokens JSON `{"access_token":..., "refresh_token":..., "token_type":..., "expires_at":...}` (TikTok also captures `advertiser_ids` into `public_config.advertiser_ids` and sets `advertiser_id` if single; Meta sets `expires_at` via `expires_in`; Google sets `expires_at` from `expires_in`), `public_config` stores safe identifiers only. Redirects `302` to `/integrations/setup?provider={p}&connection_id={uuid}` on success, or `/integrations/setup?provider={p}&oauth_error={urlencoded message}` on failure (never puts tokens in redirect URL!).
- Flows:
  - `GET /v1/connectors/flows?connection_id=&segment_id=` → `{data: [flow_json...]}` (`flow_json` includes joined `provider`, `connection_name`, `test_status` computed via fingerprint match: `"tested"` vs `"untested"`, plus `tested_ok: bool`).
  - `POST /v1/connectors/flows` — `{connection_id, name, kind, segment_id?, target}` → `201` `flow_json` (always starts `status='paused'` regardless of client-supplied status).
  - `GET /v1/connectors/flows/{flow_id}` → `flow_json`.
  - `PATCH /v1/connectors/flows/{flow_id}` — `{name?, target?, segment_id? (nullable), status?}` — if `target`/`segment_id` changes, clear `tested_config_sha256` (unless status stays paused; always clear on target change for safety). If `status == 'active'` requested: verify `flow.tested_config_sha256 == flow_fingerprint(updated_flow, connection)` and `connection.status == 'connected'`, else `409` problem code `flow_test_required` (`Run flow test with current settings before activating`). On success activating clears `last_error`.
  - `DELETE /v1/connectors/flows/{flow_id}` → `204` (cascades deliveries; jobs become no-ops).
  - `POST /v1/connectors/flows/{flow_id}/test` — non-destructive target test via provider `test_target` (if `test_event_code` set on Meta event flow and client sends `{"send_test_event": true}` optional body — support optional `{"send_test_event": bool}` default false: when true on Meta `event_forward` with `test_event_code` set, sends ONE synthetic test event `{event_name: first mapped target or "PageView", event_id: "oe_test_<uuid>", user_data: {external_id: [sha256("openengage-test")]}}` via CAPI with `test_event_code` so user sees it in Meta Test Events!). Records `tested_config_sha256` via `record_flow_test` when pass → returns `{ok, latency_ms, detail, flow: flow_json}`.
  - `POST /v1/connectors/flows/{flow_id}/sync` — `{mode?: "snapshot"|"add"}` → enqueues `audience_snapshot` (or for `record_sync` `record_snapshot`? Keep one snapshot kind `audience_snapshot` that worker pages segment members and enqueues child batches with appropriate `kind`/`op` based on `flow.kind` — works for `audience_sync` AND `record_sync`!). Requires flow `status='active'` and `tested_ok` else `409 flow_not_active` / `flow_test_required`. Returns `202 {delivery_id, status: "queued"}` (creates the parent snapshot delivery row + job so `Sync now` is immediately visible in Sync Runs!).
- Deliveries:
  - `GET /v1/connectors/deliveries?flow_id=&connection_id=&provider=&status=&limit=&cursor_created_at=&cursor_id=` → `{data: [delivery_list_json...], summary: {delivered_24h, queued, retrying, needs_action}, next_cursor: string|null}` (`delivery_list_json` omits `payload`, `request_preview`, `response_preview` bodies except small summary; `next_cursor` opaque base64 or `<rfc3339>_<uuid>` string).
  - `GET /v1/connectors/deliveries/{delivery_id}` → `delivery_detail_json` (includes `payload`, `request_preview`, `response_preview` — all already redacted/non-PII, `payload` contains user_ids + non-PII scalar params only).
  - `POST /v1/connectors/deliveries/{delivery_id}/replay` → `202 {delivery_id: new_id}` (allowed on `failed`, `dead`, `cancelled`, `partial`; if flow paused → still enqueue? Require flow active (`409 flow_not_active`) so replays don't silently sit — clear UI hint).
  - `POST /v1/connectors/deliveries/replay-batch` — `{flow_id?, limit?}` → replays up to `limit` (default 100, max 500) retriable (`status IN ('failed','dead')` or `partial` with retriable failure reasons) deliveries whose flows are `active` → `202 {replayed: n, delivery_ids: [...]}`.

### Inertia routes (session-gated via `gate(&request, svc)` like existing `integrations_index`)
- `GET /integrations` and `/console/integrations` → Inertia `Dashboard/Integrations` (keeps `integrations: {data: [...]}` catalog entries including all existing 7 built-ins + 7 real 3rd-party cards + roadmap entries with `provider_id` / `capabilities` / `action_href` set so old `IntegrationEntry` fields still exist; PLUS new props `connections: {data: [...conn_json]}`, `flows: {data: [...flow_json]}`, `summary: {connected_apps, active_flows, profiles_synced_24h, needs_attention}`, `env: {...}`).
- `GET /integrations/setup` and `/console/integrations/setup` (`?provider=`, `?connection_id=`, `?flow_id=`) → Inertia `Dashboard/ConnectorSetup` props `{provider, initial_connection_id, initial_flow_id, initial_connection: conn_json|null, initial_flow: flow_json|null, connections: [...conn_json for provider...], segments: [{segment_id, name, member_count}], catalog_entry: {...}|null, oauth_start_url: string|null, env: {...}, session}`.
- `GET /integrations/sync-runs` and `/console/integrations/sync-runs` (`?flow_id=`, `?status=`, `?provider=`, `?connection_id=`) → Inertia `Dashboard/ConnectorRuns` props `{deliveries: {data: [delivery_list_json], next_cursor}, summary: {delivered_24h, queued, retrying, needs_action}, flows: [...flow_json], connections: [...conn_json], filters: {flow_id, status, provider, connection_id}, session}`.

---

## 8. Worker swarm execution strategy

Model & runtime: **Orca `opencode2` agent with `--model opencode-go/muse-ember-1.1`**, `--worktree current` (shared working tree so all existing uncommitted work is preserved), `--environment local`, all inside one new Orca Run (`run-create`). Tasks created explicitly via `orca orchestration task-create` with `--spec-file` and `--deps`, then started in dependency order **at most 4 workers concurrently** via the POSIX parallel-start pattern from one shell command. After starting a batch we **end our turn** and let Orca wake us on `worker_done` / `question` / `escalation` (never poll or watch-loop).

**Why workers do not run tests during waves (explicit user instruction)**: User requested *"Do not block yourself with testing after all make the run the tests"*. Workers implement their complete assigned files, never edit files outside their ownership list, never run `cargo test`/`vitest`/`npm build` loops waiting on other workers' WIP. Wave 1's frozen contracts + pre-declared stub modules mean every Wave 2/3 worker compiles against fixed interfaces with zero shared files edited by two workers. After Wave 1 only, the coordinator runs a single fast `cargo check` on foundation crates to guarantee stubs compile before launching downstream workers. After **all** implementation workers report `worker_done`, coordinator runs the full test/build suite and launches a **Fix/Test Swarm** (up to 4 `muse-ember-1.1` workers on disjoint areas + new test files) until tests, typecheck, build and PostgreSQL integration tests pass.

| Wave | Task ID label | Scope (exclusive file ownership) | Concurrency |
| --- | --- | --- | --- |
| 1 | `t01-foundation` | Migrations + DDL + storage `delivery/connectors.rs` + `outbox.rs`/`ingestion.rs` 1-line hooks + `providers/{mod,common,oauth}.rs` + 7 provider stub files with frozen 6-fn signatures + engine `connectors` module stub tree + `app.rs` tick + `handlers/connectors*` stub tree & routes + `dashboard` routes + `dashboard/connectors.rs` stub + `flow_exists`/`audience_flow_exists` + `insert_partner_sync` storage helper | 1 worker (must finish & pass `cargo check` before others start) |
| 2/3 pool (FIFO, 4 running at a time) | `t02-meta` | `crates/connectors/src/providers/meta.rs` only | pool ≤ 4 |
| | `t03-google-ads` | `crates/connectors/src/providers/google_ads.rs` only | pool ≤ 4 |
| | `t04-tiktok` | `crates/connectors/src/providers/tiktok.rs` only | pool ≤ 4 |
| | `t05-ga4-slack` | `crates/connectors/src/providers/ga4.rs`, `slack.rs` only | pool ≤ 4 |
| | `t06-hubspot-mailchimp` | `crates/connectors/src/providers/hubspot.rs`, `mailchimp.rs` only | pool ≤ 4 |
| | `t07-engine-runtime` | `crates/engine/src/connectors.rs` and `crates/engine/src/connectors/*.rs` (pre-declared files only) | pool ≤ 4 |
| | `t08-api-connections-oauth` | `apps/openengage/src/http/handlers/connectors/connections.rs`, `.../oauth.rs` | pool ≤ 4 |
| | `t09-api-catalog-flows` | `apps/openengage/src/http/handlers/connectors/catalog.rs`, `.../flows.rs` | pool ≤ 4 |
| | `t10-deliveries-inertia` | `apps/openengage/src/http/handlers/connectors/deliveries.rs`, `apps/openengage/src/http/handlers/dashboard/integrations.rs`, `.../dashboard/connectors.rs` | pool ≤ 4 |
| | `t11-frontend-marketplace` | `Integrations.tsx`, `ConnectorSetup.tsx` (new), `ConnectorRuns.tsx` (new), `lib/connectors.ts` (+test), `lib/integrations.ts` (+test), `lib/navigation.ts` (+test only if changed), `components/connectors/*.tsx` (new) | pool ≤ 4 |
| | `t12-journey-partner-sync` | `crates/engine/src/journeys/definitions.rs`, `transitions.rs`, `apps/openengage/resources/js/lib/journeyGraph.ts` (+`.test.ts`), `pages/Dashboard/JourneyDetail.tsx`, `components/journeys/JourneyCanvas.tsx` (plus `crates/engine/src/journeys/` node-dispatch files only if `webhook` node appears in another file under `crates/engine/src/journeys/` — verify with grep first; nobody else touches `crates/engine/src/journeys/`) | pool ≤ 4 |

All 11 pool tasks depend on `t01` (`--deps '["<t01_task_id>"]'` in `task-create`) and on nothing else, because all cross-module contracts and route/module registrations are frozen by `t01`.

---

## 9. Testing & verification plan (executed AFTER all implementation waves finish)

1. **Static & unit verification (coordinator + Fix swarm)**:
   - `cargo check --workspace` then `cargo clippy --workspace --all-targets` (zero warnings in new files; respect `unwrap_used`/`expect_used`/`panic` deny).
   - `cargo test -p open-engage-connectors`, `cargo test -p open-engage-engine --lib`, `cargo test -p openengage --lib`.
   - Frontend: `cd apps/openengage && npm run types:check` (verify package script name via `package.json`), `npm test` / `npx vitest run`, and production `npm run build`.
2. **Disposable PostgreSQL 18 integration tests** (pattern: `docker run -d postgres:18` on a free loopback port, `OPENENGAGE_TEST_DATABASE_URL` for `crates/testkit::TestDb::fresh()` — never touch the running app on port 8080):
   - Migration `up()` on fresh DB and **twice on existing DB** (idempotency + `AlreadyApplied` branch creates connector tables and updates `delivery.jobs` kind CHECK without losing existing `delivery.send` jobs).
   - Storage CRUD + secret non-leakage (`serde_json::to_string` of API JSON contains no token string), `public_config` secret-key rejection.
   - Fan-out tests: segment membership `entered`/`exited` creates `connector_deliveries` and `delivery.jobs` atomically; `insert_journey_signal` fans out custom events only to matching `event_forward` flows; duplicate dedupe_key does not duplicate deliveries; `remove_on_exit=false` and `remove_on_erasure` behavior; `profile.deleted` removal enqueue.
   - Fingerprint gate: activate without test → `409 flow_test_required`; after test → active; changing `target` or rotating connection secret → old fingerprint invalid, worker cancels/refuses stale send.
   - End-to-end worker + HTTP mock server (tokio `TcpListener` on `127.0.0.1:0` capturing raw HTTP requests and returning canned responses per env `OPENENGAGE_*_BASE_URL` overrides):
     - Meta Custom Audience add/remove payload shape (`schema`, `data`, `session`, SHA-256 of known email) and CAPI payload (`event_id`, `event_time` unix, hashed `em`, `test_event_code` when set, no plaintext email anywhere in body, access_token not persisted in `response_preview`/`request_preview`).
     - Google Ads OAuth refresh when expired + `developer-token`/`login-customer-id` headers + `OfflineUserDataJob` create → addOperations (`partialFailure: true`) → run sequence + `partialFailureError` parsing into `failure_summary`.
     - TikTok multipart upload (proper boundary, `file_signature` MD5) → `create`/`update` snake_case body, `Access-Token` header, `code != 0` with HTTP 200 treated as error (`40105` → auth failure pauses flows!), `pixel/track/` one object per call with ISO 8601 `timestamp` and hashed `context.user.email`.
     - GA4 `/mp/collect` body ≤25 events and `/debug/mp/collect` test parsing `validationMessages`; no `api_secret` in stored URLs.
     - Slack `{"ok": false, "error": "invalid_auth"}` with HTTP 200 triggers auth failure + flow pause.
     - HubSpot batch upsert ≤100 inputs and `idProperty` handling.
     - Journey `partner_sync` node enqueue + advance and lease-loss conflict.
     - HTTP route tests on real server (`OPENENGAGE_TEST_DATABASE_URL` + `testkit`) for auth matrix (read-only key cannot create/test/activate; admin can), OAuth state signature/expiry tamper rejection, OAuth callback redirect safety, `public_config` secret rejection, replay.

---

## 10. Risks & mitigations

- **No live Meta/Google/TikTok sandbox accounts in this environment** → Wire-level tests use local HTTP mock servers with env base URL overrides and real documented request/response schemas verified from Context7 source code; live external accounts require the user to supply their own OAuth app credentials or tokens in Governance/env and paste into wizard (OAuth callback URL and exact env names are surfaced in UI).
- **Google Ads basic-access developer token required by Google** for Customer Match production upload → surfaced clearly in wizard prerequisites (`OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN`, MCC `login_customer_id`), testable against mock server here.
- **TikTok 1,000-user minimum & async DMP matching** → shown in setup and delivery failure grouping (`audience_min_size` non-retriable Permanent error so batches aren't retried forever below 1,000).
- **Shared dirty worktree from earlier waves** → `t01..t12` touch disjoint files and never reset/revert existing uncommitted changes (`git checkout`/`git reset` forbidden in worker specs).

# FROZEN Cross-Module Contracts — Third-Party Marketplace

Read together with `PLAN.md`. Binding for `t01`..`t12`.

## 0. Global rules for every worker
- **Edit ONLY the files listed under "You may edit" in your task spec.** Never edit `Cargo.toml`, `package.json`, lockfiles, or another worker's file. Never run `git checkout`, `git reset`, `git clean`, `git stash`, or `git commit`. Preserve all pre-existing uncommitted changes in the shared worktree.
- Workspace Rust lints deny `unwrap_used`, `expect_used`, `panic` — never write `.unwrap()`, `.expect(...)`, `panic!`, `todo!`, `unimplemented!`. Use `?`, `match`, `if let`, `.unwrap_or_default()`, `.unwrap_or(...)`.
- **Testing rule (user instruction: tests run after development)**: Do NOT run `cargo test`, `vitest`, `npm run build`, or full-workspace `cargo build`/`cargo test` during development waves. Tests run after ALL implementation waves complete. You MAY run at most one quick targeted `cargo check -p <one-crate>` near the end for self-checking, understanding that compile errors in OTHER workers' files are NOT yours to fix — never edit another worker's file. Report cross-module issues in your final summary.
- Never log, print, return in JSON, or persist unencrypted tokens/API keys/secrets. Never persist URL query strings containing `access_token` or `api_secret`.
- Do not touch `delivery.destinations` handlers/tables, `SegmentDetail.tsx`, `Overview.tsx`, or `crates/storage/src/delivery/model.rs` (except `t01` nowhere — `t01` doesn't edit `model.rs` either).

---

## 1. Database DDL (schema `delivery`)

`t01` puts non-`IF NOT EXISTS` tables + indexes + updated `delivery.jobs.kind` CHECK into `docs/specs/02-database-schema.sql`, AND `pub const CONNECTOR_MARKETPLACE_UPGRADE: &str` (idempotent `CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`, and `DO $$ ... $$` block replacing the `delivery.jobs` kind check constraint dynamically found via `pg_constraint` where `conrelid='delivery.jobs'::regclass AND contype='c' AND pg_get_constraintdef(oid) LIKE '%delivery.webhook%'`) into `crates/migrators/src/lib.rs`. Execute `CONNECTOR_MARKETPLACE_UPGRADE` via `sqlx::raw_sql(CONNECTOR_MARKETPLACE_UPGRADE).execute(&mut *tx).await?;` in BOTH branches of `up()` right after `STITCH_WORKFLOWS_UPGRADE` (`AlreadyApplied` and fresh). Do NOT change `JOURNEY_WEBHOOK_UPGRADE` / `SWEEP_CURSOR_UPGRADE` etc.

Tables and columns (exact names/types — write identical DDL in SQL file and upgrade const):

`delivery.connector_connections`:
- `connection_id uuid PRIMARY KEY DEFAULT uuidv7()`
- `provider text NOT NULL CHECK (provider IN ('meta','google_ads','google_analytics','tiktok','hubspot','mailchimp','slack'))`
- `name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200)`
- `status text NOT NULL DEFAULT 'connected' CHECK (status IN ('connected','needs_attention','paused','disconnected'))`
- `auth_type text NOT NULL DEFAULT 'token' CHECK (auth_type IN ('oauth','token','api_key','basic'))`
- `credentials_ciphertext bytea NOT NULL`
- `credentials_nonce bytea NOT NULL CHECK (octet_length(credentials_nonce) = 12)`
- `secret_version integer NOT NULL DEFAULT 1 CHECK (secret_version >= 1)`
- `public_config jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(public_config) = 'object')`
- `last_tested_at timestamptz`, `last_test_status text CHECK (last_test_status IS NULL OR last_test_status IN ('passed','failed'))`, `last_test_error text`, `last_test_latency_ms integer`, `health_detail text NOT NULL DEFAULT ''`
- `created_by text`, `created_at timestamptz NOT NULL DEFAULT now()`, `updated_at timestamptz NOT NULL DEFAULT now()`
- index `(provider, status)`

`delivery.connector_flows`:
- `flow_id uuid PRIMARY KEY DEFAULT uuidv7()`
- `connection_id uuid NOT NULL REFERENCES delivery.connector_connections (connection_id) ON DELETE CASCADE`
- `name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200)`
- `kind text NOT NULL CHECK (kind IN ('audience_sync','event_forward','record_sync','notification'))`
- `status text NOT NULL DEFAULT 'paused' CHECK (status IN ('active','paused','error'))`
- `segment_id uuid REFERENCES segments.segment_defs (segment_id) ON DELETE CASCADE`
- `target jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(target) = 'object')`
- `tested_config_sha256 text`, `last_run_at timestamptz`, `last_error text`
- `created_at timestamptz NOT NULL DEFAULT now()`, `updated_at timestamptz NOT NULL DEFAULT now()`
- indexes `(connection_id, status)`, partial `(segment_id) WHERE segment_id IS NOT NULL`

`delivery.connector_deliveries`:
- `delivery_id uuid PRIMARY KEY DEFAULT uuidv7()`
- `flow_id uuid NOT NULL REFERENCES delivery.connector_flows (flow_id) ON DELETE CASCADE`
- `kind text NOT NULL CHECK (kind IN ('audience_batch','audience_snapshot','event','record','notification','journey_step'))`
- `op text NOT NULL CHECK (op IN ('add','remove','replace','upsert','send'))`
- `subject_id text`, `dedupe_key text NOT NULL CHECK (char_length(dedupe_key) BETWEEN 1 AND 255)`
- `payload jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(payload) = 'object')`
- `status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','delivered','partial','failed','dead','cancelled'))`
- `attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0)`, `max_attempts integer NOT NULL DEFAULT 6 CHECK (max_attempts BETWEEN 1 AND 50)`
- `due_at timestamptz NOT NULL DEFAULT now()`, `lease_id uuid`, `lease_until timestamptz`
- `last_status_code integer`, `last_error text`, `provider_ref text`
- `item_count integer NOT NULL DEFAULT 0 CHECK (item_count >= 0)`, `success_count integer NOT NULL DEFAULT 0 CHECK (success_count >= 0)`, `failed_count integer NOT NULL DEFAULT 0 CHECK (failed_count >= 0)`
- `failure_summary jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(failure_summary) = 'array')`
- `request_preview jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(request_preview) = 'object')`
- `response_preview jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(response_preview) = 'object')`
- `replay_of uuid`, `created_at timestamptz NOT NULL DEFAULT now()`, `updated_at timestamptz NOT NULL DEFAULT now()`, `delivered_at timestamptz`
- `UNIQUE (flow_id, dedupe_key)`
- indexes `(created_at DESC, delivery_id DESC)`, `(flow_id, created_at DESC, delivery_id DESC)`, `(status, due_at)`

`delivery.jobs` kind CHECK list (12 values — keep all 11 existing):
`'delivery.send','delivery.webhook','journey.advance','segment.reconcile','segment.snapshot','partition.maintenance','retention.purge','erasure.step','export.csv','import.batch','maintenance.cleanup','connector.deliver'`.
`migrators::down` already drops `delivery` CASCADE — no change needed.

`secret_version` bumps ONLY on explicit user credential rotation (`update_connection` when `patch.credentials_ciphertext.is_some()`). Transparent OAuth refresh (`save_connection_credentials`) never bumps `secret_version` and never clears `last_test_status`.

---

## 2. Connectors crate (`crates/connectors/src/providers/`)

`crates/connectors/src/lib.rs` adds `pub mod providers;` (keep `pub mod push; pub mod ses; pub mod twilio; pub mod webhooks;` and all existing items untouched).

### 2.1 `common.rs` (written fully by `t01`, FROZEN afterwards)

Exact public items:
```rust
pub const GRAPH_API_VERSION_DEFAULT: &str = "v25.0";

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum ProviderError {
    #[error("provider config: {0}")]
    Config(String),
    #[error("provider retryable ({status:?}): {message}")]
    Retryable { status: Option<u16>, message: String, retry_after_secs: Option<u64> },
    #[error("provider permanent ({status:?}): {message}")]
    Permanent { status: Option<u16>, reason: String, message: String, auth_invalid: bool },
    #[error("provider ambiguous: {0}")]
    Ambiguous(String),
}
impl ProviderError {
    pub fn is_auth_invalid(&self) -> bool;
    pub fn status_code(&self) -> Option<u16>;
    pub fn retry_after_secs(&self) -> Option<u64>;
    pub fn safe_message(&self) -> String;
}
impl From<reqwest::Error> for ProviderError;

#[derive(Debug, Clone, PartialEq)]
pub struct UserIdentifiers {
    pub user_id: String,
    pub email: Option<String>,
    pub phone: Option<String>,
    pub external_id: Option<String>,
    pub attributes: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventItem {
    pub event_id: String,
    pub event_name: String,          // already mapped via map_event_name by engine
    pub occurred_at: DateTime<Utc>,
    pub user: Option<UserIdentifiers>,
    pub properties: Value,           // sanitized non-PII object (plus may include fbc/fbp/ttp strings — Meta adapter extracts them into user_data and omits from custom_data)
    pub event_source_url: Option<String>,
    pub ip_address: Option<String>,
    pub user_agent: Option<String>,
    pub extra: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudienceOp { Add, Remove, Replace }

#[derive(Debug, Clone)]
pub struct AudienceBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub op: AudienceOp,
    pub users: Vec<UserIdentifiers>,
    pub session_id: Option<i64>,
    pub estimated_total: i64,
    pub batch_seq: i64,              // 1-based
    pub last_batch_flag: bool,
    pub is_first_batch: bool,
}

#[derive(Debug, Clone)]
pub struct EventBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub events: Vec<EventItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOp { Upsert }

#[derive(Debug, Clone)]
pub struct RecordBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub op: RecordOp,
    pub users: Vec<UserIdentifiers>,
}

#[derive(Debug, Clone)]
pub struct NotificationBatch {
    pub target: Value,
    pub conn_config: Value,
    pub credentials: Value,
    pub text: String,                // already rendered by engine from target.text_template
    pub user_ids_sample: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct TestOutcome {
    pub ok: bool,
    pub latency_ms: i64,
    pub detail: String,
    pub provider_ref: Option<String>,
    pub new_credentials: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct BatchOutcome {
    pub status_code: u16,
    pub provider_ref: Option<String>,
    pub item_count: i32,
    pub success_count: i32,
    pub failed_count: i32,
    pub failure_summary: Value,      // JSON array of {"reason": "...", "count": n, "retriable": bool}
    pub request_preview: Value,      // JSON object, redacted (no plaintext email/phone, no tokens, no query strings)
    pub response_preview: Value,     // capture_json output (redacted, bounded)
    pub target_updates: Value,       // JSON object (e.g. {"audience_id":"..."} or {"user_list_resource_name":"..."}) or {}
    pub new_credentials: Option<Value>, // Some(updated credentials) if Google OAuth access token refreshed inside send_*
}

#[derive(Debug, Clone)]
pub struct HttpRequestSpec {
    pub method: reqwest::Method,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<Vec<u8>>,
    pub content_type: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub ok: bool,                    // 200..=299
    pub body: String,                // up to 1MB raw response text for adapter parsing in memory ONLY
    pub capture: ProviderResponseCapture, // redacted + bounded, safe to store in response_preview via capture_json
    pub retry_after: Option<String>,
}
```

Free functions in `common.rs` (all `pub`):
- `sha256_hex(input: &str) -> String`
- `md5_hex(data: &[u8]) -> String` — pure Rust RFC 1321 MD5, unit-test `"abc"` (`900150983cd24fb0d6963f7d28e17f72`) and `""` (`d41d8cd98f00b204e9800998ecf8427e`).
- `normalize_email(email: &str) -> String` (lowercase + trim)
- `normalize_email_google(email: &str) -> String` (normalize_email; `googlemail.com`→`gmail.com`; `gmail.com` local part remove `.` and cut at `+`)
- `normalize_phone_digits(phone: &str) -> String` (ASCII digits only, strip leading `00`)
- `identifier_for_user(user: &UserIdentifiers, priority: &[String]) -> Option<(String, String)>` — first non-empty (`kind: "email"|"phone"|"external_id"`, raw value); if `priority` empty use `["email","phone","external_id"]`. Trim empties.
- `non_pii_props(props: &Value, max_keys: usize, max_str_len: usize) -> Value` — JSON object: primitives (bool/number/string truncated to `max_str_len` chars) + arrays of ≤20 scalars; skip keys containing case-insensitive `email`, `phone`, `token`, `secret`, `password` OR starting with `__oe_`; max `max_keys`.
- `redact_secrets(text: &str, secrets: &[&str]) -> String` — replace each secret with `chars().count() >= 4` by `"[redacted]"`.
- `safe_url_no_query(url: &str) -> String` — `scheme://host[:port]/path` (strip userinfo, query, fragment) via `url::Url::parse`.
- `capture_json(c: &ProviderResponseCapture) -> Value` — `{"status_code":..., "headers":..., "body":..., "truncated":...}`.
- `execute_request(client: &reqwest::Client, spec: &HttpRequestSpec, secrets: &[&str]) -> Result<HttpReply, ProviderError>`:
  - Builds `client.request(spec.method.clone(), &spec.url)`, applies all `spec.headers`, if `spec.body.is_some()` and no `Content-Type` in `spec.headers` (case-insensitive) and `spec.content_type` Some → `.header(reqwest::header::CONTENT_TYPE, ct)`, `.body(bytes)`.
  - `.send().await` — on `reqwest::Error` returns `Err(ProviderError::from(e))` (never includes `spec.url` in error strings!). NEVER include `spec.url` in any `ProviderError` message!
  - Capture `status`, `retry_after` header (`headers.get("retry-after")`), read `text()` (`let raw = resp.text().await` — map err via `ProviderError::from`), truncate raw to ≤1MB chars for `HttpReply.body`; build `capture` via `capture_response(status, &headers, &redact_secrets(&body_for_capture, secrets))` where `body_for_capture` is ≤ 16384 chars of redacted raw so long bodies still show start; also redact secret strings in `capture.headers` values (rebuild `BTreeMap` if needed).
  - Returns `Ok(HttpReply)` for every HTTP status (adapters inspect `reply.ok` and envelopes).
- `classify_http_error(status: u16, retry_after: Option<&str>, body_text: &str, secrets: &[&str]) -> ProviderError`:
  - Extract message from JSON (`body.error.message` | `body.message` | `body.error` if string | `body.error_message`) else first 300 chars of redacted body; redact with `secrets`, cap 400 chars. Extract error code/reason hints too if helpful.
  - `429` → `Retryable` with `retry_after_secs` parsed from `retry_after` header (u64) or JSON `retry_after` / `retry_after_secs` field if present.
  - `408 | 409 | 425 | 500..=599` → `Retryable` (`retry_after_secs` if given).
  - `401` → `Permanent { auth_invalid: true, reason: "auth_invalid", ... }`; `403` → `Permanent { auth_invalid: true, reason: "forbidden", ... }`.
  - Other → `Permanent { auth_invalid: false, reason: "invalid_request", status: Some(status), ... }`.
- `multipart_file_body(boundary: &str, text_fields: &[(&str, &str)], file_field: &str, file_name: &str, file_bytes: &[u8]) -> (String, Vec<u8>)` — returns `("multipart/form-data; boundary={boundary}", body)` with CRLF endings, `Content-Disposition: form-data; name="{k}"` per text field, and file part `Content-Disposition: form-data; name="{file_field}"; filename="{file_name}"` + `Content-Type: application/octet-stream`, ending with `--{boundary}--\r\n`.
- `env_base_url(env_key: &str, default: &str) -> String` — env non-empty trimmed of trailing `/`, else default trimmed of trailing `/`.
- `batch_size(provider: &str, kind: &str) -> usize` lookup table:
  - `("meta","audience")` 2500, `("meta","event")` 200
  - `("google_ads","audience")` 5000
  - `("tiktok","audience")` 5000, `("tiktok","event")` 20
  - `("google_analytics","event")` 25
  - `("hubspot","record")` 100
  - `("mailchimp","audience")` 25
  - `("slack","notification")` 10
  - `_` → 100
- `flow_matches_event(target: &Value, event_type: &str) -> bool` — `target.event_names` non-empty array → contains `event_type`; else `target.event_mappings` non-empty object → has key `event_type`; else `true`.
- `map_event_name(target: &Value, original: &str) -> String` — `target.event_mappings[original]` non-empty string else `original`.
- `render_template(tpl: &str, vars: &Value) -> String` — replaces `{{key}}` (including `{{ key }}` whitespace variants) with `vars[key]` (strings verbatim, numbers/bools `to_string`), missing → `""`.

### 2.2 `providers/mod.rs` (written fully by `t01`, FROZEN)
Exports:
- `pub mod common; pub mod oauth; pub mod ga4; pub mod google_ads; pub mod hubspot; pub mod mailchimp; pub mod meta; pub mod slack; pub mod tiktok;`
- `pub use common::{AudienceBatch, AudienceOp, BatchOutcome, EventBatch, EventItem, NotificationBatch, ProviderError, RecordBatch, RecordOp, TestOutcome, UserIdentifiers};`
- Dispatch functions (`use serde_json::Value;`):
```rust
pub async fn test_connection_for(provider: &str, client: &reqwest::Client, conn_config: &Value, credentials: &Value) -> Result<TestOutcome, ProviderError>;
pub async fn test_target_for(provider: &str, client: &reqwest::Client, target: &Value, conn_config: &Value, credentials: &Value) -> Result<TestOutcome, ProviderError>;
pub async fn send_audience_for(provider: &str, client: &reqwest::Client, batch: &AudienceBatch) -> Result<BatchOutcome, ProviderError>;
pub async fn send_events_for(provider: &str, client: &reqwest::Client, batch: &EventBatch) -> Result<BatchOutcome, ProviderError>;
pub async fn send_records_for(provider: &str, client: &reqwest::Client, batch: &RecordBatch) -> Result<BatchOutcome, ProviderError>;
pub async fn send_notification_for(provider: &str, client: &reqwest::Client, batch: &NotificationBatch) -> Result<BatchOutcome, ProviderError>;
```
Mapping: `"meta"`→`meta`, `"google_ads"`→`google_ads`, `"google_analytics"`→`ga4`, `"tiktok"`→`tiktok`, `"hubspot"`→`hubspot`, `"mailchimp"`→`mailchimp`, `"slack"`→`slack`, unknown → `Err(ProviderError::Config(format!("unknown provider {provider}")))`.

### 2.3 Every provider module's EXACT functions (`t01` creates stubs returning `Err(ProviderError::Config("<name> adapter not implemented"))`; each owner edits ONLY their assigned file(s))

Files: `meta.rs` (`t02`), `google_ads.rs` (`t03`), `tiktok.rs` (`t04`), `ga4.rs` + `slack.rs` (`t05`), `hubspot.rs` + `mailchimp.rs` (`t06`).

Each file exports exactly:
```rust
pub async fn test_connection(client: &reqwest::Client, conn_config: &Value, credentials: &Value) -> Result<TestOutcome, ProviderError>;
pub async fn test_target(client: &reqwest::Client, target: &Value, conn_config: &Value, credentials: &Value) -> Result<TestOutcome, ProviderError>;
pub async fn send_audience(client: &reqwest::Client, batch: &AudienceBatch) -> Result<BatchOutcome, ProviderError>;
pub async fn send_events(client: &reqwest::Client, batch: &EventBatch) -> Result<BatchOutcome, ProviderError>;
pub async fn send_records(client: &reqwest::Client, batch: &RecordBatch) -> Result<BatchOutcome, ProviderError>;
pub async fn send_notification(client: &reqwest::Client, batch: &NotificationBatch) -> Result<BatchOutcome, ProviderError>;
```
Adapter rules:
- Unsupported capability fn → `Err(ProviderError::Config("unsupported_capability:<capability>"))`.
- Test fns return `Ok(TestOutcome { ok: true, ... })` on verified success and `Err(ProviderError)` on failure (`latency_ms` measured via `std::time::Instant`). Never add users or post Slack messages during tests.
- Use `client` passed in — do NOT build new `reqwest::Client` per call.
- Pass secret strings from `credentials` (`access_token`, `refresh_token`, `api_key`, `api_secret`) to `execute_request` `secrets` slice so error bodies/captures redact them. Never put `HttpReply.body` raw into outcomes — parse JSON then build clean fields, and `response_preview` = `common::capture_json(&reply.capture)`.
- Base URLs via `common::env_base_url` using exact env names in `PLAN.md` §5 so tests can redirect every HTTP call to a loopback mock server.

### 2.4 `oauth.rs` (written fully by `t01`, FROZEN)
Exact signatures:
```rust
pub fn oauth_configured(provider: &str) -> bool;
pub fn oauth_client_creds(provider: &str) -> Option<(String, String)>;
pub fn env_status() -> Value;
pub fn build_authorize_url(provider: &str, client_id: &str, redirect_uri: &str, state: &str) -> Result<String, ProviderError>;
pub async fn exchange_code(client: &reqwest::Client, provider: &str, code: &str, redirect_uri: &str) -> Result<(Value, Value), ProviderError>;
pub async fn google_access_token(client: &reqwest::Client, credentials: &Value) -> Result<(String, Option<Value>), ProviderError>;
```
Rules:
- Env pairs: `meta` → `OPENENGAGE_META_APP_ID`/`OPENENGAGE_META_APP_SECRET`; `google_ads` → `OPENENGAGE_GOOGLE_CLIENT_ID`/`OPENENGAGE_GOOGLE_CLIENT_SECRET`; `tiktok` → `OPENENGAGE_TIKTOK_APP_ID`/`OPENENGAGE_TIKTOK_SECRET`. `env_status()` returns `{"meta_oauth":bool, "google_oauth":bool, "google_developer_token":bool (OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN set), "tiktok_oauth":bool}`.
- Authorize URLs:
  - `meta`: `OPENENGAGE_META_OAUTH_DIALOG_URL` full URL override else `https://www.facebook.com/v25.0/dialog/oauth`, query `client_id`, `redirect_uri`, `state`, `response_type=code`, `scope=ads_management,business_management`. Build with `reqwest::Url::parse` + `query_pairs_mut()` (never string-concat unencoded params).
  - `google_ads`: `OPENENGAGE_GOOGLE_OAUTH_AUTH_URL` override else `https://accounts.google.com/o/oauth2/v2/auth`, query `client_id`, `redirect_uri`, `state`, `response_type=code`, `scope=https://www.googleapis.com/auth/adwords`, `access_type=offline`, `prompt=consent`.
  - `tiktok`: `OPENENGAGE_TIKTOK_OAUTH_AUTHORIZE_URL` override else `https://ads.tiktok.com/marketing_api/auth`, query `app_id` (= `client_id`), `state`, `redirect_uri`.
- Token URLs & exchange:
  - `meta`: `graph_base` = `env_base_url("OPENENGAGE_META_BASE_URL", "https://graph.facebook.com")`, `ver` = `"v25.0"`. `GET {graph_base}/{ver}/oauth/access_token` query `client_id`, `redirect_uri`, `client_secret`, `code` (parse `access_token`, `expires_in`). Then try long-lived `GET .../oauth/access_token` query `grant_type=fb_exchange_token`, `client_id`, `client_secret`, `fb_exchange_token` — if `ok` and `access_token` present use it (and its `expires_in`), else keep first. `expires_at` = `(Utc::now() + chrono::Duration::seconds(expires_in.unwrap_or(5184000))).to_rfc3339()`. Returns `(json!({"access_token":..., "expires_at":...}), json!({"graph_api_version":"v25.0", "auth_method":"oauth"}))`. `secrets` slice: `client_secret`, `code`, token strings. NEVER put query string URL in errors.
  - `google_ads`: `POST` `env_base_url("OPENENGAGE_GOOGLE_OAUTH_TOKEN_URL", "https://oauth2.googleapis.com/token")` with `url::form_urlencoded::Serializer` body (`grant_type=authorization_code`, `code`, `client_id`, `client_secret`, `redirect_uri`), `content_type: Some("application/x-www-form-urlencoded")`. Parse `access_token` (required), `refresh_token` (optional — omit key if absent), `expires_in` → `expires_at` rfc3339 (default 3600s). Returns `(creds, json!({"auth_method":"oauth"}))`.
  - `tiktok`: `POST` `env_base_url("OPENENGAGE_TIKTOK_OAUTH_TOKEN_URL", "https://business-api.tiktok.com/open_api/v2.0/oauth2/access_token/")` JSON `{app_id, secret, auth_code: code, is_long_term: true, return_advertiser_ids: true}` (`Content-Type: application/json` via serde `to_vec`). Require HTTP 2xx AND JSON `code == 0` (i64/u64; else `Permanent` with `message` from `message` field and `auth_invalid` false — or `Retryable` on rate-limit `code` `40100`/`40002`? Use `classify_http_error` for non-2xx, and `Permanent { auth_invalid: body_str.contains("token") && body_str.contains("invalid"), reason: "tiktok_error", message: format!("tiktok code {code}: {msg}") }` for `code != 0`). Extract `data.access_token` (required), `data.refresh_token` optional, `data.expires_in` optional (`expires_at` if present), `data.advertiser_ids` array (strings or numbers → strings). `public_config` = `{"auth_method":"oauth", "advertiser_ids": [...]}` plus `"advertiser_id": first` if non-empty.
- `google_access_token`:
  - If `credentials.access_token` non-empty and (`expires_at` missing/unparseable OR parsed > `Utc::now() + chrono::Duration::seconds(60)` — parse RFC3339 via `DateTime::parse_from_rfc3339` or unix seconds i64) → `Ok((token, None))`.
  - Else `refresh_token` required (`Err(Config("google refresh_token missing"))` if absent); `client_id`/`client_secret` from `credentials` or `oauth_client_creds("google_ads")`. POST form `grant_type=refresh_token`, `client_id`, `client_secret`, `refresh_token` to token URL. Parse `access_token`, `expires_in` → new `credentials` object merging old (preserves `refresh_token` if not rotated; replaces `refresh_token` if new one returned, updates `access_token` and `expires_at`). If response indicates `invalid_grant` → `Permanent { auth_invalid: true, reason: "invalid_grant", ... }`. Return `Ok((new_access_token, Some(new_creds)))`.

---

## 3. Storage API (`crates/storage/src/delivery/connectors.rs` — `t01` writes fully, FROZEN)

`crates/storage/src/delivery.rs` (`t01` edits once):
add `pub(crate) mod connectors;` in the `mod` list and `pub use connectors::*;` in the `pub use` list (so `open_engage_storage::delivery::ConnectionRecord` etc. work AND `crate::delivery::connectors::fan_out_lifecycle` resolves inside storage crate).

Verify none of the new pub names collide with existing names in `crates/storage/src/delivery/*` (`grep -rn "pub async fn get_flow\|pub async fn insert_flow\|pub async fn get_connection\|pub async fn insert_connection\|pub async fn update_flow\|pub async fn update_connection" crates/storage/src/delivery` — outbox uses `*_destination` so they don't collide; if any collision exists, still `pub use connectors::*` compiles unless called ambiguously — callers use explicit paths `dstore::flow_tested_ok` etc. so avoid duplicate names anyway).

Types (`#[derive(Debug, Clone)]`, NO `Serialize` on records):
- `ConnectionRecord { pub connection_id: Uuid, pub provider: String, pub name: String, pub status: String, pub auth_type: String, pub credentials_ciphertext: Vec<u8>, pub credentials_nonce: Vec<u8>, pub secret_version: i32, pub public_config: Value, pub last_tested_at: Option<DateTime<Utc>>, pub last_test_status: Option<String>, pub last_test_error: Option<String>, pub last_test_latency_ms: Option<i32>, pub health_detail: String, pub active_flow_count: i64, pub created_by: Option<String>, pub created_at: DateTime<Utc>, pub updated_at: DateTime<Utc> }`
- `FlowRecord { pub flow_id: Uuid, pub connection_id: Uuid, pub name: String, pub kind: String, pub status: String, pub segment_id: Option<Uuid>, pub target: Value, pub tested_config_sha256: Option<String>, pub last_run_at: Option<DateTime<Utc>>, pub last_error: Option<String>, pub created_at: DateTime<Utc>, pub updated_at: DateTime<Utc> }`
- `ConnectorDeliveryRecord { pub delivery_id: Uuid, pub flow_id: Uuid, pub kind: String, pub op: String, pub subject_id: Option<String>, pub dedupe_key: String, pub payload: Value, pub status: String, pub attempts: i32, pub max_attempts: i32, pub due_at: DateTime<Utc>, pub lease_id: Option<Uuid>, pub lease_until: Option<DateTime<Utc>>, pub last_status_code: Option<i32>, pub last_error: Option<String>, pub provider_ref: Option<String>, pub item_count: i32, pub success_count: i32, pub failed_count: i32, pub failure_summary: Value, pub request_preview: Value, pub response_preview: Value, pub replay_of: Option<Uuid>, pub created_at: DateTime<Utc>, pub updated_at: DateTime<Utc>, pub delivered_at: Option<DateTime<Utc>>, pub flow_name: String, pub flow_kind: String, pub provider: String, pub connection_id: Uuid, pub connection_name: String }` (last 5 populated via `LEFT JOIN delivery.connector_flows f ON f.flow_id = d.flow_id LEFT JOIN delivery.connector_connections c ON c.connection_id = f.connection_id`; for single-row `WHERE d.delivery_id=$1` without FOR UPDATE the joins are fine).
- `DeliveryStats { pub delivered_24h: i64, pub failed_24h: i64, pub queued: i64, pub retrying: i64, pub needs_action: i64 }`
- Input structs:
  - `NewConnection { pub provider: String, pub name: String, pub auth_type: String, pub credentials_ciphertext: Vec<u8>, pub credentials_nonce: Vec<u8>, pub public_config: Value, pub created_by: Option<String>, pub initial_status: Option<String> }`
  - `ConnectionPatch` (`#[derive(Debug, Clone, Default)]`) `{ pub name: Option<String>, pub status: Option<String>, pub public_config: Option<Value>, pub credentials_ciphertext: Option<Vec<u8>>, pub credentials_nonce: Option<Vec<u8>>, pub health_detail: Option<String> }`
  - `NewFlow { pub connection_id: Uuid, pub name: String, pub kind: String, pub segment_id: Option<Uuid>, pub target: Value }`
  - `FlowPatch` (`#[derive(Debug, Clone, Default)]`) `{ pub name: Option<String>, pub status: Option<String>, pub segment_id: Option<Option<Uuid>>, pub target: Option<Value>, pub tested_config_sha256: Option<Option<String>>, pub last_error: Option<String> }`
  - `NewDelivery { pub flow_id: Uuid, pub kind: String, pub op: String, pub subject_id: Option<String>, pub dedupe_key: String, pub payload: Value, pub max_attempts: Option<i32>, pub due_at: Option<DateTime<Utc>>, pub item_count: i32 }`
  - `DeliveryFinish { pub status: String, pub last_status_code: Option<i32>, pub last_error: Option<String>, pub provider_ref: Option<String>, pub item_count: i32, pub success_count: i32, pub failed_count: i32, pub failure_summary: Value, pub request_preview: Value, pub response_preview: Value }`
  - `DeliveryFilter` (`#[derive(Debug, Clone, Default)]`) `{ pub flow_id: Option<Uuid>, pub connection_id: Option<Uuid>, pub provider: Option<String>, pub status: Option<String>, pub limit: i64, pub cursor_created_at: Option<DateTime<Utc>>, pub cursor_delivery_id: Option<Uuid> }`

Constants:
- `CONNECTOR_PROVIDERS: &[&str]`, `FLOW_KINDS: &[&str]`, `CONNECTION_STATUSES: &[&str]`, `DELIVERY_STATUSES: &[&str]`, `JOB_KIND_CONNECTOR_DELIVER: &str = "connector.deliver"`.

Functions (all `pub`, `Result<T>` = storage `Result<T>` = `crate::Result<T>` inside `delivery` module):
Pure:
- `flow_fingerprint(kind: &str, target: &Value, connection_id: Uuid, secret_version: i32) -> String` — `sha2::Sha256` + `hex::encode` over `format!("connector-fp:v1|{}|{}|{}|{}", connection_id.simple(), kind, serde_json::to_string(target).unwrap_or_default(), secret_version)`.
- `flow_tested_ok(flow: &FlowRecord, conn: &ConnectionRecord) -> bool` — `flow.tested_config_sha256.as_deref() == Some(flow_fingerprint(&flow.kind, &flow.target, flow.connection_id, conn.secret_version).as_str())`.

Async functions:
1. `insert_connection(conn: &mut sqlx::PgConnection, input: &NewConnection) -> Result<ConnectionRecord>` — status `input.initial_status.clone().unwrap_or_else(|| "connected".into())`, `secret_version=1`, `active_flow_count=0`.
2. `get_connection(pool: &PgPool, id: Uuid) -> Result<Option<ConnectionRecord>>`
3. `get_connection_tx(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<ConnectionRecord>>`
4. `get_connection_for_update(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<ConnectionRecord>>` (`SELECT ... FROM delivery.connector_connections c WHERE c.connection_id=$1 FOR UPDATE` — `active_flow_count` via correlated scalar subquery so no outer join `FOR UPDATE` error).
5. `list_connections(pool: &PgPool) -> Result<Vec<ConnectionRecord>>` (`ORDER BY c.created_at DESC LIMIT 500`, `active_flow_count` scalar subquery `count(*) WHERE status='active'`).
6. `update_connection(conn: &mut sqlx::PgConnection, id: Uuid, patch: &ConnectionPatch) -> Result<Option<ConnectionRecord>>` — build SET dynamically with `sqlx::QueryBuilder` (use `sqlx::QueryBuilder<sqlx::Postgres>` — `futures-util`/`sqlx` available) OR two query variants (with credentials rotation vs without) — QueryBuilder is cleanest and safe (no user strings interpolated, only bind pushes). On `credentials_ciphertext` Some (require nonce Some too, else ignore pair): `credentials_ciphertext`, `credentials_nonce` bound, `secret_version = c.secret_version + 1`, reset `last_test_status=NULL, last_tested_at=NULL, last_test_error=NULL, last_test_latency_ms=NULL`, `status = patch.status.unwrap_or("connected")`. Else `status` when `patch.status` Some. Always `updated_at=clock_timestamp()`. Return updated row via `RETURNING` (compute `active_flow_count` from subquery after update or return row then call `get_connection_tx` — call `get_connection_tx` inside same tx for simplicity).
7. `save_connection_credentials(conn: &mut sqlx::PgConnection, connection_id: Uuid, ciphertext: &[u8], nonce: &[u8]) -> Result<()>` — update ciphertext/nonce/`updated_at` only (no `secret_version` bump).
8. `touch_connection_test(conn: &mut sqlx::PgConnection, id: Uuid, ok: bool, latency_ms: i32, error: Option<&str>, status_after: &str, new_credentials: Option<(&[u8], &[u8])>, new_public_config: Option<&Value>) -> Result<Option<ConnectionRecord>>` — updates test columns + `status=$status_after` + `health_detail` (`""` if ok else error max 500 chars); optional `new_credentials` pair and optional `public_config = public_config || $cfg`. Then `get_connection_tx`.
9. `delete_connection(pool: &PgPool, id: Uuid) -> Result<bool>` (`DELETE` rows_affected > 0).
10. `mark_connection_auth_failed(conn: &mut sqlx::PgConnection, connection_id: Uuid, detail: &str) -> Result<i64>` — set connection `status='needs_attention', health_detail=trunc(detail,500), last_test_status='failed', last_test_error=trunc(detail,500)`; pause active flows on connection (`status='paused', last_error=trunc(detail,500)`), return count of paused flows.
11. `insert_flow(conn: &mut sqlx::PgConnection, input: &NewFlow) -> Result<FlowRecord>` — `status='paused'`, `tested_config_sha256=NULL`.
12. `get_flow(pool: &PgPool, id: Uuid) -> Result<Option<FlowRecord>>`
13. `get_flow_tx(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<FlowRecord>>`
14. `flow_exists(pool: &PgPool, id: Uuid) -> Result<bool>`
15. `audience_flow_exists(pool: &PgPool, id: Uuid) -> Result<bool>` (`kind='audience_sync'`)
16. `list_flows(pool: &PgPool, connection_id: Option<Uuid>, segment_id: Option<Uuid>) -> Result<Vec<FlowRecord>>` — `WHERE ($1::uuid IS NULL OR connection_id=$1) AND ($2::uuid IS NULL OR segment_id=$2) ORDER BY created_at DESC LIMIT 500`.
17. `update_flow(conn: &mut sqlx::PgConnection, id: Uuid, patch: &FlowPatch) -> Result<Option<FlowRecord>>` — read current via `get_flow_tx` first (none → `Ok(None)`); compute new `name`, `target`, `segment_id`, `last_error`; detect `target_changed = patch.target.is_some() && patch.target != Some(cur.target)` (simplify: `target_changed = patch.target.is_some()`, `segment_changed = patch.segment_id.is_some() && patch.segment_id != Some(cur.segment_id)`); if `target_changed || segment_changed` → `tested_config_sha256 = None` and new `status` = `patch.status.unwrap_or("paused")` (so editing target of active flow pauses it until re-tested!); else `status` = `patch.status.unwrap_or(cur.status)`, `tested_config_sha256` = if `patch.tested_config_sha256` is `Some(v)` then `v` else `cur.tested_config_sha256`; if `patch.tested_config_sha256` Some overrides clear. Write UPDATE with explicit params and `RETURNING` row.
18. `record_flow_test(conn: &mut sqlx::PgConnection, id: Uuid, fingerprint: &str, ok: bool, error: Option<&str>) -> Result<()>` — `ok` → `tested_config_sha256 = fingerprint, last_error = NULL`, else `tested_config_sha256 = NULL, last_error = error`. `updated_at` touch.
19. `set_flow_last_run(conn: &mut sqlx::PgConnection, id: Uuid, error: Option<&str>) -> Result<()>` — `last_run_at=clock_timestamp(), last_error=error`.
20. `merge_flow_target(conn: &mut sqlx::PgConnection, id: Uuid, merge: &Value) -> Result<Option<FlowRecord>>` — `target = target || $merge` (`merge` object), returns updated `FlowRecord` via `get_flow_tx` (does NOT clear `tested_config_sha256` or pause flow — engine updates `tested_config_sha256` to new fingerprint right after in same tx!).
21. `insert_delivery_and_job(conn: &mut sqlx::PgConnection, input: &NewDelivery) -> Result<Option<Uuid>>` — CTE insert into `connector_deliveries` (`kind, op, subject_id, dedupe_key` truncated 255, `payload` object, `max_attempts` = `input.max_attempts.unwrap_or(6)`, `due_at` = `input.due_at` via `COALESCE($x, clock_timestamp())`, `item_count`) `ON CONFLICT (flow_id, dedupe_key) DO NOTHING RETURNING delivery_id, max_attempts, due_at` then CTE `INSERT INTO delivery.jobs (kind, payload, dedupe_key, max_attempts, due_at) SELECT 'connector.deliver', jsonb_build_object('delivery_id', delivery_id::text), 'connector:' || delivery_id::text, max_attempts, due_at FROM ins ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING` then `SELECT delivery_id FROM ins`. Return `Option<Uuid>`.
22. `get_delivery(pool: &PgPool, id: Uuid) -> Result<Option<ConnectorDeliveryRecord>>` (with joins).
23. `get_delivery_tx(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<ConnectorDeliveryRecord>>` (with joins).
24. `claim_delivery(conn: &mut sqlx::PgConnection, id: Uuid, lease_id: Uuid, lease_until: DateTime<Utc>) -> Result<Option<ConnectorDeliveryRecord>>` — `UPDATE delivery.connector_deliveries SET status='processing', attempts=attempts+1, lease_id=$2, lease_until=$3, updated_at=clock_timestamp() WHERE delivery_id=$1 AND status IN ('pending','failed') AND due_at <= clock_timestamp() RETURNING delivery_id`, then `get_delivery_tx`.
25. `reschedule_delivery(conn: &mut sqlx::PgConnection, id: Uuid, due_at: DateTime<Utc>, status_code: Option<i32>, error: &str, response_preview: &Value) -> Result<()>` — NOTE explicit `due_at: DateTime<Utc>` param (so caller passes identical `due_at` to new job): sets `status='pending', due_at=$2, lease_id=NULL, lease_until=NULL, last_status_code=$3, last_error=trunc($4,1000), response_preview=$5, updated_at=clock_timestamp()`.
26. `finish_delivery(conn: &mut sqlx::PgConnection, id: Uuid, f: &DeliveryFinish) -> Result<()>` — sets all fields from `f` (`last_error` trunc 2000), clears lease fields, `delivered_at = CASE WHEN status IN ('delivered','partial') THEN clock_timestamp() ELSE delivered_at END`, `updated_at=clock_timestamp()`.
27. `cancel_delivery(conn: &mut sqlx::PgConnection, id: Uuid, reason: &str) -> Result<()>` — `status='cancelled', last_error=trunc(reason,500), lease_id=NULL, lease_until=NULL`.
28. `recover_stale_deliveries(pool: &PgPool) -> Result<u64>` — resets `status='processing' AND lease_until < clock_timestamp()` to `pending` (`lease_id=NULL, lease_until=NULL, due_at=clock_timestamp()`).
29. `list_deliveries(pool: &PgPool, filter: &DeliveryFilter) -> Result<Vec<ConnectorDeliveryRecord>>` — `QueryBuilder` with `WHERE 1=1`, push each filter (`d.flow_id`, `f.connection_id` or `d.flow_id IN (SELECT flow_id FROM connector_flows WHERE connection_id=...)` — use join `JOIN delivery.connector_flows f ON f.flow_id = d.flow_id LEFT JOIN delivery.connector_connections c ON c.connection_id = f.connection_id` with `WHERE ($x)` predicates and cursor `(d.created_at, d.delivery_id) < (cursor_ts, cursor_id)` pushed when both `cursor_created_at` and `cursor_delivery_id` are Some), `ORDER BY d.created_at DESC, d.delivery_id DESC`, `LIMIT` `filter.limit.clamp(1, 200)` pushed via `.push_bind(...)`.
30. `delivery_stats(pool: &PgPool) -> Result<DeliveryStats>` — one SQL with `count(*) FILTER (...)`:
    - `delivered_24h`: `status='delivered' AND delivered_at > clock_timestamp() - interval '24 hours'`
    - `failed_24h`: `status IN ('failed','partial','dead') AND updated_at > clock_timestamp() - interval '24 hours'`
    - `queued`: `status IN ('pending','processing')`
    - `retrying`: `status='failed'`
    - `needs_action`: `status='dead'`
31. `replay_delivery(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<Option<Uuid>>` — `get_delivery_tx` source → `NewDelivery` with same `flow_id, kind, op, subject_id, payload, max_attempts=Some(src.max_attempts), item_count=src.item_count`, `dedupe_key = format!("replay:{}:{}", id.simple(), Uuid::now_v7().simple())` → `insert_delivery_and_job`. Also carry `request_preview`? New row will fill preview when sent — fine.
32. `replay_retriable(pool: &PgPool, flow_id: Option<Uuid>, limit: i64) -> Result<Vec<Uuid>>` — tx: select up to `limit.clamp(1,500)` `d.delivery_id` from `d JOIN connector_flows f USING(flow_id)` where `($1::uuid IS NULL OR d.flow_id=$1) AND f.status='active' AND (d.status='dead' OR (d.status IN ('failed','partial') AND (d.last_status_code IS NULL OR d.last_status_code IN (408,425,429) OR d.last_status_code >= 500 OR d.failure_summary::text LIKE '%\"retriable\":true%'))) ORDER BY d.updated_at ASC LIMIT $2 FOR UPDATE OF d SKIP LOCKED` — NOTE `QueryBuilder` or two fixed SQL queries (with and without `flow_id`) — two fixed SQL strings is simplest! Then loop `replay_delivery(&mut *tx, id)` collecting non-None IDs, commit, return `Vec<Uuid>`.
33. `page_segment_members(pool: &PgPool, segment_id: Uuid, after_user_id: Option<&str>, limit: i64) -> Result<Vec<String>>` — keyset `user_id > after_user_id` `ORDER BY user_id LIMIT $3` (`limit.clamp(1, 50_000)`).
34. `segment_member_count(pool: &PgPool, segment_id: Uuid) -> Result<i64>` — `SELECT count(*) FROM segments.segment_membership WHERE segment_id=$1`.
35. Fan-out (in `crates/storage/src/delivery/connectors.rs`, `pub(crate)` so `outbox.rs` and `ingestion.rs` call them via `crate::delivery::connectors::...`):
    - `pub(crate) async fn fan_out_lifecycle(conn: &mut sqlx::PgConnection, event_type: &str, events: &[Value]) -> crate::Result<()>`:
      - Early return `Ok(())` if `event_type` not one of 9 lifecycle types or `events.is_empty()`.
      - Fast `SELECT EXISTS(SELECT 1 FROM delivery.connector_flows f JOIN delivery.connector_connections c ON c.connection_id=f.connection_id WHERE f.status='active' AND c.status='connected')` → if false return `Ok(())`.
      - Load up to 500 active flows on connected connections (`flow_id, kind, segment_id, target` + `FlowRecord` or small internal tuple `(Uuid flow_id, String kind, Option<Uuid> segment_id, Value target)`).
      - Local pure helper `fn match_lifecycle(kind: &str, flow_seg: Option<Uuid>, target: &Value, event_type: &str, ev_seg: Option<Uuid>, action: Option<&str>) -> Option<(&'static str /*delivery kind*/, &'static str /*op*/)>`, unit-tested with pure `#[test]` cases:
        - `audience_sync` + `segment.membership.changed` + `flow_seg == ev_seg` (and `ev_seg.is_some()`): `action == Some("entered")` → `("audience_batch","add")`; `action == Some("exited")` and `target.remove_on_exit != false` → `("audience_batch","remove")`; else None.
        - `audience_sync` + `profile.deleted` (any flow_seg — user erased): if `target.remove_on_erasure != false` → `Some(("audience_batch","remove"))` else None.
        - `record_sync` + `segment.membership.changed` + `flow_seg == ev_seg.is_some()` + `action == Some("entered")` → `("record","upsert")`, else None.
        - `notification`: if `flow_seg` Some: `segment.membership.changed` & `flow_seg == ev_seg` & (`action == Some("entered")` or `action == Some("exited") && target.notify_on_exit == true`) → `("notification","send")`. If `flow_seg` None: event_type in `target.event_types` array (default empty → no match unless `"*"` string present) → `("notification","send")`.
        - `event_forward`: only when `flow_seg` is None (lifecycle events on unbound forwarding flows) and `target.lifecycle_events` array contains `event_type` → `("event","send")` (note custom tracked events use `fan_out_tracked_event` — `event_forward` handles custom events via `target.event_names`/`event_mappings` and lifecycle events ONLY via explicit `target.lifecycle_events` array so tracking all events by default doesn't unexpectedly blast internal `message.sent` to ad networks unless user opts in!). Document this exact rule.
      - For each `(ev, flow)` match: extract `user_id` from `ev["data"]["user_id"]` string else `ev["subject_id"]` string — skip if empty; `ev_seg` from `ev["data"]["segment_id"]` string parse `Uuid`; `action` from `ev["data"]["action"]`; `event_id_str` = `ev["event_id"]` string or fallback `Uuid::now_v7().to_string()`.
        - For `audience_batch` / `record`: `payload = json!({"user_ids": [user_id], "user_id": user_id, "event_id": event_id_str, "source_event": event_type})`, `subject_id = Some(user_id.to_string())`, `item_count = 1`.
        - For `notification`: `payload = json!({"user_id": user_id, "event_type": event_type, "event_id": event_id_str, "occurred_at": ev.get("occurred_at").cloned().unwrap_or(Value::Null), "segment_id": flow_seg.map(|u| u.to_string()), "action": action, "journey_id": ev["data"].get("journey_id").cloned().unwrap_or(Value::Null)})` — template vars for Slack come from this payload + `properties`! Include `"properties": sanitize_props_local(ev["data"])` so Slack templates can reference mapped non-PII fields too, `subject_id = Some(user_id)`, `item_count = 1`.
        - For `event` (lifecycle event_forward): `payload = json!({"user_id": user_id, "event_id": event_id_str, "event_name": event_type, "occurred_at": ev["occurred_at"] (string) or now rfc3339, "properties": sanitize_props_local(&ev["data"])})`, `subject_id = Some(user_id)`, `item_count = 1`.
        - `dedupe_key = format!("fanout:{}:{}", flow_id.simple(), event_id_str)` (truncate 255), `insert_delivery_and_job(conn, &NewDelivery{..., max_attempts: None, due_at: None})`. All inside caller's transaction!
    - `pub(crate) async fn fan_out_tracked_event(conn: &mut sqlx::PgConnection, user_id: &str, event_id: uuid::Uuid, event_type: &str, occurred_at: chrono::DateTime<chrono::Utc>, payload: &Value) -> crate::Result<()>`:
      - Early return if `user_id.is_empty()`.
      - Load active flows on connected connections with `kind IN ('event_forward','notification')` (`LIMIT 500`, fast `EXISTS` first).
      - `event_forward` match: local `flow_matches_event_local(&target, event_type)` identical to `common::flow_matches_event` (`event_names` non-empty → contains `event_type`; else `event_mappings` non-empty object → contains key `event_type`; else `true`) — ignore `segment_id` for `event_forward`.
        → `kind='event', op='send'`, `payload = {"user_id", "event_id": event_id.to_string(), "event_name": event_type (ORIGINAL — engine maps), "occurred_at": occurred_at.to_rfc3339(), "properties": sanitize_props_local(payload.get("properties").unwrap_or(&Value::Null))}`, `item_count=1`, `dedupe_key = format!("track:{}:{}", flow_id.simple(), event_id)`.
      - `notification` match: `segment_id` is None and `target.event_types` array contains `event_type` → `kind='notification', op='send'`, payload like above with `event_type`, `dedupe_key = format!("track:{}:{}", flow_id.simple(), event_id)`.
      - Use `insert_delivery_and_job` per match inside `conn` tx.
    - Local `fn sanitize_props_local(props: &Value) -> Value` in storage `connectors.rs` (storage does NOT depend on `open-engage-connectors` — pure Rust helper, primitives + scalar arrays ≤20, skip keys containing case-insensitive `email`/`phone`/`token`/`secret`/`password`, max 16 keys, strings ≤256 chars).

36. Journey step functions (both `pub` in storage `delivery::connectors`):
    - `pub async fn enqueue_partner_sync_node(conn: &mut sqlx::PgConnection, journey_id: Uuid, user_id: &str, node_id: &str, run_id: Uuid, flow_id: Uuid, op: &str, on_missing_flow: &str) -> Result<bool>` — inner helper (no tx begin inside, uses caller `conn`): checks flow `kind='audience_sync' AND status='active'` and connection `status='connected'`. If not active: `on_missing_flow == "continue"` → `Ok(false)` else `Err(crate::StorageError::NotFound("connector flow not active".into()))`. Else `op` = `"remove"` if `op=="remove"` else `"add"`, `kind='journey_step'`, `dedupe_key = format!("jpartner:{}:{}:{}", run_id.simple(), flow_id.simple(), sanitize_id(node_id, 60))` (keep < 200 chars — max ~90 chars), `payload = json!({"user_ids":[user_id], "user_id":user_id, "journey_id":journey_id.to_string(), "node_id":node_id})`, `insert_delivery_and_job`, `Ok(true)`.
    - `pub async fn enqueue_partner_sync_for_run(pool: &PgPool, run_id: Uuid, lease_id: Uuid, journey_id: Uuid, user_id: &str, node_id: &str, flow_id: Uuid, op: &str, on_missing_flow: &str) -> Result<()>` — mirror `crates/storage/src/journeys/actions.rs::enqueue_webhook_node` lease check (`SELECT run_id FROM journeys.journey_runs WHERE run_id=$1 AND lease_id=$2 AND status IN ('running','waiting') AND lease_until > clock_timestamp() FOR UPDATE` — if none → `Err(crate::StorageError::Conflict("run lease lost".into()))`), then calls `enqueue_partner_sync_node` on `&mut *tx`, commits, `Ok(())`. Note on `NotFound` when `on_missing_flow` is `"fail"`: engine catches `StorageError::NotFound` like webhook node and fails run with reason `"partner_sync_flow_inactive"`.

### Hooks (`t01` ONLY)
- `crates/storage/src/delivery/outbox.rs` in `pub(crate) async fn enqueue_events` — right before `Ok(ids)`:
  `crate::delivery::connectors::fan_out_lifecycle(conn, event_type, events).await?;`
  (`conn` is `&mut sqlx::PgConnection` — passing `conn` moves it, so since `conn` is not used after, that compiles; if borrow-check complains pass `&mut *conn`.)
- `crates/storage/src/ingestion.rs` in `pub async fn insert_journey_signal`:
  change `.execute(conn).await?; Ok(())` to `let res = sqlx::query(...)...execute(conn).await?; if res.rows_affected() > 0 { crate::delivery::connectors::fan_out_tracked_event(&mut *conn, user_id, event_id, event_type, occurred_at, payload).await?; } Ok(())` (careful `conn` borrow: keep original query builder variable or chain `let res = ...;` so `conn` isn't moved before `&mut *conn` — pass `&mut *conn` in `.execute(&mut *conn)`).
- Unit tests (`#[cfg(test)] mod tests` inside `storage/delivery/connectors.rs` — pure only, no DB): test `flow_fingerprint` determinism & `secret_version` sensitivity, `match_lifecycle` rules, `sanitize_props_local` stripping `email`/`token`. `t01` does NOT run `cargo test` (only optional `cargo check`).

---

## 4. Engine connectors module (`t07` exclusive)

Files (`t01` creates stubs; `t07` edits ONLY these 5 files):
- `crates/engine/src/connectors.rs` — declares `mod pii; mod runtime; mod snapshot; mod worker;` and `pub use worker::tick;` (and may add `pub use` / helper fns inside `connectors.rs` itself).
- `crates/engine/src/connectors/pii.rs`
- `crates/engine/src/connectors/runtime.rs`
- `crates/engine/src/connectors/snapshot.rs`
- `crates/engine/src/connectors/worker.rs` — exports `pub(crate) async fn tick(pool: &sqlx::PgPool, cfg: &open_engage_contracts::Config) -> crate::Result<()>` (so `open_engage_engine::connectors::tick` via `pub use worker::tick;` is `pub` externally — make `pub async fn tick` in `worker.rs` and `pub use worker::tick;` in `connectors.rs`!).

Behavior summary (full detail in §4A of this doc — read carefully):
1. `tick` calls `store::recover_stale_deliveries(pool).await?` then claims up to 20 `delivery.jobs` jobs of kind `'connector.deliver'` per tick: loop `0..20`, in short tx `store::claim_jobs(&mut tx, &["connector.deliver"], lease_id, lease_until, "connector-worker", 1).await?` (`lease_until = now + 300s`), commit; break if empty.
2. `delivery_id` from `job.payload["delivery_id"]` string parsed `Uuid`. If missing → `complete_job` and continue.
3. Short tx `store::claim_delivery(&mut tx, delivery_id, Uuid::now_v7(), Utc::now() + Duration::seconds(120))` → `ConnectorDeliveryRecord` or `None` (if `None`, `complete_job` and continue).
4. Load `flow = store::get_flow(pool, d.flow_id)` and `conn = store::get_connection(pool, d.connection_id)`:
   - flow None or `conn` None or `flow.status != "active"` or `conn.status != "connected"` → `cancel_delivery("flow_not_active_or_connection_inactive")` + `complete_job`, continue.
   - `!store::flow_tested_ok(&flow, &conn)` → `cancel_delivery("flow_test_required")`, `update_flow` with `FlowPatch { status: Some("paused".into()), last_error: Some("Settings changed — run flow test before activating".into()), ..Default::default() }` (note `update_flow` sets `tested_config_sha256` untouched unless specified — fine, status paused & last_error set) + `complete_job`, continue.
5. Decrypt `credentials` from `conn.credentials_ciphertext`/`nonce` using `crate::delivery::decrypt_secret(&cfg.master_key, ...)` → `serde_json::from_str::<Value>` (on failure `cancel_delivery("credential_decrypt_failed")` + `complete_job`).
6. Snapshot branch (`d.kind == "audience_snapshot"`): requires `flow.segment_id` Some (else `finish_delivery` `status='dead'`, `last_error='segment_required_for_snapshot'`, `complete_job`). Pages `page_segment_members` (`page_size=10_000`), chunks each page into `open_engage_connectors::providers::common::batch_size(&provider, cap_word)` (`cap_word` = `"audience"` for `audience_sync`, `"record"` for `record_sync`, else `"event"`), inserts child `NewDelivery` rows inside a tx (per page tx): child `kind` = `"audience_batch"` for `audience_sync`, `"record"` for `record_sync`; `op` = `"upsert"` for `record_sync`, else if `flow.target["sync_mode"] == "replace"` `"replace"` else `"add"`; `payload = json!({"user_ids": chunk_ids, "batch_seq": seq, "last_batch_flag": is_last_chunk_of_page (or overall), "is_first_batch": first_chunk_overall, "estimated_total": total_est})`, `dedupe_key = format!("snap:{}:{}:{}", d.delivery_id.simple(), page_idx, chunk_idx)`, `item_count = chunk.len()`. Loop pages via `after_user_id` = last user_id of page until page len `< page_size`. Then `finish_delivery` on parent snapshot row (`status="delivered", item_count=total_users_queued, success_count=0, failed_count=0, failure_summary=json!([]), provider_ref=Some("snapshot".into()), response_preview=json!({"enqueued_batches": n_batches, "users_queued": total_users_queued}), request_preview=json!({"kind":"snapshot", "segment_id": flow.segment_id})`) + `set_flow_last_run` + `complete_job`. Child rows are claimed by subsequent `tick` iterations and delivered normally.
7. Normal batch execution:
   - `user_ids` from `d.payload["user_ids"]` (array of strings) or `d.payload["user_id"]` / `d.subject_id` single string.
   - `pii::load_users(pool, cfg, &user_ids) -> Vec<UserIdentifiers>` — for each `user_id`: `store::profile_info(pool, user_id)`; skip if `!info.exists || info.erased` AND op is not `remove` (for `remove`, still include user if we can find email/phone from `attributes` even if vault destroyed — `profile_info.attributes` still available? On erasure `attributes` may be scrubbed — if no email/phone/external_id for `remove`, still push `UserIdentifiers` with None identifiers and adapters skip users with no usable identifier cleanly instead of erroring whole batch). Decrypt PII JSON via `crate::security::kdl_pool(pool, cfg)` once per tick/batch (`if let Ok(kdl) = ... { crate::security::decrypt_pii(pool, &kdl, cfg, user_id).await.ok() }`) with legacy fallback `store::pii_vault` + `crate::delivery::decrypt_pii_vault` (mirror `dispatch.rs::profile_vault_value`); extract `email` from vault `"email"` string else `info.attributes["email"]` string; `phone` from vault `"phone"` string else `info.attributes["phone"]`; `external_id` from `info.attributes["external_id"]` (or `target.identifier_priority` custom external field? Keep `attributes["external_id"]` fallback `user_id` only if `external_id` explicitly wanted — `t07` sets `external_id = info.attributes.get("external_id").and_then(as_str).map(str::to_string)` (do NOT auto-fallback to internal `user_id` for external_id hashing unless user asked — Meta `EXTERN_ID` uses advertiser's external id; pass `None` when absent so email/phone used)). `attributes` = `info.attributes` (non-secret profile attributes object, used by HubSpot/Mailchimp field mappings for non-PII custom traits like `first_name`/`last_name`/`plan_tier` — adapters reading `attributes["email"]`/`phone` can also use `user.email`/`user.phone` which are authoritative!).
   - `event` deliveries: build `Vec<EventItem>` of 1 item from `d.payload`: `event_id` (`payload.event_id` string or `d.delivery_id.to_string()`), `event_name` = `map_event_name(&flow.target, original_name)` (`original_name = payload.event_name` — use `common::map_event_name`!), `occurred_at` = parse `payload.occurred_at` RFC3339 else `Utc::now()`, `user` = loaded `UserIdentifiers` (or `None` if `user_id` missing — allow anonymous events with `client_id` from properties or hash of event_id if provider allows — GA4 requires `client_id`: `ga4.rs` falls back to deterministic numeric `client_id` from `event_id` hash if no user!), `properties` = `payload.properties` object clone, `extra` = `json!({})`, others None.
   - `notification` deliveries: `vars` = `d.payload` object (plus `flow_name`); `text` = `render_template(target["text_template"] or default "Open-Engage alert: {{event_type}} (user {{user_id}})", &vars)` — cap `text` to 3500 chars (Slack max 40000, keep concise).
   - Call `providers::{send_audience_for / send_events_for / send_records_for / send_notification_for}` with `&shared_client`, provider `&conn.provider`, batch struct with `target: flow.target.clone()`, `conn_config: conn.public_config.clone()`, `credentials`.
8. Outcome handling:
   - `Ok(outcome)`:
     - if `outcome.target_updates` non-empty object → tx: `merge_flow_target(&mut tx, flow.flow_id, &outcome.target_updates)` → compute `fp = flow_fingerprint(&flow.kind, &merged.target, flow.connection_id, conn.secret_version)` → `record_flow_test(&mut tx, flow.flow_id, &fp, true, None)` → commit (keeps active status and test fingerprint valid for auto-created `audience_id`/`user_list_resource_name`).
     - if `outcome.new_credentials` Some `v` → encrypt with `encrypt_secret(&cfg.master_key, &v.to_string())` → `save_connection_credentials`.
     - Status from outcome: if `outcome.failed_count <= 0` → `"delivered"`; else if `outcome.success_count > 0` → `"partial"` (record `last_error` = summary of top failure reason if any, else None); else (`failed_count > 0 && success_count == 0`): check `failure_summary` items — if any item has `"retriable": true` (or status code 429/5xx) and `d.attempts < d.max_attempts` → retry path (`reschedule_delivery` + new job); else `"dead"`.
     - `finish_delivery` with `BatchOutcome` fields + `status`, `set_flow_last_run(pool, flow.flow_id, last_error_if_not_delivered)` (`store::set_flow_last_run` takes pool `&PgPool`? Its signature above `set_flow_last_run(conn: &mut PgConnection, ...)` — `t07` opens short tx or `t01` provides pool variant? Keep `conn: &mut PgConnection` and call inside same tx as `finish_delivery` — clean!), `complete_job(&mut tx, job.job_id, job_lease, &json!({"delivery_id": d.delivery_id.to_string(), "status": status}))` — commit.
   - `Err(e: ProviderError)`:
     - If `e.is_auth_invalid()`: tx `mark_connection_auth_failed(&mut tx, conn.connection_id, &e.safe_message())` + `finish_delivery` `status="dead"`, `last_status_code`, `last_error`, `failure_summary=[{"reason":"auth_invalid","count":d.item_count,"retriable":false}]` + `complete_job` + commit.
     - Else if `Retryable` (or `Ambiguous`) and `d.attempts < d.max_attempts`: `delay = e.retry_after_secs().unwrap_or_else(|| 30u64 << (d.attempts.saturating_sub(1).min(5) as u32)).min(1800)` secs; `due_at = Utc::now() + Duration::seconds(delay as i64)`; tx: `reschedule_delivery(&mut tx, d.delivery_id, due_at, e.status_code().map(i32::from), &e.safe_message(), &json!({}))` + `store::complete_job(&mut tx, job.job_id, job_lease, &json!({"retry_at": due_at.to_rfc3339()}))` + `store::insert_job(&mut tx, "connector.deliver", &json!({"delivery_id": d.delivery_id.to_string()}), Some(&format!("connector:retry:{}:{}", d.delivery_id.simple(), d.attempts)), Some? — insert_job signature is `insert_job(conn, kind, payload, dedupe_key, max_attempts: i32, due_at: Option<DateTime<Utc>>)` (6 args — verify from jobs.rs: `insert_job(conn: &mut PgConnection, kind: &str, payload: &Value, dedupe_key: Option<&str>, max_attempts: i32, due_at: Option<DateTime<Utc>>)`) — pass `d.max_attempts` and `Some(due_at)` → commit.
     - Else (`Permanent` non-auth or attempts exhausted): `finish_delivery` `status="dead"`, `last_error=Some(e.safe_message())`, `failure_summary=json!([{"reason":"non_retriable_error","count":d.item_count,"retriable":false}])` + `set_flow_last_run` (`Some(e.safe_message())`) + `complete_job` in tx.

`app.rs` (`t01` edits): register `connectors` tick in `.with_ticks` via `register_worker!(connectors, CONNECTORS);`, add `static CONNECTORS: AtomicI64 = AtomicI64::new(0);`, and add `&CONNECTORS` to `workers_ready` slice (`[&SEGMENTS, &JOURNEYS, &DELIVERY, &PRIVACY, &IMPORT, &CONNECTORS]` — `workers_ready` test `worker_readiness_requires_a_recent_successful_pass` checks each static — read that test in `app.rs` lines 88-120 and update it if it references the array length or individual statics so it still tests real logic! `t01` reads `app.rs` test and keeps it compiling/passing logically without weakening it).

---

## 5. HTTP API handlers (`apps/openengage/src/http/handlers/connectors*`)

### 5.1 `handlers/connectors.rs` (`t01` writes once, FROZEN)
- `#![allow(clippy::result_large_err)]`
- Declares `pub(crate) mod catalog; pub(crate) mod common; pub(crate) mod connections; pub(crate) mod deliveries; pub(crate) mod flows; pub(crate) mod oauth;`
- `macro_rules! handler` exactly like `delivery.rs` (`pub async fn $name(request: Request) -> laravel::Result<Response>` wrapping inner `$inner(&request).await` into `Ok(...)`), generating `_handler` wrappers for all inner fns.
- `pub fn register(route: &mut Router)` registers under `/v1` (prefix added by `api.rs`):
  - `GET /connectors/catalog` → `catalog::catalog_index` (`catalog_index_handler`)
  - `GET /connectors/connections` → `connections::list_connections`
  - `POST /connectors/connections` → `connections::create_connection`
  - `GET /connectors/connections/{connection_id}` → `connections::get_connection_detail`
  - `PATCH /connectors/connections/{connection_id}` → `connections::patch_connection`
  - `DELETE /connectors/connections/{connection_id}` → `connections::delete_connection`
  - `POST /connectors/connections/{connection_id}/test` → `connections::test_connection`
  - `GET /connectors/oauth/{provider}/start` → `oauth::oauth_start`
  - `GET /connectors/flows` → `flows::list_flows`
  - `POST /connectors/flows` → `flows::create_flow`
  - `GET /connectors/flows/{flow_id}` → `flows::get_flow`
  - `PATCH /connectors/flows/{flow_id}` → `flows::patch_flow`
  - `DELETE /connectors/flows/{flow_id}` → `flows::delete_flow`
  - `POST /connectors/flows/{flow_id}/test` → `flows::test_flow`
  - `POST /connectors/flows/{flow_id}/sync` → `flows::sync_flow_now`
  - `GET /connectors/deliveries` → `deliveries::list_deliveries`
  - `GET /connectors/deliveries/{delivery_id}` → `deliveries::get_delivery`
  - `POST /connectors/deliveries/{delivery_id}/replay` → `deliveries::replay_delivery`
  - `POST /connectors/deliveries/replay-batch` → `deliveries::replay_batch`
  Note `POST /connectors/deliveries/replay-batch` — check router matching order: `POST` routes are `/connectors/deliveries/{delivery_id}/replay` (3 segments after deliveries? `/connectors/deliveries/{delivery_id}/replay` is 3 segments vs `/connectors/deliveries/replay-batch` is 2 segments — NO overlap, safe!). Also avoid `GET /connectors/flows/{flow_id}` colliding with anything literal — no literal GET subpaths of `/connectors/flows` besides `/{flow_id}`, safe!
- Inner function signatures in submodules (`t01` stubs, each returning `pub(crate) async fn name(request: &Request) -> Result<Response, Response>`):
  - `catalog.rs` (`t09`): `catalog_index`
  - `connections.rs` (`t08`): `list_connections`, `create_connection`, `get_connection_detail`, `patch_connection`, `delete_connection`, `test_connection`
  - `oauth.rs` (`t08`): `oauth_start` (`pub(crate) async fn oauth_start(request: &Request) -> Result<Response, Response>`) and `pub(crate) async fn oauth_callback_handler(request: Request) -> laravel::Result<Response>` — `oauth_callback_handler` is registered directly in `register_plain` (NOT via `handler!` macro since it returns `laravel::Result<Response>` directly — `t01` writes `route.get("/integrations/oauth/callback", oauth::oauth_callback_handler);` and `oauth_callback_handler` stub in `t01` returns `Ok(...)` with `laravel::Result<Response>`).
  - `flows.rs` (`t09`): `list_flows`, `create_flow`, `get_flow`, `patch_flow`, `delete_flow`, `test_flow`, `sync_flow_now`
  - `deliveries.rs` (`t10`): `list_deliveries`, `get_delivery`, `replay_delivery`, `replay_batch`

`t01` also edits:
- `crates` no — app files:
  - `apps/openengage/src/http/handlers/mod.rs`: add `pub mod connectors;` (alphabetical after `console_accounts`).
  - `apps/openengage/src/routes/api.rs`: inside `route.middleware(IdempotencyKey).group(|route| { ... })` add `handlers::connectors::register(route);`.
  - `apps/openengage/src/routes/plain.rs`: add `crate::http::handlers::connectors::register_plain(route);`.

### 5.2 `handlers/connectors/common.rs` (`t01` writes fully, FROZEN)
Imports & re-exports for submodules:
```rust
#![allow(clippy::result_large_err)]
pub(crate) use chrono::{DateTime, Utc};
pub(crate) use open_engage_domain::Scope;
pub(crate) use open_engage_storage::delivery as dstore;
pub(crate) use open_engage_connectors::providers::{self, common as pcommon};
pub(crate) use serde_json::{json, Map, Value};
pub(crate) use uuid::Uuid;
pub(crate) use laravel::prelude::{Request, Response};
pub(crate) use crate::http::handlers::common::{authorize_scope, field_err, internal, json_resp, problem_field, query_map, route_param, svc_or_internal};
```
(Verify each of those names exists in `crate::http::handlers::common` — `fmt_ts` not needed because `common.rs` defines `fmt_opt` and `fmt_req` below.)
Helper fns (`pub(crate)`):
- `fmt_opt(t: &Option<DateTime<Utc>>) -> Value` (`t.map(|v| Value::String(v.format("%Y-%m-%dT%H:%M:%SZ").to_string())).unwrap_or(Value::Null)`)
- `fmt_ts(v: DateTime<Utc>) -> String` (`v.format("%Y-%m-%dT%H:%M:%SZ").to_string()`)
- `actor_id_of(p: &crate::http::auth::Principal) -> String` (`p.actor.clone()` — verify `Principal` type path: `authorize_scope` returns `Result<Principal, Response>` where `Principal` imported in `handlers/common.rs` from `crate::http::auth::{... Principal ...}` — use `crate::http::auth::Principal` and `.actor`).
- `conn_json(c: &dstore::ConnectionRecord) -> Value` — keys: `connection_id`, `provider`, `name`, `status`, `auth_type`, `public_config`, `has_credentials: true`, `last_tested_at` (via `fmt_opt`), `last_test_status`, `last_test_error`, `last_test_latency_ms`, `health_detail`, `active_flow_count`, `created_by`, `created_at` (`fmt_ts`), `updated_at` (`fmt_ts`). NO ciphertext/nonce/secret_version exposure (secret_version not secret, omit anyway).
- `flow_json(f: &dstore::FlowRecord, conn: Option<&dstore::ConnectionRecord>) -> Value` — `flow_id`, `connection_id`, `name`, `kind`, `status`, `segment_id` (string or Null), `target`, `last_run_at` (`fmt_opt`), `last_error`, `created_at`, `updated_at`, `provider` (`conn.map(|c| c.provider.clone()).unwrap_or_default()`), `connection_name` (`conn.map(|c| c.name.clone()).unwrap_or_default()`), `tested_ok` (`conn.map(|c| dstore::flow_tested_ok(f, c)).unwrap_or(false)`), `test_status` (`"tested"` if `tested_ok` else `"untested"`).
- `flow_json_with_map(f: &dstore::FlowRecord, conns: &std::collections::HashMap<Uuid, dstore::ConnectionRecord>) -> Value` (`flow_json(f, conns.get(&f.connection_id))`).
- `delivery_list_json(d: &dstore::ConnectorDeliveryRecord) -> Value` — `delivery_id`, `flow_id`, `flow_name`, `flow_kind`, `provider`, `connection_id`, `connection_name`, `kind`, `op`, `status`, `attempts`, `max_attempts`, `due_at` (`fmt_ts`), `last_status_code`, `last_error`, `provider_ref`, `item_count`, `success_count`, `failed_count`, `failure_summary`, `replay_of` (string or Null), `created_at`, `updated_at`, `delivered_at` (`fmt_opt`).
- `delivery_detail_json(d: &dstore::ConnectorDeliveryRecord) -> Value` — `delivery_list_json(d)` merged with `subject_id`, `dedupe_key`, `payload`, `request_preview`, `response_preview`.
- `stats_json(s: &dstore::DeliveryStats) -> Value` — `delivered_24h, failed_24h, queued, retrying, needs_action`.
- `shared_client() -> &'static reqwest::Client` — `static CLIENT: std::sync::OnceLock<reqwest::Client>`, `.no_proxy().timeout(Duration::from_secs(30)).redirect(reqwest::redirect::Policy::none()).build()` with fallback to default client if build fails (`.unwrap_or_else(|_| reqwest::Client::new())` — `unwrap_or_else` allowed!).
- `body_object(request: &Request) -> Result<Map<String, Value>, Response>` — reads bytes via `crate::http::handlers::common::body_bytes(request)` and parses JSON (`serde_json::from_slice::<Value>`) — verify `body_bytes` and `parse_json_body` visibility in `handlers/common.rs` (`pub fn` or `pub(crate) fn` — `t01` checks and uses `parse_json_body(request, body_bytes(request), true)` like `destinations.rs` or `serde_json::from_slice` on `body_bytes(request)` — `body_bytes` returns `&[u8]`? `t01` checks exact signature at `handlers/common.rs` and adapts helper internals so signature `pub(crate) fn body_object(request: &Request) -> Result<Map<String, Value>, Response>` is exact!). Empty body (`b""`) → `Ok(Map::new())`.
- `reject_unknown_fields(obj: &Map<String, Value>, allowed: &[&str]) -> Option<Response>` — returns `Some(field_err("body", "unknown_field", ...))` for first unknown key.
- `validate_public_config(v: &Value) -> Result<(), String>` — must be object; keys forbidden (case-insensitive contains) `secret`, `token`, `password`, `credential`, `api_key`, `private_key`, `signing`; serialized `to_string().len() <= 8192`; values strings (≤512 chars), numbers, bools, null, or arrays of ≤50 strings/numbers; nested object allowed max 1 level with same key rules.
- `required_credential_keys(provider: &str) -> &'static [&'static str]`:
  - `"meta"` | `"tiktok"` | `"slack"` | `"hubspot"` → `&["access_token"]`
  - `"google_analytics"` | `"mailchimp"` → `&["api_key"]` — note GA4 secret field: make GA4 use `api_secret` OR `api_key`? Standardize GA4 credential key = `"api_secret"` (`required_credential_keys("google_analytics") = &["api_secret"]`), `mailchimp` = `"api_key"`, `hubspot` = `"access_token"` (allow `api_key` alias in `hubspot.rs` adapter too).
  - `"google_ads"` special: either `refresh_token` or `access_token` present (handled by `validate_credentials_for(provider, obj)` helper in `common.rs` rather than static list — provide `pub(crate) fn validate_credentials_for(provider: &str, v: &Value) -> Result<(), String>` implementing exact per-provider rules!).
- `validate_credentials_for(provider: &str, v: &Value) -> Result<(), String>`:
  - `v` must be object, 1..=20 keys, keys match `[a-z0-9_]{1,40}`, each value non-empty string of length ≤ 16384 (after trim not empty — do NOT trim value itself when storing, secrets may have exact bytes, reject surrounding whitespace only if empty after trim).
  - Required key rules: `meta`/`tiktok`/`slack`/`hubspot` require `access_token` (`hubspot` also accepts `api_key` if `access_token` absent — but store as given; `hubspot.rs` adapter accepts either); `google_analytics` requires `api_secret`; `mailchimp` requires `api_key`; `google_ads` requires `access_token` OR `refresh_token` non-empty.
- `encrypt_credentials_json(master_key: &[u8], value: &Value) -> Option<(Vec<u8>, Vec<u8>)>` — `open_engage_engine::delivery::encrypt_secret(master_key, &value.to_string())`.
- `decrypt_credentials_json(master_key: &[u8], c: &dstore::ConnectionRecord) -> Option<Value>` — `open_engage_engine::delivery::decrypt_secret(master_key, &c.credentials_ciphertext, &c.credentials_nonce)` then `serde_json::from_str().ok()`.
- `parse_uuid_route(request: &Request, param: &str) -> Result<Uuid, Response>` (`route_param` string parse or `field_err(param, "invalid_id", "invalid UUID")`).
- `parse_query_uuid(q: &std::collections::HashMap<String, String>, key: &str) -> Option<Uuid>` (`q.get(key).and_then(|s| Uuid::parse_str(s).ok())` — invalid non-empty value ignored or handled by caller).
- `public_base_url(request: &Request) -> String` — `OPENENGAGE_PUBLIC_URL` env non-empty trimmed of trailing `/` else derive from `X-Forwarded-Proto`/`X-Forwarded-Host`/`Host` headers (check how `webauthn_oidc.rs` `request_base` works — read it and mirror logic in `common.rs`).
- `audit_conn(conn: &mut sqlx::PgConnection, action: &str, actor_id: &str, subject_type: &str, subject_id: &str, payload: &Value) -> std::result::Result<(), open_engage_storage::StorageError>` — calls `dstore::insert_audit(conn, &format!("connector.{action}"), "user", Some(actor_id), Some(subject_type), Some(subject_id), payload).await.map(|_| ())`.
- `provider_label(provider: &str) -> &'static str` — `"Meta"`, `"Google Ads"`, `"Google Analytics 4"`, `"TikTok"`, `"HubSpot"`, `"Mailchimp"`, `"Slack"`, else `"Integration"`.

### 5.3 Behavior details for `t08`, `t09`, `t10` handlers
All handlers use `Result<Response, Response>` inner style (return `Ok(json_resp(...))` on success, `Err(field_err(...))` on validation errors, `?` works on `Result<_, Response>` because return `Err` type is `Response`). DB errors: map `.map_err(|e| { tracing::warn!(error=%e, "connector db error"); internal() })?` — helper macro or closure, never `unwrap`. Writes that touch multiple rows run inside `svc.pool.begin().await` transaction + commit so audit and data commit atomically.

#### `t08` `connections.rs`
- `list_connections`: `Scope::Read` → `{ "data": [conn_json...] }` (status 200).
- `get_connection_detail`: `Scope::Read` → parse `{connection_id}` → `get_connection` (404 `prob(404, "not_found", "Not Found", "connection not found")` if missing) + `list_flows(pool, Some(id), None)` → `{ "connection": conn_json(c), "flows": [flow_json_with_map...] }`.
- `create_connection`: `Scope::Admin`, `body_object`, `reject_unknown_fields(&obj, &["provider","name","auth_type","credentials","public_config"])`. Validate `provider` in `dstore::CONNECTOR_PROVIDERS`, `name` 1..200 chars, `auth_type` in `["oauth","token","api_key","basic"]` default per provider (`meta`/`tiktok`/`slack`/`google_ads`→`"token"`, `hubspot`/`mailchimp`/`google_analytics`→`"api_key"`). `validate_credentials_for(provider, &credentials)`, `validate_public_config(&public_config)`. Encrypt creds → `insert_connection` + `audit_conn` (`"connection.created"`) in tx → `201` `conn_json(record)`.
- `patch_connection`: `Scope::Admin`, parse id, fetch existing (`404` if missing), `body_object`, `reject_unknown_fields(&["name","public_config","credentials","status"])`. Validate `name` if present (1..200), `public_config` if present (`validate_public_config` — merge or replace? Replace `public_config` when passed — document in UI spec: client sends full desired `public_config`), `credentials` if present (`validate_credentials_for` then encrypt). `status` if present must be in `CONNECTION_STATUSES` and `disconnected` only via DELETE (allow `connected`/`paused`/`needs_attention` manual toggle). `update_connection` + `audit_conn` (`"connection.updated"`) in tx → `200` `conn_json`.
- `delete_connection`: `Scope::Admin`. If `?force=true` NOT in `query_map` and connection has active flows (`active_flow_count > 0` from `get_connection`) → `Err(prob(409, "active_flows_exist", "Active flows use this connection", "Pause or delete active flows first, or pass force=true to delete them with the connection."))`. Else in tx `delete_connection_tx`? Storage `delete_connection(pool: &PgPool, id: Uuid)` takes pool — call `dstore::delete_connection(&svc.pool, id)` (cascades flows & deliveries in Postgres), then `audit_conn` in separate small tx (or `audit_conn` first in its own tx — best: begin tx, call `insert_audit` via `audit_conn`, and `sqlx::query("DELETE FROM delivery.connector_connections WHERE connection_id=$1")`? No raw SQL in handlers convention — `t01` also provides `delete_connection_tx(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<bool>` in storage so handler runs DELETE + audit in ONE tx! Add `delete_connection_tx` to `t01` storage list — keep `delete_connection(pool, id)` too). Returns `204` empty `Response` (`NoContent` or `Response::new(...).with_status(204)` — `laravel::http::NoContent` like `destinations.rs` or `json_resp(json!({}), 200)` — return `Ok(json_resp(json!({"deleted": true}), 200))` — simplest JSON response works with `apiDelete` which parses JSON!).
- `test_connection`: `Scope::Admin`. Fetch `conn` (`404` if missing). Load creds via `decrypt_credentials_json` (`internal` on failure). Call `providers::test_connection_for(&conn.provider, shared_client(), &conn.public_config, &creds).await`:
  - `Ok(out)`: determine `ok = out.ok`, `new_status` = if `ok` `"connected"` else `conn.status` (if `conn.status == "needs_attention"` and test failed, stays `needs_attention`). `new_creds` from `out.new_credentials` encrypted if Some; `new_public` = None. Call `touch_connection_test(conn, id, ok, latency_ms i32, error = if ok None else Some(&out.detail), new_status, new_creds_ref, None)` in tx + `audit_conn("connection.test", ..., payload = {"ok": ok})` → `200` `json!({"ok": ok, "latency_ms": out.latency_ms, "detail": out.detail, "provider_ref": out.provider_ref, "connection": conn_json(updated)})`.
  - `Err(e)`: `status_after` = if `e.is_auth_invalid()` `"needs_attention"` else `conn.status.clone()`; `touch_connection_test` `ok=false`, `latency_ms=0`, `error=Some(&e.safe_message())` → `200` `json!({"ok": false, "status_code": e.status_code(), "error_kind": if e.is_auth_invalid() { "auth_invalid" } else if matches!(e, ProviderError::Retryable{..}) { "retryable" } else { "permanent" }, "detail": e.safe_message(), "connection": conn_json(updated)})`. Always HTTP 200 on a completed test run (pass or fail) so UI renders result card inline cleanly!

#### `t08` `oauth.rs`
- State token format: `<base64url_no_pad(payload_json)>.<base64url_no_pad(hmac_sha256)>`. `payload_json = json!({"p": provider, "a": actor_id, "n": nonce_hex (16 random bytes via rand::random::<[u8;16]>() hex), "exp": unix_now + 600})`. Sign bytes = `payload_json` bytes with `Hmac<Sha256>::new_from_slice(&svc.config.master_key)` (`master_key` type `Vec<u8>` — verify `svc.config.master_key` type in `config/runtime.rs`, `encrypt_secret(master_key: &[u8])` so `&svc.config.master_key` coerces). Use `base64` crate (`base64::Engine`, `base64::engine::general_purpose::URL_SAFE_NO_PAD` — `base64` in app deps) for payload encode & mac encode; `subtle::ConstantTimeEq` (in app deps) for mac compare.
- `oauth_start`: `authorize_scope(request, Scope::Admin)`. `provider` param in `["meta","google_ads","tiktok"]` else 404/422. `oauth::oauth_client_creds(provider)` else `Err(field_err("provider", "oauth_not_configured", "OAuth app credentials are not set on this deployment — use manual credentials or configure OPENENGAGE_* env vars."))`. `redirect_uri = format!("{}/integrations/oauth/callback", public_base_url(request))`. `state` signed as above. `url = oauth::build_authorize_url(provider, &client_id, &redirect_uri, &state)`. Return `Ok(json_resp(json!({}), 302).with_status(302).with_header("location", url))` (mirror `webauthn_oidc.rs:650`).
- `oauth_callback_handler(request: Request) -> laravel::Result<Response>`:
  - `let svc = crate::services::services().await` — signature: `services().await` returns `Result<&'static Services, ...>` (see `svc_or_500`/`services()` usage — use `crate::services::services().await.map_err(|_| ...)` or call `super::common::svc_or_internal`? That's for inner style; inside `laravel::Result` handler just `let svc = match crate::services::services().await { Ok(s) => s, Err(_) => return Ok(json_resp(json!({"detail":"service unavailable"}), 503)) };` — check `services()` return type in `apps/openengage/src/services.rs` when writing!). Simpler: wrap inner logic as `async fn callback_inner(request: &Request) -> Result<Response, Response>` and `pub(crate) async fn oauth_callback_handler(request: Request) -> laravel::Result<Response> { Ok(match callback_inner(&request).await { Ok(r) => r, Err(r) => r }) }` — exact same pattern, returns `Ok(Response)` cleanly!
  - `q = query_map(&request)`. If `q.get("error")` → redirect 302 to `/integrations/setup?oauth_error=...` (`urlencode` via helper in `common.rs`: `pub(crate) fn urlencode(s: &str) -> String` — implement simple percent-encoding of non-unreserved bytes (`A-Z a-z 0-9 - _ . ~` kept, others `%XX` — 10 lines pure Rust in `connectors/common.rs` so zero `url` crate dependency issue!). Also preserve `provider` in redirect if state decodable.
  - Verify `state` HMAC + `exp >= now` + decode payload → `(provider, actor_id)`. Invalid → 302 redirect to `/integrations/setup?oauth_error=invalid_or_expired_state` (do NOT render raw error — safe redirect).
  - `code` = `q.get("code").or_else(|| q.get("auth_code"))` non-empty else redirect `/integrations/setup?provider={provider}&oauth_error=missing_code`.
  - `redirect_uri` = same `format!("{}/integrations/oauth/callback", public_base_url(request))` (must match start — since `Host` header on callback is our app's public host in prod and `OPENENGAGE_PUBLIC_URL` in dev if needed, note wizard displays exact callback URL to user).
  - `providers::oauth::exchange_code(shared_client(), &provider, code, &redirect_uri).await` → on Err redirect `/integrations/setup?provider={p}&oauth_error={urlencode(e.safe_message())}`.
  - Encrypt creds → tx: `insert_connection(NewConnection { provider: p, name: format!("{} (OAuth)", provider_label(p)), auth_type: "oauth", ..., public_config: pub_cfg, created_by: Some(actor_id), initial_status: Some("connected") })` + `audit_conn("oauth.connected", ...)` → commit → 302 redirect `Location: /integrations/setup?provider={p}&connection_id={new_id}`. All redirects relative (`/integrations/setup...`) via `json_resp(json!({}), 302).with_status(302).with_header("location", loc)`.

#### `t09` `catalog.rs` & `flows.rs`
`catalog.rs`:
- `catalog_index` (`Scope::Read`): returns `{ "data": [...], "env": oauth::env_status() }` where `"data"` = typed provider manifest array for the **7 real third-party providers** (and optionally built-in cards — Inertia `dashboard/integrations.rs` builds full page `integrations` list for `IntegrationEntry` compatibility; `GET /v1/connectors/catalog` returns the 7 third-party manifests with rich `setup` schemas for the wizard!). Exact shape per entry in §7 TypeScript `ConnectorManifest` — include:
  - `id` (`"meta"`, `"google_ads"`, `"google_analytics"`, `"tiktok"`, `"hubspot"`, `"mailchimp"`, `"slack"`), `name`, `provider_label`, `category` (`"Ads & audiences"`, `"Analytics"`, `"CRM"`, `"Messaging & email"`), `accent` (hex string e.g. `"#1877F2"` for badge color), `short` (2-letter monogram e.g. `"M"`, `"G"`, `"♪"`),
  - `capabilities`: array of `{ "kind": "audience_sync"|"event_forward"|"record_sync"|"notification", "label": "...", "description": "..." }` (meta & tiktok have 2: `audience_sync` + `event_forward`; `google_ads` & `mailchimp` 1 `audience_sync`; `google_analytics` 1 `event_forward`; `hubspot` 1 `record_sync`; `slack` 1 `notification`),
  - `supports_oauth: bool` (`meta`, `google_ads`, `tiktok` true — also field `oauth_configured: bool` from `oauth::oauth_configured(id)`),
  - `auth_fields`: array of `{ "key": "access_token", "label": "Access token", "secret": true, "required": true, "placeholder": "..." }` — secret credential keys marked `secret: true` (UI renders password inputs into `credentials` object); non-secret config fields listed separately in `config_fields`:
  - `config_fields`: array of `{ "key": "ad_account_id", "label": "Ad account ID", "required": false, "placeholder": "act_123456789" }` (stored in `public_config`):
    - `meta`: config `ad_account_id` (optional at connect — can be set later), `pixel_id` (optional — used by CAPI flows), `graph_api_version` (optional default `"v25.0"`); creds `access_token` (label `"Access token (system user or OAuth)"`).
    - `google_ads`: config `customer_id` (`required: false` for connect, needed for target/test — label `"Customer ID (digits or XXX-XXX-XXXX)"`), `login_customer_id` (optional MCC), `developer_token` (secret:false? Developer token IS sensitive — put `developer_token` in `auth_fields` with `secret: true`? Storage `public_config` validation forbids key containing `token` — so `developer_token` MUST go in `credentials`! Put `developer_token` in `auth_fields` `secret: true, required: false` so adapter reads `credentials.developer_token` first else env `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN`! Document that for `t03`!). creds also `refresh_token` (`secret: true, required: false`), `access_token` (`secret: true, required: false` — UI label explains one of refresh or access token required).
    - `tiktok`: config `advertiser_id` (`required: true` in Step 1/2 — allow at `public_config` — note `validate_public_config` forbids keys containing `token`/`secret`/`key`? Check forbidden list: `secret`, `token`, `password`, `credential`, `api_key`, `private_key`, `signing` — `advertiser_id` contains none → allowed! `pixel_code` allowed!), creds `access_token` required. Also config `pixel_code` optional (for Events API flows).
    - `google_analytics`: config `measurement_id` (`required: true` — no forbidden substring), creds `api_secret` (`secret: true`).
    - `hubspot`: config `{}` (none required), creds `access_token` (`secret: true`, label `"Private App token"`).
    - `mailchimp`: config `server_prefix` (`required: false`, label `"Server prefix (e.g. us21 — inferred from API key if blank)"`), creds `api_key` (`secret: true`).
    - `slack`: config `{}` (channel set on flow `target`), creds `access_token` (`secret: true`, label `"Bot User OAuth Token (xoxb-…)"`).
  - `data_exchanged`: string[], `prerequisites`: string[] (include TikTok 1,000 minimum note, Google developer token basic access note, Meta system user / OAuth scopes note, Slack invite bot to channel note), `instructions`: string[] (numbered setup steps), `keywords`: string (search haystack).
- Pure `pub(crate) fn manifests() -> Vec<Value>` in `catalog.rs` — `pub(crate)` so `dashboard/integrations.rs` (`t10`) CANNOT call `catalog::manifests()` if module `catalog` is `pub(crate)` inside `handlers::connectors` — YES it can: `crate::http::handlers::connectors::catalog` is `pub(crate) mod catalog` and `manifests` is `pub(crate) fn` → accessible anywhere in the crate, including `handlers::dashboard::integrations`! `t10` calls `crate::http::handlers::connectors::catalog::manifests()` to build third-party cards on `/integrations` Inertia page — guaranteed single source of truth for catalog between REST `/v1/connectors/catalog` and Inertia page! Also expose `pub(crate) fn roadmap_items() -> Vec<Value>` in `catalog.rs` returning 6 roadmap items `[{"id":"linkedin_ads","name":"LinkedIn Matched Audiences","note":"Coming soon"}, ...]` so `t10` and UI share them.

`flows.rs` (`t09`):
- Target validation pure fn `pub(crate) fn validate_flow_target(provider: &str, kind: &str, segment_id: Option<Uuid>, target: &Value) -> Result<(), String>` (also used by `t10`? Only flows.rs uses it; make `pub(crate)` anyway). Rules:
  - `kind` in `dstore::FLOW_KINDS`, `target` object, `target.to_string().len() <= 32_768`.
  - Capability support matrix per provider (reject mismatched `(provider, kind)` with clear message `"provider {provider} does not support {kind}"`):
    - `meta` → `audience_sync`, `event_forward`
    - `tiktok` → `audience_sync`, `event_forward`
    - `google_ads` → `audience_sync`
    - `mailchimp` → `audience_sync`
    - `google_analytics` → `event_forward`
    - `hubspot` → `record_sync`
    - `slack` → `notification`
  - Per-kind required fields:
    - `audience_sync` (`segment_id` REQUIRED — else `"segment_id is required for audience_sync flows"`): validate `target` object; `identifier_priority` if present must be array of strings subset of `["email","phone","external_id"]` non-empty. Provider extras: `mailchimp` requires `target.list_id` non-empty string; `meta` `audience_id` or `audience_name` optional (auto-create uses `audience_name` default `"OE: <segment name>"` — allow blank both, adapter uses default name); `google_ads` optional `user_list_resource_name` or `user_list_name` (blank → adapter creates with default name); `tiktok` optional `audience_id` or `audience_name` and optional `calculate_type` in `["EMAIL_SHA256","PHONE_SHA256"]` (default from `identifier_priority[0]`).
    - `event_forward` (`segment_id` must be None or ignored — set `segment_id` to None on insert if `kind == 'event_forward'`): validate `target` object; optional `event_names` array of strings (≤200 items, each ≤120 chars), `event_mappings` object string→string (≤200 entries), `param_mapping` object string→string; `meta` pixel_id from `target.pixel_id` or `conn.public_config.pixel_id` — for `POST /flows` require `pixel_id` present in target or connection `public_config` else return `"pixel_id is required for Meta event_forward (set on connection or target)"`; `tiktok` require `pixel_code` in target or `conn.public_config.pixel_code` (else 422 clear message); `google_analytics` require `measurement_id` in target or `conn.public_config.measurement_id` (else 422). Also allow `target.event_mappings` to be set and `event_names` omitted (`flow_matches_event` handles).
    - `record_sync` (HubSpot, `segment_id` REQUIRED — contacts synced from segment): optional `field_mappings` object `{ "<profile_attr_or_email/phone>": "<hubspot_property>" }` (validate keys/values short strings, keys NOT containing `token`/`secret`/`password` — `email` IS allowed as source key in field_mappings! Only values sent are mapped user fields by `hubspot.rs`); `id_property` optional default `"email"`, `default_properties` object optional.
    - `notification` (Slack, `segment_id` OPTIONAL — segment entry alert if set, or event alert via `target.event_types` if `segment_id` None): `target.channel` required non-empty string (when connection has bot token — always for Slack here); `target.text_template` optional string ≤2000 chars (default `"Open-Engage: {{event_type}} for user {{user_id}}"`); `target.event_types` optional array of lifecycle event strings (default `["segment.membership.changed"]` if `segment_id` None and `event_types` omitted — set default at creation so Slack notifications actually fire!). For `segment_id` Some on notification flow, `fan_out_lifecycle` handles segment entry; for `segment_id` None `fan_out_lifecycle` AND `fan_out_tracked_event` check `target.event_types` — good!
- `create_flow` (`Scope::Admin`):
  - `body_object`, `reject_unknown_fields(["connection_id","name","kind","segment_id","target"])`, `connection_id` valid Uuid and connection exists (`404`/`422` `field_err("connection_id",...)`).
  - `name` 1..200, `kind` valid, `validate_flow_target(...)`.
  - `segment_id` parse from `target` or top-level — top-level `segment_id` string optional/null; for `event_forward` force None. Also if `segment_id` is Some verify segment exists (`SELECT EXISTS(SELECT 1 FROM segments.segment_defs WHERE segment_id=$1)` — add `pub async fn segment_exists(pool: &PgPool, id: Uuid) -> Result<bool>` to `t01` storage `connectors.rs` so handlers don't write SQL!). Add `segment_exists` to `t01` list!
  - Insert flow (always `paused`) in tx + `audit_conn("flow.created")` → `201` `flow_json(&record, Some(&conn))`.
- `list_flows` (`Scope::Read`): query `connection_id`, `segment_id` optional UUIDs → `list_flows` + `list_connections` to build `HashMap<Uuid, ConnectionRecord>` → `{ "data": [flow_json_with_map...] }`.
- `get_flow` (`Scope::Read`): flow (`404` if missing) + conn → `flow_json`.
- `patch_flow` (`Scope::Admin`): `get_flow_tx`/`get_flow` (`404`), `body_object`, `reject_unknown_fields(["name","status","segment_id","target"])`. Build `FlowPatch`:
  - `name` validate if present.
  - `target` validate via `validate_flow_target(provider, kind, new_segment_id, target)` if present.
  - `segment_id` if key present: `Some(None)` if JSON null else `Some(Some(uuid))` (validate `segment_exists` if Some uuid).
  - `status` if present must be `"active"` or `"paused"` (`"error"` not client-settable).
  - Compute candidate flow for test check BEFORE writing: apply prospective values in memory to a clone of `FlowRecord` (`let mut candidate = flow.clone();` set target/name/segment_id per patch) → if requested `status == Some("active")`: require `dstore::flow_tested_ok(&candidate, &conn)` AND `conn.status == "connected"` — else `Err(prob(409, "flow_test_required", "Flow test required", "Run a successful flow test with these settings before activating the flow."))` (or `"connection_not_connected"` message in detail when connection not connected). If check passes, set `patch.tested_config_sha256 = Some(candidate.tested_config_sha256.clone())` (preserve fingerprint when `target` unchanged — `update_flow` already preserves `tested_config_sha256` when `target` not in patch; pass patch through and `update_flow` handles!). Also clear `last_error` (`patch.last_error = Some(None)` on activation).
  - `update_flow` + `audit_conn("flow.updated")` in tx → `200` `flow_json`.
- `delete_flow` (`Scope::Admin`): delete via new `t01` storage `pub async fn delete_flow(conn: &mut sqlx::PgConnection, id: Uuid) -> Result<bool>` + `audit_conn("flow.deleted")` in tx → `200 {"deleted": true}`. (Add `delete_flow` to `t01` list!)
- `test_flow` (`Scope::Admin`): body optional `{ "send_test_event": bool }` (default false). Fetch flow + conn (`404`). Decrypt creds. Call `providers::test_target_for(&conn.provider, shared_client(), &flow.target, &conn.public_config, &creds).await`:
  - If `send_test_event == true` and `conn.provider == "meta"` and `flow.kind == "event_forward"`:
    - Test with `test_event_code` from `flow.target["test_event_code"]` (required for safe test send — if missing return 422 `"set target.test_event_code before sending a test event to Meta"`), build single `EventItem` synthetic (`event_id = format!("oe_test_{}", Uuid::now_v7().simple())`, `event_name = map_event_name(target, first of event_names else "PageView")`, `occurred_at = Utc::now()`, `user` = `Some(UserIdentifiers { user_id: "openengage_test".into(), email: None, phone: None, external_id: Some("openengage-test-user".into()), attributes: json!({}) })`, `properties = json!({"value": 1.0, "currency": "USD"})`, rest default) and call `providers::send_events_for("meta", shared_client(), &EventBatch { ... credentials: creds, target: flow.target.clone() })` — this sends a real test event to Meta **Test Events** console only when `test_event_code` set (safe!).
    - For Slack notification flow with `send_test_event: true`? Optional `POST` via `send_notification_for("slack", ...)` with `text = format!("[Open-Engage test] Notification flow '{}'", flow.name)` — support `send_test_event: true` for Slack too (sends one real Slack message to `target.channel` when explicitly clicked "Send test message" — great UX!). Document in UI so button label changes to `"Send test message to Slack"` for Slack and `"Send test event to Meta Test Events"` for Meta CAPI when `send_test_event` used; default `Test` button always uses non-destructive `test_target_for` (and also call `test_connection_for`? `test_target_for` on each adapter verifies both credential validity AND target — specify adapters' `test_target` must also validate credentials by calling/checking target with the token — yes, every `test_target` HTTP call uses the credentials, so a passing `test_target` proves credentials work!).
  - On pass (`Ok(out)` with `out.ok`): `fp = dstore::flow_fingerprint(&flow.kind, &flow.target, flow.connection_id, conn.secret_version)`, `record_flow_test(conn, id, &fp, true, None)` in tx + `audit_conn("flow.test", payload {"ok": true})` → `200 { "ok": true, "latency_ms": out.latency_ms, "detail": out.detail, "flow": flow_json(&refreshed_flow, Some(&conn)) }`. Also if `out.new_credentials` Some encrypt & `save_connection_credentials` first.
  - On `Ok(out)` with `!out.ok` or `Err(e)`: `record_flow_test(conn, id, "", false, Some(&detail))` in tx (`fingerprint` param unused when `ok=false`, pass `""`) → `200 { "ok": false, "latency_ms": ..., "detail": ..., "error_kind": "auth_invalid"|"retryable"|"permanent", "flow": flow_json(&refreshed_flow, Some(&conn)) }` (if `e.is_auth_invalid()` also call `mark_connection_auth_failed` in tx so connection shows `needs_attention`).
- `sync_flow_now` (`Scope::Admin`): fetch flow & conn (`404`). Require `flow.status == "active"` (else 409 `flow_not_active`) AND `flow_tested_ok` (else 409 `flow_test_required`) AND `flow.kind` in `["audience_sync","record_sync"]` (`notification` on segment also supports `sync` snapshot → notification fan-out for all current segment members? Allow `notification` snapshot too if `segment_id` Some — worker snapshot handles `record_sync` and `audience_sync`; for `notification` snapshot either support or return 422 `"sync now is only for segment-bound flows (audience_sync, record_sync)"` — simplest: support `audience_sync` and `record_sync` with `segment_id` required). Enqueue parent snapshot delivery via `insert_delivery_and_job` with `kind='audience_snapshot'`, `op='add'` (`"upsert"` for `record_sync`), `dedupe_key = format!("snapshot:{}:{}", flow.flow_id.simple(), Uuid::now_v7().simple())`, `payload = json!({"trigger": "manual_sync_now"})`, `item_count = segment_member_count` (nice: item_count accurate upfront!) in tx + `audit_conn("flow.sync_now")` → `202` `{ "delivery_id": new_id, "status": "queued" }` (409 `duplicate` handling not needed since UUID dedupe key).

#### `t10` `deliveries.rs`
- `list_deliveries` (`Scope::Read`): query params `flow_id`, `connection_id`, `provider` (validate non-empty string), `status` (must be in `DELIVERY_STATUSES` if present), `limit` parse u32 default 50 max 200, cursor decode from `q.get("cursor")`: format `"<rfc3339_ts>|<uuid>"` — parse `DateTime::parse_from_rfc3339` + `Uuid::parse_str` (invalid cursor → 422 `field_err("cursor", "invalid_cursor", ...)`). Build `DeliveryFilter` → `list_deliveries` + `delivery_stats` (or `delivery_stats` only when `include_stats` default true — cheap aggregate; compute `stats` always for Sync Runs KPIs). `next_cursor`: if `rows.len() == limit` take last row `format!("{}|{}", r.created_at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true), r.delivery_id)` else Null. Return `{ "data": [delivery_list_json...], "summary": stats_json(&stats), "next_cursor": ... }`.
- `get_delivery` (`Scope::Read`): `get_delivery` (`404`) → `200` `{ "delivery": delivery_detail_json(&d) }`.
- `replay_delivery` (`Scope::Admin`): load `get_delivery` (`404`); in tx `replay_delivery_tx` — storage `replay_delivery(conn: &mut PgConnection, id)` takes `&mut PgConnection` so call inside tx (`dstore::replay_delivery(&mut *tx, id).await`) + `audit_conn("delivery.replayed", payload {"source_delivery_id": ...})` → commit → `202` `{ "delivery_id": new_id }`. Optional check: if flow not active return 409 `flow_not_active` (fetch flow first and require `status='active'` — prevents replaying into paused flow which would only cancel!). Also `flow_tested_ok` check so replay respects stale-test protection!
- `replay_batch` (`Scope::Admin`): `body_object` optional `flow_id`, `limit` (default 100). Call `dstore::replay_retriable(&svc.pool, flow_id_opt, limit)` → audit in tx (`"delivery.replay_batch"`, `count`) → `202` `{ "replayed": ids.len(), "delivery_ids": ids }`.

### 5.4 Inertia page props (`t10` implements `dashboard/integrations.rs` and `dashboard/connectors.rs`; `t11` consumes)

1. `GET /integrations` (and `/console/integrations`) → Inertia `"Dashboard/Integrations"` props:
   - `integrations`: `{"data": [...], "next_cursor": Value::Null}` — MUST contain:
     - Existing 7 built-in entries with their exact existing fields (`id`, `name`, `provider`, `category`, `direction`, `purpose`, `setup_method`, `status`, `status_detail`, `evidence`, `verification`, `data_exchanged`, `prerequisites`, `instructions`, `action_href`, `action_label`, `requires_scope`, `keywords`) so existing built-in cards and their links continue to work. Keep their `id`s (`http-sdk-ingestion`, `file-imports`, `signed-webhooks`, `ses-email`, `twilio-sms`, `push-notifications`, `in-app-messages`) and `ALLOWED_STATUSES` values (`available`, `configured`, `configured_unverified`, `not_configured`, `unknown`) valid so inline `dashboard/integrations.rs` unit tests can be updated minimally and `lib/integrations.test.ts` compatibility stays easy.
     - Plus 7 third-party cards built from `catalog::manifests()` mapped into the SAME base fields PLUS extra fields `connector_provider: "<id>"`, `supports_connector_flow: true`, `category` = provider category (`"Ads & audiences"`, `"Analytics"`, `"CRM"`, `"Messaging & email"`), `action_href` = `"/integrations/setup?provider=<id>"` (for `manage` action frontend opens connection drawer or `/integrations?connection_id=<id>` — set `action_href` to `/integrations/setup?provider=<id>`), `action_label` = `"Connect"` or `"Manage"` (computed from `connections` matching `provider` — `"Connected"` count), `status` mapped to existing `ALLOWED_STATUSES` values (`not_configured` if 0 connections of that provider, `configured` if ≥1 connection `status=='connected'` with a passed test, `configured_unverified` if connections exist but none tested OK, `unknown` if connections read failed; and add extra field `ui_status` with values `"not_connected"|"connected"|"needs_attention"` for richer UI badges while keeping `status` in `ALLOWED_STATUSES` for backward compatibility!). Also include `connected_count: number`, `capabilities_summary: string[]` on each card.
     - Also include roadmap cards? Put roadmap items in separate prop `roadmap` (`catalog::roadmap_items()`) so filter categories on Discover stay clean; frontend renders roadmap strip at bottom like Stitch!
   - `connections`: `{"data": [conn_json...]}` (from `list_connections` — if read fails, `{"data": []}` and `indicators_unavailable: true`).
   - `flows`: `{"data": [flow_json...]}` (from `list_flows(pool, None, None)` with `conns` map).
   - `summary`: `{"connected_apps": <count connections with status=='connected'>, "total_providers_connected": <distinct provider count with connections>, "active_flows": <count flows status=='active'>, "profiles_synced_24h": <delivered_24h + success count? Use `delivered_24h` batches or `success_count` sum — compute `profiles_synced_24h` via `stats.delivered_24h` or add storage `sum_success_24h`? Keep simple: `profiles_synced_24h` = `stats.delivered_24h` labeled "Batches delivered (24h)" OR compute sum via SQL helper in storage `delivery_stats` — `DeliveryStats` already fixed; frontend shows `delivered_24h` as "Batches delivered (24h)" OR `summary` includes `delivered_24h` and `failed_24h` and UI labels KPIs clearly ("Connected apps", "Active flows", "Batches delivered (24h)", "Needs attention"). Let's set `summary` keys: `{ "connected_apps": i64 (connections status='connected'), "active_flows": i64, "delivered_24h": stats.delivered_24h, "needs_attention": i64 (connections status='needs_attention') }` — clean and 100% real, no fake numbers!). Also pass `"sync_stats": stats_json(&stats)` (includes `failed_24h`, `queued`, `retrying`, `needs_action` delivery counts).
   - `roadmap`: `catalog::roadmap_items()`.
   - `env`: `open_engage_connectors::providers::oauth::env_status()`.
   - `filters`: `{"q":..., "category":..., "tab":..., "connection_id":..., "segment_id":...}` from query map.
   - `indicators_unavailable`: bool (existing name kept).
   - `session`: `session_json(&session)`.
   - Note `dashboard/integrations.rs` inline unit tests at bottom (`mod tests`) are owned by `t10` — update them to test the new built-in + third-party catalog builder (keep `catalog(&Indicators)` pure signature or adapt — `t10` owns file so `t10` updates tests so they pass when coordinator runs `cargo test` later — tell `t10` to write tests it is confident pass, without running cargo test).

2. `GET /integrations/setup` (and `/console/integrations/setup`) → Inertia `"Dashboard/ConnectorSetup"` props (`dashboard/connectors.rs` `connector_setup_index`):
   - Query: `provider` (string), `connection_id` (optional uuid), `flow_id` (optional uuid), `oauth_error` (optional string).
   - Validate `provider` against `CONNECTOR_PROVIDERS` (if empty and `connection_id` given, infer `provider` from that connection; if empty fallback `"meta"`).
   - `provider` manifest: find in `catalog::manifests()` matching `id == provider` (pass `"manifest": Value` or `Value::Null`).
   - `connection`: if `connection_id` given and found → `conn_json`, else `Value::Null` (`"connection"` single object or null — simpler for React!).
   - `flow`: if `flow_id` given and found (and belongs to `connection` if both given) → `flow_json(f, Some(&conn))` else `Value::Null`.
   - `connections`: `{ "data": [conn_json for THIS provider...] }` (other existing connections of same provider for switcher).
   - `segments`: `{"data": [{"segment_id": ..., "name": ..., "member_count": ...}]}` — load segments via existing `dashstore` / `open_engage_storage` segments list helper! Find how `dashboard/segments.rs` lists segments (`segments_index` uses a `dashstore::...` or `segments::...` fn — `t10` grep `pub async fn list_segment` in `crates/storage/src` and use existing helper with `limit: 200` or query via existing `dashstore` fn — NO new SQL in handler!). Also keep max 200 segments, include `member_count`.
   - `catalog`: `{ "data": all manifests }` (so user can switch provider in wizard via link `/integrations/setup?provider=...`).
   - `env`: `oauth::env_status()`.
   - `oauth_start_url`: `Some(format!("/v1/connectors/oauth/{provider}/start"))` when provider in meta/google_ads/tiktok else `Value::Null` (UI renders `<a href={oauth_start_url}>` plain anchor for full-page OAuth redirect — NOT Inertia `<Link>` because external redirect must be a browser navigation! Important: instruct `t11` to use `<a href>` or `window.location.assign`, never Inertia `Link`, for `/v1/connectors/oauth/*/start`!).
   - `oauth_error`: string or null.
   - `filters` or query passthrough not needed beyond these; include `session: session_json(&session)`.

3. `GET /integrations/sync-runs` (and `/console/integrations/sync-runs`) → Inertia `"Dashboard/ConnectorRuns"` props (`dashboard/connectors.rs` `connector_runs_index`):
   - `deliveries`: `{ "data": [delivery_list_json...], "next_cursor": ... }` (filters from query `flow_id`, `connection_id`, `provider`, `status`, default limit 50).
   - `summary`: `stats_json(&stats)` (keys `delivered_24h, failed_24h, queued, retrying, needs_action`).
   - `flows`: `{ "data": [flow_json...] }`
   - `connections`: `{ "data": [conn_json...] }`
   - `filters`: `{"flow_id", "connection_id", "provider", "status"}` strings or `null`.
   - `session`: `session_json(&session)`.

Auth on Inertia pages: exact `integrations_index` pattern (`gate(&request, svc).await` — `gate` and `svc_or_500` and `session_json` come from `super::*` in `dashboard/...`; on `Err(_)` return `Ok(inertia::render("Login", props! {}).with_status(401))`).

---

## 6. Frontend TypeScript & routes (`t11` exclusive)

### `apps/openengage/resources/js/lib/connectors.ts` (new — `t11` writes; pure types + pure filter/format helpers + unit tests in `connectors.test.ts` — write tests, do NOT run vitest)
Types matching JSON above (all snake_case fields identical):
```ts
export type ConnectorProviderId = 'meta' | 'google_ads' | 'google_analytics' | 'tiktok' | 'hubspot' | 'mailchimp' | 'slack';
export type FlowKind = 'audience_sync' | 'event_forward' | 'record_sync' | 'notification';
export interface ConnectorConnection {
    connection_id: string; provider: string; name: string; status: string; auth_type: string;
    public_config: Record<string, unknown>; has_credentials: boolean;
    last_tested_at: string | null; last_test_status: string | null; last_test_error: string | null;
    last_test_latency_ms: number | null; health_detail: string; active_flow_count: number;
    created_by: string | null; created_at: string; updated_at: string;
}
export interface ConnectorFlow {
    flow_id: string; connection_id: string; name: string; kind: FlowKind | string; status: string;
    segment_id: string | null; target: Record<string, unknown>;
    last_run_at: string | null; last_error: string | null; created_at: string; updated_at: string;
    provider: string; connection_name: string; tested_ok: boolean; test_status: 'tested' | 'untested' | string;
}
export interface ConnectorDelivery {
    delivery_id: string; flow_id: string; flow_name: string; flow_kind: string; provider: string;
    connection_id: string; connection_name: string; kind: string; op: string; status: string;
    attempts: number; max_attempts: number; due_at: string; last_status_code: number | null;
    last_error: string | null; provider_ref: string | null;
    item_count: number; success_count: number; failed_count: number;
    failure_summary: Array<{ reason?: string; count?: number; retriable?: boolean }> | unknown;
    replay_of: string | null; created_at: string; updated_at: string; delivered_at: string | null;
    // detail-only fields:
    subject_id?: string | null; dedupe_key?: string; payload?: Record<string, unknown>;
    request_preview?: Record<string, unknown>; response_preview?: Record<string, unknown>;
}
export interface SyncStats { delivered_24h: number; failed_24h: number; queued: number; retrying: number; needs_action: number; }
export interface ConnectorManifestField { key: string; label: string; secret?: boolean; required?: boolean; placeholder?: string; help?: string; }
export interface ConnectorCapability { kind: FlowKind; label: string; description: string; }
export interface ConnectorManifest {
    id: string; name: string; provider_label?: string; category: string; accent: string; short: string;
    capabilities: ConnectorCapability[]; supports_oauth: boolean; oauth_configured: boolean;
    auth_fields: ConnectorManifestField[]; config_fields: ConnectorManifestField[];
    data_exchanged: string[]; prerequisites: string[]; instructions: string[]; keywords: string;
}
```
Pure helpers (unit-tested in `lib/connectors.test.ts`): `filterManifests`, `filterConnections`, `flowKindLabel(kind)`, `providerBadgeColor(manifest)` / `defaultManifest(providerId, manifests)`, `targetSummary(flow)` (1-line summary per kind), `deliveryStatusLabel(status)` (`partial`→`Partial`, `dead`→`Needs action`, etc.), `formatFailureSummary(failureSummary)` (parses array safely). Write clean unit tests for these pure helpers.

### `apps/openengage/resources/js/lib/integrations.ts` (`t11` owns — keep existing exports compatible)
Keep `IntegrationStatus`, `IntegrationEntry`, `IntegrationFilters`, `EMPTY_INTEGRATION_FILTERS`, `integrationCategories`, `filterIntegrations`, `isFiltered` working — add optional fields to `IntegrationEntry` (`connector_provider?: string; connected_count?: number; capabilities_summary?: string[]; ui_status?: string; capabilities?: string[]`) without breaking `integrations.test.ts` (update `integrations.test.ts` only if needed and keep tests meaningful — coordinator runs them later).

### React pages (`t11` — MUST use `DashboardLayout`, dark shell via layout, theme tokens `bg-card`, `bg-surface`? In app CSS check tokens — `Integrations.tsx` uses `bg-card`, `bg-primary-tint`, `text-on-primary-tint`, `text-muted-foreground`, `border-border`, `bg-warning-tint`, `text-on-warning-tint`. Check `bg-surface` exists in tailwind theme — `Integrations.tsx` uses `bg-primary-tint`; use `bg-muted/40` or `bg-card` and existing `ui/*` classes to be safe! NEVER hardcode `#ffffff`/`bg-white` or custom logo/sidebar!):
- Existing shadcn UI components available (`components/ui/*`): `alert`, `alert-dialog`, `badge`, `button`, `card`, `checkbox`, `dialog`, `empty`, `field`, `input`, `label`, `native-select` (`NativeSelect`? Check export name in `native-select.tsx` — `t11` reads file export before importing; `Select` from `select.tsx` also available — `Destinations.tsx` uses `import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select'` — prefer that exact known-good `Select` import or native `<select>` with className `h-9 rounded-md border border-input bg-background px-3 text-sm` to avoid component API mismatch! Native `<select>` styled with theme classes is 100% reliable and avoids Select portal quirks — use `Select` only where `Destinations.tsx` pattern copied verbatim), `separator`, `sheet` (`Sheet`, `SheetContent`, `SheetHeader`, `SheetTitle`, `SheetDescription` — `t11` read `sheet.tsx` exports first), `table` (`Table, TableBody, TableCell, TableHead, TableHeader, TableRow` as in `Destinations.tsx`), `tabs` (or simple button tab bar like `Destinations`/Stitch — simple controlled tab buttons are cleanest and fully accessible with `role="tablist"`/`aria-selected`), `textarea`. Shared components from `../../components/shared`: `EmptyState, ErrorState, PageHeader, StatusBadge, JsonView, CopyButton, Ts` (verify `JsonView` & `CopyButton` & `Ts` exported by reading `components/shared` barrel — `Destinations.tsx` imports all three from `../../components/shared` so they exist!). `ConfirmDialog` from `../../components/confirm-dialog` — `ConfirmDialog` props: read `components/confirm-dialog.tsx` — earlier note says `error` prop expects `string | null`, and check other required props (`open`, `onOpenChange` or `open`/`title`/`description`/`confirmLabel`/`onConfirm` — `t11` reads `Destinations.tsx` usage around ConfirmDialog and copies exact props! Do not invent props).
- `usePermissions()` from `../../lib/session` gives `{ role, canManage, csrf, ... }` (pass `csrf` to `apiGet`? CSRF only needed on mutations: `apiPost(url, body, { csrf, quiet: true })`, `apiPatch(url, body, { csrf, quiet: true })`, `apiDelete(url, { csrf, quiet: true })`, `apiGet(url, { quiet: true })` — after mutations `router.reload({ only: [...] })` from `@inertiajs/react` to refresh Inertia props OR update local state from response. Using `router.reload` keeps props fresh & consistent).
- Pages & links:
  1. `Integrations.tsx` (`/integrations`):
     - Header `Integration Marketplace` + subtitle, actions: `Sync runs` (`<Link href="/integrations/sync-runs">` outline Button), `Delivery Logs` (`/delivery-logs` outline Button, keeps existing link).
     - KPI cards from `summary` (`Connected apps`, `Active flows`, `Delivered batches (24h)`, `Needs attention` — never fabricate numbers).
     - Tabs: `Discover` (default), `Connected apps` (badge count `connections.data.length`), `Flows` (badge count `flows.data.length`), plus `Sync runs` link tab (`Link` to `/integrations/sync-runs`). Read initial `tab` from `filters?.tab` or `window.location.search` (`?tab=flows`) and sync via `router.get` or local state initialized from query (`filters.tab`).
     - Discover: search input + category buttons (`All` + derived categories — `filterIntegrations` exact category filter works on `entry.category`), third-party cards & built-in cards grid (3 cols xl, 2 md, 1 mobile). Third-party cards show provider monogram colored badge (use inline `style={{ backgroundColor: accent + '1f', color: accent, borderColor: accent + '44' }}` — tasteful and works on dark shell), name, status badge (`Connected` / `Not connected` / `Needs attention` from `ui_status` / `connected_count`), short `purpose`, capability chips (`capabilities_summary` first 2), and footer action: if `canManage` → primary `Connect` (`<Link href={"/integrations/setup?provider=" + entry.connector_provider}>`) when `connected_count == 0`, or `Manage` button (opens connection `Sheet` drawer for that provider's connections) + secondary `New flow` (`/integrations/setup?provider=...&connection_id=...`). Built-in cards keep existing `<details>Setup details</details>` expandable pattern and `Link href={entry.action_href}` (`Destinations`, `Open API Keys`, etc.). Show `requires_scope` permission note like current `Integrations.tsx` (`scopeSatisfied` helper preserved!). Also render small capabilities summary / data exchanged inside card details so rich manifest details (prerequisites, instructions) are visible via expandable `Setup details` or on click of `Details` — keep existing `<details>` for built-ins and add clean info block for third-party cards too so users see prerequisites (e.g. TikTok 1,000 rule, Google developer token requirement).
     - Roadmap strip at bottom from `roadmap` prop (`Coming soon` pills, non-interactive, honest).
     - Connected apps tab: table (`Table` components) of `connections.data`: Name (`provider` label + name), account summary (safe summary from `public_config` non-secret values — e.g. `ad_account_id`, `customer_id`, `advertiser_id`, `measurement_id` — build small pure `publicAccountSummary(conn)` helper in `lib/connectors.ts`), status `StatusBadge` or custom pill (`connected` green/success tint, `needs_attention` warning tint, `paused` muted), `active_flow_count`, last test status + `last_tested_at` (`Ts` component), action buttons (`canManage` gated): `Test` (`POST /v1/connectors/connections/{id}/test` → show inline/toast result + `router.reload`), `Flows` (switches to Flows tab filtered to connection or opens detail Sheet), `Reconnect / Rotate` (opens credentials Sheet dialog — form fields from manifest `auth_fields` + `config_fields` — empty secret inputs with placeholder `"Leave blank to keep current"` — on save send ONLY non-empty credential keys merged? Backend `PATCH` replaces credentials object if `credentials` passed — so client MUST fetch existing? It CANNOT fetch plaintext secrets (by design!). Fix UX cleanly: `PATCH` credentials semantics — make `patch_connection` merge credentials when partial? Better: in `t08` `patch_connection`, when `patch.credentials` provided, merge over existing decrypted credentials JSON (`let mut merged = decrypt_credentials_json(...).unwrap_or(json!({})); for (k,v) in new_creds { merged[k] = v; }` then encrypt merged and store — so rotating only `access_token` keeps `refresh_token` intact AND wizard rotate dialog sends ONLY filled fields! `validate_credentials_for` on patch should validate provided fields individually, NOT require all required keys (since merge fills them) — specify in `t08` spec: on patch with `credentials`, validate it's an object of string values, merge onto decrypted existing creds, THEN `validate_credentials_for(provider, &merged)` on merged, then encrypt & store. That's clean, secure, and solves rotation UX!). Also `Disconnect` (`ConfirmDialog`, calls `DELETE /v1/connectors/connections/{id}?force=true` only after user confirms in `ConfirmDialog` with clear text that flows will be removed).
     - Flows tab: filter by `segment_id` (from query `filters.segment_id`) and connection; table of `flows.data`: Name, Flow kind label + capability, Source (`segment` name or `All matching events` — show `segment_id` short or map from props if segments not passed — pass `segment_name`? Flow JSON has `segment_id`; frontend shows short UUID or links — better: `flows` table columns: `Flow`, `Connection / Provider`, `Type` (`kind`), `Mode` (`op` from kind / target), `Test` (`tested`/`untested`), `Status` (`active`/`paused`/`error`), `Last run`, `Actions`: `Test`, `Activate` (enabled only when `tested_ok && connection status connected`, else tooltip/helper `"Run test first"` — call `PATCH {status:'active'}`, on 409 `flow_test_required` show inline alert `"Run flow test first"`), `Pause` (`PATCH {status:'paused'}`), `Sync now` (`POST /v1/connectors/flows/{id}/sync` for `audience_sync`/`record_sync` with `segment_id`, shows toast `Sync queued` and link to Sync runs), `Edit` (opens `/integrations/setup?provider={provider}&connection_id={connection_id}&flow_id={flow_id}` — wizard supports editing existing `flow_id` by pre-filling Step 2/3 from `flow` prop and skipping creation on Step 1 when `connection_id` given!). `New flow` button in Flows header → opens provider picker mini-dialog or links to `/integrations/setup?provider=meta` (or if only a few connections, select provider via dropdown).
     - Connection `Sheet` drawer (Manage): shows connection summary, test status, connection flows list with same row actions, `Add flow` button linking to setup wizard with `connection_id` prefilled, `Test connection` & `Rotate credentials` & `Disconnect` buttons.
  2. `ConnectorSetup.tsx` (`/integrations/setup`) — 4-step wizard matching Stitch `Connector Setup — Connect Meta (Wizard)`:
     - Top header: back link to `/integrations` (`Link`), title `Connect {manifest.name}` (or `Edit flow` when `initial_flow` set), 4-step stepper (`Connect`, `Target`, `Map & test`, `Review`) styled with existing `bg-primary-tint text-on-primary-tint` active class pattern.
     - OAuth error banner if `oauth_error` query prop present (shows inline `ProblemAlert` or alert box with `oauth_error` text — never secret).
     - Step 1 (`Connect`):
       - If OAuth supported for provider (`manifest.supports_oauth`): card with `Connect with {manifest.name}` button — render `<a href={oauth_start_url}>` styled as primary Button (plain `<a>` so browser follows 302 to Meta/Google/TikTok!). Show whether OAuth app env is configured (`manifest.oauth_configured` true → "Uses server OAuth app", false → "OAuth app credentials not set on server — use manual credentials below or ask operator to set env vars"; disable/hide OAuth link when `oauth_configured` false to avoid dead-end 422).
       - Divider `Or enter credentials manually`.
       - Existing connections of this provider list (radio/select to reuse a connected account — selecting sets `connection` state and `Continue` jumps straight to Step 2 with `connection_id` without creating duplicate connection).
       - Manual form: fields from `manifest.config_fields` (text inputs into `publicConfig` state) and `manifest.auth_fields` (password inputs when `field.secret`, text otherwise into `credentials` state). Client-side check required fields filled (`field.required !== false`). Submit calls `POST /v1/connectors/connections` with `{ provider, name: formName || defaultName, auth_type: 'token'/'api_key', credentials, public_config: publicConfig }` → on success store `connection` state (`setConnection(res.data)`) and advance to Step 2! On error show inline detail (`res.error?.detail`) — `apiPost(..., { csrf, quiet: true })`.
       - If editing existing (`initial_connection` prop present) initialize `connection` state from it and allow starting on Step 2 (or Step 1 with connection preselected — start on Step 2 when `initial_connection` non-null, Step 1 otherwise!).
     - Step 2 (`Target`):
       - Capability selector from `manifest.capabilities` (buttons/cards — for `meta`/`tiktok` two options: Audience sync vs Event forwarding). Switching capability resets kind-specific target fields sensibly.
       - For `audience_sync` or `record_sync` (segment-bound): `Segment` selector (`<select>` over `segments.data` showing `name` + `member_count`) initialized to `initial_flow?.segment_id` or query `segment_id`. Also `New segment` link (`/segments/new`) in new tab/link if desired (plain Link).
       - Target inputs per provider+kind (explicit, clean form fields writing into `target` object state — NO raw JSON-only editing as primary UI, though an optional "Advanced JSON" `<details>` with `<textarea>` can mirror `target` for power users):
         - Meta `audience_sync`: `Audience ID` (`target.audience_id`, placeholder `"aud_238512990441 or numeric ID — leave blank to create"`), `New audience name` (`target.audience_name`, placeholder `"OE: High-value cart abandoners"`), `Ad account ID override` (`target.ad_account_id` optional — note if connection `public_config.ad_account_id` blank, REQUIRE `target.ad_account_id` or connection `public_config.ad_account_id` input inline here and offer to save to connection via `PATCH` when clicked — simplest: if connection `public_config.ad_account_id` missing, show `Ad account ID` input that writes into BOTH `target.ad_account_id` and saves to connection `public_config` on test/save so Meta audience creation works!). Let's keep simple: show `Ad account ID` field in Step 2 for Meta audience flow writing to `target.ad_account_id` AND `t02` `meta.rs` resolves `ad_account_id` as `target.ad_account_id` fallback `conn_config.ad_account_id` — engine passes both `target` and `conn_config` so adapter reads `target` first, fallback `conn_config`! No extra PATCH needed — clean!
         - Meta `event_forward`: `Pixel ID` (`target.pixel_id` fallback placeholder from connection `public_config.pixel_id`), `Action source` `<select>` (`website`, `app`, `system_generated`), `Graph API version` (`target.graph_api_version` default `"v25.0"`), `Test event code` (`target.test_event_code` optional, helper text explains Meta Test Events console + enables optional `Send test event` button in Step 3).
         - Google Ads `audience_sync`: `User list resource name` (`target.user_list_resource_name` placeholder `customers/1234567890/userLists/987654` — leave blank to create), `New list name` (`target.user_list_name`), `Membership life span (days)` (`target.membership_life_span` number 0..540 default 30), consent `GRANTED` checkbox (`target.ad_user_data_consent` = `"GRANTED"` when checked, default checked with legal consent label "I confirm users in this segment have consented to ad user data use"), Customer ID display/edit (`target.customer_id` or connection `customer_id` — show input for `customer_id` if missing on connection writing to `target.customer_id` — `t03` resolves `customer_id` = `target.customer_id` || `conn_config.customer_id` — document in CONTRACTS & t03 spec!).
         - TikTok `audience_sync`: `Audience ID` (`target.audience_id` optional — leave blank to create), `New audience name` (`target.audience_name`), `Calculate type` `<select>` (`EMAIL_SHA256`, `PHONE_SHA256` — writes `target.calculate_type`), info alert `"TikTok requires at least 1,000 matched users in an audience after updates. Audiences can take time to populate."`, Advertiser ID override input `target.advertiser_id` (fallback `conn_config.advertiser_id` in `t04`).
         - TikTok `event_forward`: `Pixel code` (`target.pixel_code` fallback `conn_config.pixel_code`).
         - GA4 `event_forward`: `Measurement ID` (`target.measurement_id` fallback `conn_config.measurement_id`, placeholder `G-XXXXXXXXXX`).
         - HubSpot `record_sync`: `ID property` (`target.id_property` default `"email"`), field mappings editor rows (`from` attribute key e.g. `first_name` → `to` HubSpot property e.g. `firstname` — array UI converting to `target.field_mappings` object `{ [from]: to }`), `default_properties` optional rows (static string values `target.default_properties`).
         - Mailchimp `audience_sync`: `List / Audience ID` (`target.list_id` required), `Status on add` `<select>` (`subscribed`, `pending`) → `target.status_on_add`, checkbox `Unsubscribe on segment exit` (`target.unsubscribe_on_remove` default true), merge fields rows `attribute key → Mailchimp tag` → `target.merge_fields` object `{ "<attr>": "<tag>" }` (**`target.merge_fields` = `{ "<profile attribute key>": "<Mailchimp merge tag>" }`** e.g. `{"first_name": "FNAME"}` — `source → destination` everywhere, adapter inverts to Mailchimp API `merge_fields`).
         - Slack `notification`: `Channel` (`target.channel` e.g. `C0123456789` or `#growth-alerts`), `Message template` `<textarea>` (`target.text_template` default `"New high-value user {{user_id}} entered segment {{segment_id}}"`), `Segment` optional selector (or "Trigger on events instead" mode when `segment_id` null using `target.event_types` checkboxes from 9 lifecycle event types!).
       - `Save & continue` on Step 2:
         - Build `{ connection_id: connection.connection_id, name: flowName || autoFlowName, kind, segment_id: needsSegment ? segmentId : null, target }`.
         - If `flowId` state already exists (or `initial_flow` given) → `PATCH /v1/connectors/flows/{flowId}` body `{ name, segment_id, target }` (server pauses & clears test if target changed — reflect returned `flow.tested_ok` in state!) else `POST /v1/connectors/flows` → store returned `flow_id` and updated flow object. Advance to Step 3 on success. Show inline error on failure.
     - Step 3 (`Map & test`):
       - For `audience_sync` / `event_forward`: identifier priority order editor (chips/buttons for `Email (SHA-256)`, `Phone (SHA-256)`, `External ID (SHA-256)` — toggle include and reorder Up/Down buttons — writes `target.identifier_priority` array like `["email","phone"]`). For TikTok audience sync note single `calculate_type` governs file hashing (already chosen in Step 2 — show hint).
       - Checkboxes for audience sync: `Remove users on segment exit` (`target.remove_on_exit` default true), `Remove on erasure` (`target.remove_on_erasure` default true). Note: changing these updates `target` — mark dirty state so `Test` saves latest target via `PATCH` before testing (Step 3 `Test` handler ALWAYS calls `PATCH /v1/connectors/flows/{id}` with current `target` first if dirty, then `POST .../test` — guarantees `tested_config_sha256` matches what user sees! This avoids the classic "edited field then clicked Test on old server state" bug — build `saveDraftTarget()` helper inside page used before Test and before Activate!).
       - For `event_forward`: event mapping table (`Our event name` → `Provider event name` rows, add/remove row buttons → builds `target.event_mappings` object and `target.event_names` array of all source keys — set BOTH `event_mappings` and `event_names` = `Object.keys(event_mappings)` so matching is exact!). Param mapping rows (`property key` → `custom_data`/`params` key → `target.param_mapping` object).
       - `Run test` primary/outline button (`canManage` required): calls `saveDraftTarget()` then `POST /v1/connectors/flows/{flow_id}/test` `{}` (`quiet: true`). Shows result card inline: green/success tint `Test passed` with `detail` + `latency_ms` ms when `res.data.ok` true, else warning/destructive tint `Test failed` with `detail` + `error_kind` (never throws unhandled). Update `flow` state from `res.data.flow` (so `tested_ok` updates immediately). When `tested_ok` becomes true, show `Continue to review` button enabled.
       - Optional explicit send-test button when safe & configured: Meta `event_forward` with `test_event_code` non-empty → secondary button `Send test event to Meta Test Events` calls `POST .../test` `{ send_test_event: true }`; Slack `notification` → secondary button `Send test message to Slack` calls `{ send_test_event: true }`. Confirm or clear label so user knows it sends one test message/event.
       - Sample payload preview card (static illustrative example per provider — hashed SHA-256 strings abbreviated, labeled `"Illustrative preview — real identifiers are hashed from the encrypted vault at send time; tokens never appear in previews"` — never show user-entered secrets in preview!).
     - Step 4 (`Review`):
       - Summary card: connection name & provider, flow name & kind, segment name & member count (if bound), target summary (audience ID / list name / pixel / channel), sync mode (`remove_on_exit`, initial backfill option checkbox `Queue initial sync of current segment members after activation` default `true` for `audience_sync`/`record_sync` with `segment_id`), final state toggle (`Create active` vs `Save paused` — radio or checkbox `Activate immediately` default `true` if `flow.tested_ok` else `false`).
       - `Activate flow` primary button (`canManage`): if not `flow.tested_ok` and user checked activate → try `POST .../test` first automatically OR prompt user to run test in Step 3 (auto-run test once on Activate click if `!flow.tested_ok` is great UX — one click from Review does test-then-activate if needed!). Then `PATCH /v1/connectors/flows/{flow_id}` `{ status: "active" }` (`{ status: "paused" }` if Save paused). On 409 show inline error with button to go back to Step 3 and test. After active: if backfill checkbox checked and flow has `segment_id` and kind in `audience_sync`/`record_sync` → `POST /v1/connectors/flows/{flow_id}/sync` `{}`. Show success panel with `View sync runs` (`Link href="/integrations/sync-runs"`) and `Back to Marketplace` (`Link href="/integrations"`) buttons.
     - Mobile/responsive: `grid-cols-1 lg:grid-cols-3` layout (main `lg:col-span-2`, right test/review sidebar `lg:col-span-1` on Step 3 or full-width cards on mobile — use responsive classes `grid grid-cols-1 lg:grid-cols-3 gap-4`, buttons full-width on mobile `w-full sm:w-auto`, footer buttons stack on narrow screens `flex flex-col-reverse sm:flex-row`).
  3. `ConnectorRuns.tsx` (`/integrations/sync-runs`) — matching Stitch `Sync Runs & Delivery Inspector`:
     - Header `Sync Runs & Delivery Inspector` + actions: `Replay retriable` button (`POST /v1/connectors/deliveries/replay-batch` `{}` with `ConfirmDialog` showing count `summary.retrying` → on success `router.reload`), `Refresh` button (`router.reload({ only: ['deliveries', 'summary'] })`), back link to Marketplace.
     - KPI cards from `summary`: `Delivered (24h)` (`summary.delivered_24h` + % = `delivered_24h / max(1, delivered_24h + failed_24h)` formatted), `Queued / in flight` (`summary.queued`), `Retrying` (`summary.retrying`), `Needs action` (`summary.needs_action` — `text-destructive` when >0). All real from props!
     - Filters: provider `<select>` (`All providers` + 7 providers), status `<select>` (`All statuses` + statuses), flow `<select>` (from `flows.data` — `All flows` + flow names, preselected from `filters.flow_id`), Apply via local state + button calling `router.get('/integrations/sync-runs', params, { preserveState: true, replace: true })` or `window.location.assign` — use `router.get` from `@inertiajs/react` (preserveState true) — simple & native Inertia!
     - Main layout: `grid grid-cols-1 xl:grid-cols-5 gap-4` — batches table `xl:col-span-3` (`Table`: Flow / Provider, Type (`kind` + `op`), Items (`item_count` + success/failed if >0), Status badge with label from `deliveryStatusLabel` (`delivered`→`Delivered` success tint, `partial`→`Partial` warning tint, `dead`→`Needs action` destructive tint, `failed`→`Retrying` warning tint, `pending`/`processing`→`Queued`/`Processing` primary tint, `cancelled`→`Cancelled` muted), Provider ref (`provider_ref` mono short or `—`), clickable row selects delivery and opens detail in right panel (`xl:col-span-2`) or `Sheet` drawer on mobile — simplest: right panel visible on desktop when selected and `Sheet` on mobile? Even simpler & consistent: right panel always rendered in column (`xl:col-span-2`) on desktop and below table on mobile — clicking a row loads detail via `apiGet('/v1/connectors/deliveries/' + id, { quiet: true })` (or uses cached detail state) and shows in Inspector panel (placeholder state when nothing selected: `"Select a batch to inspect its redacted request and response."` — preselect first row on mount or on data change if none selected for instant Stitch-like appearance!).
     - Inspector panel: status pill, `Attempts {attempts}/{max_attempts}`, `HTTP {last_status_code ?? '—'}`, provider ref, `request_preview` in `<pre className="...overflow-x-auto text-xs">` (`JSON.stringify(preview, null, 2)`) or `JsonView`, `response_preview` collapsible `<details>` with `JsonView`, failures grouped list from `failure_summary` (`reason`, `count`, `retriable` label `retriable` vs `skip`), `last_error` alert if present, `Replay batch` button (`canManage`, allowed on `failed`/`dead`/`cancelled`/`partial` — `POST /v1/connectors/deliveries/{id}/replay` → on success toast + `router.reload`, on error inline detail). Next page button when `deliveries.next_cursor` present (`Load more` appending or `Next` calling `router.get` with `cursor` query — simple `Load older` button appending to local state list — track `items` state synced with `deliveries.data` via `useEffect`).
     - `Destinations` and `Delivery Logs` existing pages remain untouched and linked.

### `navigation.ts` (`t11` owns `lib/navigation.ts` and `lib/navigation.test.ts` — only if needed)
Add a secondary nav item for Sync Runs? `NAV_ITEMS` already includes `Integrations` (`/integrations`) in primary sidebar — no change needed to `navigation.ts` unless adding a `secondary: true` quick link (e.g. `{ label: 'Connector sync runs', href: '/integrations/sync-runs', secondary: true, ... }` — adding `secondary: true` item puts it in command search without cluttering sidebar — nice and safe; `t11` updates `navigation.test.ts` only if test asserts exact item count — check test first and update count/expectations carefully). `t11` runs NO vitest.

---

## 7. Manifest `target` reference (single source of truth — flows validation, adapters, engine and UI all use these exact `target` keys)

- Common audience/identifier keys:
  - `identifier_priority`: `string[]` (subset of `["email","phone","external_id"]`, default `["email","phone"]`).
  - `remove_on_exit`: `bool` (default `true`).
  - `remove_on_erasure`: `bool` (default `true`).
- `meta` `audience_sync`: `audience_id` (string), `audience_name` (string, when creating), `ad_account_id` (string — adapter resolves `target.ad_account_id` || `conn_config.ad_account_id`, normalizes bare digits by prefixing `act_`), `graph_api_version` (string — `target.graph_api_version` || `conn_config.graph_api_version` || `"v25.0"`). Replace mode: `target.sync_mode == "replace"` → `AudienceOp::Replace` (engine sets `op='replace'` — `meta.rs` maps `AudienceOp::Replace` to `POST /{audience_id}/usersreplace` with session + payload; `audience_id` must be set for `Replace` else adapter auto-creates or returns Config error).
- `meta` `event_forward`: `pixel_id` (`target.pixel_id` || `conn_config.pixel_id`), `graph_api_version`, `action_source` (default `"website"`), `test_event_code` (string optional — include `"test_event_code": ...` top-level in CAPI body ONLY when non-empty), `event_names`, `event_mappings`, `param_mapping` (`{ "<our_prop_key>": "<custom_data_key>" }`), `identifier_priority` (`em` ← hashed email, `ph` ← hashed phone, `external_id` ← hashed external_id — note CAPI `user_data.em` etc. values can be string or array of strings — Meta docs show array of strings for `em`/`ph` — use arrays `["hash"]` to match doc examples!). `user_data` keys: `em`, `ph`, `external_id`, plus pass-through `fbc`/`fbp`/`client_ip_address`/`client_user_agent` from `EventItem.properties` (`fbc`, `fbp`, `ip_address`, `user_agent`) or `EventItem.extra` (`fbc`, `fbp`, `ip_address`, `user_agent`, `event_source_url`) — `t02` checks `properties` and `extra` for `fbc`, `fbp`, `ip_address`, `user_agent`, `event_source_url` (engine also copies `properties.fbc`/`fbp` into `extra`? Adapters read both `event.extra` and `event.properties` — simple helper `ev_str(ev, "fbc")` checks `extra` then `properties`!).
- `google_ads` `audience_sync`: `user_list_resource_name` (string e.g. `customers/1234567890/userLists/456`), `user_list_name` (string for create), `customer_id` (`target.customer_id` || `conn_config.customer_id` — strip `-` and spaces to digits), `login_customer_id` (`conn_config.login_customer_id` — digits only header when non-empty), `membership_life_span` (int 0..540 default 30), `ad_user_data_consent` (`"GRANTED"` default, allow `"DENIED"`/`"UNSPECIFIED"`), `ad_personalization_consent` (default `"GRANTED"`), `developer_token` resolution in adapter: `batch.credentials["developer_token"]` → `batch.conn_config["developer_token"]`? (developer_token not in `public_config` since contains `token`!) → env `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN` — exact order: `credentials.developer_token` (string non-empty) → env `OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN`. Same in `oauth`? OAuth token endpoint doesn't need developer token, only Google Ads API calls need it!). When `target.user_list_resource_name` empty → adapter calls `POST {base}/customers/{cid}/userLists:mutate` with `{"operations":[{"create":{"name": <target.user_list_name or default "Open-Engage segment">, "membershipLifeSpan": <int>, "crmBasedUserList":{"uploadKeyType":"CONTACT_INFO"}}}], "partialFailure": false}` — note `userLists:mutate` supports `partialFailure` field name (`partial_failure` in proto `MutateUserListsRequest` → JSON `partialFailure`) — set `partialFailure: false` or omit (omit `partialFailure` on `userLists:mutate` — only `addOperations` has `enablePartialFailure`!). Parse `results[0].resourceName` → return in `BatchOutcome.target_updates = json!({"user_list_resource_name": rn})` and also use `rn` for job creation in same call! That way first `send_audience` creates list AND uploads users in one go, saving resource name for subsequent calls.
- `tiktok` `audience_sync`: `audience_id` (`custom_audience_id`), `audience_name`, `advertiser_id` (`target.advertiser_id` || `conn_config.advertiser_id`), `calculate_type` (`target.calculate_type` if in `["EMAIL_SHA256","PHONE_SHA256"]` else `"PHONE_SHA256"` if `identifier_priority[0]=="phone"` else `"EMAIL_SHA256"`). Flow per `send_audience`:
  1. Choose hash per user from `calculate_type`: for `EMAIL_SHA256` use `normalize_email(user.email)` (skip user if no email — count skipped with reason `missing_identifier`), hash via `sha256_hex` (lowercase hex — sha256 hex of normalized email is lowercase hex; TikTok expects lowercase SHA-256 hex strings — ensure `sha256_hex` returns lowercase!). For `PHONE_SHA256` use `normalize_phone_digits(user.phone)` → `sha256_hex`. Collect unique hashes (dedupe set within file!).
  2. File content = hashes joined by `\n` + trailing `\n`; `file_name` = `format!("oe_{}_{}.txt", audience_or_flow_short, batch.batch_seq)`; `file_signature` = `md5_hex(file_bytes)`; `multipart_file_body` text fields `[("advertiser_id", adv_id), ("calculate_type", calc_type), ("file_name", &file_name), ("file_signature", &sig)]`, file field `"file"`, file name `&file_name` — POST to `{base}/v1.3/dmp/custom_audience/file/upload/` with header `Access-Token` and returned multipart Content-Type header. Parse `data.file_path` (string — also accept `data.filePath` fallback just in case, and `data` array? Primary `data.file_path` per docs).
  3. If `target.audience_id` empty → `POST {base}/v1.3/dmp/custom_audience/create/` JSON `{"advertiser_id": adv_id, "custom_audience_name": name (≤128 chars, default "OE Audience"), "calculate_type": calc_type, "file_paths": [file_path], "audience_sub_type": "NORMAL"? — omit optional fields unless needed! Only `advertiser_id`, `custom_audience_name`, `calculate_type`, `file_paths` — minimal required fields per `CustomAudienceCreateBody` (`audienceSubType` optional, `retentionInDays` optional — omit!).}` → parse `data.audience_id` (string or number → string), set `target_updates = {"audience_id": id}`.
     If `target.audience_id` non-empty → `POST {base}/v1.3/dmp/custom_audience/update/` JSON `{"advertiser_id": adv_id, "custom_audience_id": aud_id, "file_paths": [file_path], "action": action_str}` where `action_str` = `"APPEND"` for `AudienceOp::Add`, `"REMOVE"` for `AudienceOp::Remove`, `"REPLACE"` for `AudienceOp::Replace`.
  - **Empty file edge case**: if zero hashes after filtering (e.g. none of the users had email) → DO NOT upload empty file to TikTok (TikTok rejects empty files): return `Ok(BatchOutcome { status_code: 200, provider_ref: None, item_count: users.len(), success_count: 0, failed_count: 0, failure_summary: json!([{"reason":"no_matching_identifier","count": users.len(), "retriable": false}]), ... })` — treat as `partial` or `delivered`? `success_count=0, failed_count=0` with `item_count > 0` would make engine compute status — engine rule earlier used `failed_count <= 0` → `delivered` — let's refine engine status rule: `status = if outcome.failed_count == 0 { "delivered" } else if outcome.success_count > 0 { "partial" } else { ... }` and adapter sets `failed_count` = `skipped_count` for non-uploaded items OR `success_count` = uploaded count, `failed_count` = `total - uploaded` when skips due to missing identifier? Setting `failed_count` to `skipped` would trigger retry logic! Add rule to engine: when `outcome.failure_summary` array is non-empty and EVERY entry has `"retriable": false` and status code 2xx and adapter returned `Ok(outcome)` → treat as terminal `"partial"` if `success_count > 0` OR `"delivered"` if `success_count == 0` with `skipped` reason? Cleanest universal contract: **adapters return `Err(ProviderError)` ONLY for whole-batch/request failures; per-item skips/failures come back in `Ok(BatchOutcome)` with `success_count` = accepted items and `failure_summary` `[{reason, count, retriable}]` — and `failed_count` = sum of counts in `failure_summary`. Engine decides status for `Ok(outcome)`:**
    - `outcome.failed_count == 0` → `"delivered"`
    - `outcome.success_count > 0` → `"partial"` (never auto-retried; user can replay retriables via Replay)
    - `outcome.success_count == 0 && outcome.failed_count > 0` → check `failure_summary` for any `"retriable": true` AND `d.attempts < d.max_attempts` → retry path; else `"dead"` — EXCEPT if failure reason is `"missing_identifier"` or `"no_matching_identifier"` (permanent data absence, retrying pointless — never mark `"retriable": true` on `missing_identifier`, mark `"retriable": false` → becomes `"dead"` with clear reason `"missing_identifier"` which is honest and visible!). Perfect — clean rules!
  - TikTok response error handling on EVERY call: HTTP non-2xx → `classify_http_error`; HTTP 2xx parse JSON `code` (i64/u64): if `code != 0` → build `ProviderError`:
    - `code` in `[40103, 40105, 40106, 40107, 40108]` or message contains `"access token"` and (`"invalid"` or `"expired"` or `"error"` case-insensitive) → `Permanent { auth_invalid: true, reason: "auth_invalid", status: Some(200), message }`.
    - `code` in `[40100, 40002]` or `code == 100`? (rate limit codes: `40100` documented rate limit in our plan) → `Retryable { status: Some(200), retry_after_secs: None, message }`.
    - message contains `"1,000"` or `"1000"` and message contains `"size"`/audience → `Permanent { auth_invalid: false, reason: "audience_min_size", message }` (non-retriable).
    - other `code != 0` → `Permanent { auth_invalid: false, reason: "provider_error", status: Some(200), message: format!("tiktok code {code}: {msg}") }` (for audience update business errors — permanent on current data; note temporary processing errors could be 5xx HTTP which `classify_http_error` already handles as Retryable).
- `tiktok` `event_forward` (`POST {base}/v1.3/pixel/track/`): for each `ev` in `batch.events` (chunk size 20 enforced by engine `batch_size`): body `PixelTrackBody` JSON object:
  - `"pixel_code"`: `target.pixel_code` || `conn_config.pixel_code` (string, required — missing → `Err(Config("pixel_code required"))`).
  - `"event"`: `ev.event_name` (already mapped).
  - `"event_id"`: `ev.event_id`.
  - `"timestamp"`: `ev.occurred_at.to_rfc3339()` (ISO 8601 string per `PixelTrackBody.md`!).
  - `"context"`: `{ "user": { "email": sha256_hex(normalize_email(email)) (if email), "phone_number": sha256_hex(normalize_phone_digits(phone)) (if phone), "external_id": sha256_hex(external_id trim) (if external_id), "ttp": ttp (if present in properties/extra — NOT hashed, cookie ID verbatim) } }` (omit `user` if empty), plus `"ip"` / `"user_agent"` if present in `extra`/`properties` (`context.ip` / `context.user_agent`? SDK `PixelContext` — keep only documented `user` object + `ip`/`user_agent` inside context only if known — safe: only include `context.user` since verified in `PixelContextUser` docs!).
  - `"properties"`: object from `param_mapping` (map `properties[from]` → `to` key) PLUS default pass-through of `value` and `currency` if present in `ev.properties` and no `param_mapping` override — omit PII keys! Never include `email`/`phone` inside `properties` (put only in `context.user` hashed).
  - POST one JSON per `ev` with header `Access-Token` and `Content-Type: application/json`. Aggregate results across `batch.events` into one `BatchOutcome`: sum `success_count` (each 200 `code==0`), collect failures grouped by reason into `failure_summary` array (`{reason, count, retriable}`), `item_count` = `events.len()`, `status_code` = last HTTP status, `response_preview` = capture of last response, `request_preview` = `{"endpoint": safe_url, "event_count": n, "sample": first mapped body with hashed user}` — aggregate per-item `Err` results: if an individual event gets `Retryable` and others succeeded, record in `failure_summary` `{reason: e.safe_message() or "retryable_error", count, retriable: true}` rather than failing the whole batch (unless ALL failed with auth_invalid → return `Err(auth_invalid error)` so connection gets marked `needs_attention`!). If ALL events fail with same `Retryable` error and `success_count == 0` → return `Err(Retryable)` so normal backoff applies cleanly. This aggregate helper pattern is clean — use same approach for `mailchimp.rs` (per-user `PUT` calls).

All field mappings (`param_mapping`) direction: **`param_mapping` = `{ "<source property key in Open-Engage>": "<destination key>" }`** e.g. `{"order_total": "value"}` — explicit and intuitive (`from`→`to`). `hubspot` `field_mappings` = `{ "<profile attribute key>": "<HubSpot property name>" }` e.g. `{"first_name": "firstname", "plan": "plan_tier"}` — also source→dest! And special source keys in `field_mappings`: `"email"` reads `user.email` (fallback `attributes.email`), `"phone"` reads `user.phone` (fallback `attributes.phone`), `"user_id"` reads `user.user_id`; all other source keys read `user.attributes[source_key]` (string/number/bool converted to string via JSON value `.to_string()` for numbers/bools, strings verbatim — skip null/missing so we never overwrite HubSpot fields with empty nulls unless key present in `default_properties`). `mailchimp` `merge_fields` = `{ "<profile attribute key>": "<Mailchimp merge tag>" }` (source → destination — `first_name`→`FNAME`, adapter inverts to Mailchimp API `{tag: value}`). All mappings use **`source → destination` everywhere**:
- `param_mapping`: `{ "<our_property_key>": "<provider_param_key>" }` (source→dest).
- `field_mappings` (HubSpot): `{ "<our_profile_attr>": "<hubspot_property>" }` (source→dest — plus special source keys `"email"`, `"phone"`, `"user_id"`).
- `merge_fields` (Mailchimp): `{ "<profile_attr_key>": "<Mailchimp merge tag>" }` e.g. `{"first_name": "FNAME"}` (source→dest — adapter inverts to Mailchimp `merge_fields` `{tag: value}`!). UI labels columns `From (Open-Engage)` → `To (destination)` for all three — zero confusion! Update PLAN/CONTRACTS references accordingly (this section is authoritative).

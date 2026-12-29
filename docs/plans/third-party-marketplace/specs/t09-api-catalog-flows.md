# t09 — HTTP API: Connector catalog manifests, flow CRUD, flow test & manual sync

Worker **t09**. Implement `catalog.rs` and `flows.rs` under `apps/openengage/src/http/handlers/connectors/`. `t01` already created module declarations, `handler!` route wrappers, and `common.rs` helpers.

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §5 (`catalog.rs` and `flows.rs` rules, manifest JSON fields, `validate_flow_target` rules) and §3 storage functions + §7 `target` keys.
2. `docs/plans/third-party-marketplace/PLAN.md` — §5 provider matrix and §7 API surface.
3. On-disk files (use their real signatures on disk):
   - `apps/openengage/src/http/handlers/connectors.rs` and `apps/openengage/src/http/handlers/connectors/common.rs` (read carefully — use `use super::common::*;` and helpers `conn_json`, `flow_json`, `flow_json_with_map`, `body_object`, `reject_unknown_fields`, `parse_uuid_route`, `parse_query_uuid`, `authorize_scope`, `Scope`, `field_err`, `prob`, `internal`, `json_resp`, `dstore`, `providers`, `pcommon`, `shared_client`, `decrypt_credentials_json`, `encrypt_credentials_json`, `audit_conn`, `svc_or_internal`, `Uuid`, `Value`, `json`, `Map`, `Request`, `Response` — verify which of these `t01` re-exported and import any missing standard ones explicitly like `sqlx` or `chrono`).
   - `crates/storage/src/delivery/connectors.rs` — exact signatures of `list_flows`, `get_flow`, `get_flow_tx`, `insert_flow`, `update_flow`, `record_flow_test`, `delete_flow`, `segment_exists`, `segment_member_count`, `insert_delivery_and_job`, `save_connection_credentials`, `flow_fingerprint`, `flow_tested_ok`, `mark_connection_auth_failed`.
   - `crates/storage/src/delivery/jobs.rs` if needed — `insert_delivery_and_job` already creates the `delivery.jobs` row.

## You may edit (ONLY these 2 files)
- `apps/openengage/src/http/handlers/connectors/catalog.rs`
- `apps/openengage/src/http/handlers/connectors/flows.rs`

Do NOT edit `common.rs`, `connectors.rs` (parent module), or any other file. Never use `.unwrap()`, `.expect()`, `panic!`, `todo!`. All DB errors mapped to `internal()` (log `tracing::warn!` with error & context only, never secrets). Use transactions for multi-write operations (data write + `audit_conn` in same tx).

---

## `catalog.rs` (`t09`)

Implement two `pub(crate)` pure/sync catalog builders (so `t10` can call them from Inertia pages too — keep `manifests()` sync or async? `env` OAuth presence is read via `std::env::var` inside `manifests()` — make `pub(crate) fn manifests() -> Vec<Value>` synchronous using `std::env::var` via `providers::oauth::oauth_configured(id)` — check `oauth_configured` is sync fn per CONTRACTS §2.4 (`pub fn oauth_configured(provider: &str) -> bool` — yes sync!). Also `pub(crate) fn roadmap_items() -> Vec<Value>` sync).

`pub(crate) fn manifests() -> Vec<Value>` returns a `Vec<Value>` of **exactly 7 third-party manifests** in this order: `meta`, `google_ads`, `tiktok`, `google_analytics`, `hubspot`, `mailchimp`, `slack`.
Exact shape per manifest (field names MUST match CONTRACTS §6 `ConnectorManifest` TypeScript interface):
- `id` (string — catalog provider id: `"meta"`, `"google_ads"`, `"tiktok"`, `"google_analytics"`, `"hubspot"`, `"mailchimp"`, `"slack"`)
- `name` (string — `"Meta"`, `"Google Ads"`, `"TikTok"`, `"Google Analytics 4"`, `"HubSpot"`, `"Mailchimp"`, `"Slack"`) — `provider_label` also included (`"Meta (Facebook & Instagram)"` etc.) — keep `name` short card name like Stitch and `provider_label` descriptive.
- `category` — exact category strings: `"Ads & audiences"` (`meta`, `google_ads`, `tiktok`), `"Analytics"` (`google_analytics`), `"CRM"` (`hubspot`), `"Messaging & email"` (`mailchimp`, `slack`).
- `accent` — hex brand accent string: `meta` `"#60A5FA"` (or `#1877F2` — on dark shell `#60A5FA` is legible; use `#60A5FA`), `google_ads` `"#60A5FA"`, `tiktok` `"#FAFAFA"`, `google_analytics` `"#FBBF24"`, `hubspot` `"#FB923C"`, `mailchimp` `"#FDE047"`, `slack` `"#F472B6"`.
- `short` — monogram string: `meta` `"M"`, `google_ads` `"G"`, `tiktok` `"♪"`, `google_analytics` `"G4"`, `hubspot` `"H"`, `mailchimp` `"Mc"`, `slack` `"S"`.
- `capabilities` — array of `{"kind": "<FlowKind>", "label": "<short label>", "description": "<one sentence>"}`:
  - `meta`: `audience_sync` (`"Custom Audience sync"` — sync segment membership to Meta Custom Audiences with SHA-256 hashed identifiers) and `event_forward` (`"Conversions API"` — forward events to a Meta Pixel with event_id deduplication).
  - `google_ads`: `audience_sync` (`"Customer Match"` — sync hashed emails/phones to Google Ads Customer Match lists via Offline User Data Jobs).
  - `tiktok`: `audience_sync` (`"Custom Audience sync"` — upload hashed identifier files to TikTok DMP custom audiences) and `event_forward` (`"Events API"` — forward server conversion events to a TikTok Pixel via Events API).
  - `google_analytics`: `event_forward` (`"Measurement Protocol"` — forward mapped server events to a GA4 property).
  - `hubspot`: `record_sync` (`"Contact sync"` — upsert HubSpot contacts from segment profiles with field mapping).
  - `mailchimp`: `audience_sync` (`"List sync"` — sync segment members into a Mailchimp audience and unsubscribe on exit).
  - `slack`: `notification` (`"Channel alerts"` — post a Slack message when users enter a segment or matching lifecycle events fire).
- `supports_oauth` (bool): `true` for `meta`, `google_ads`, `tiktok`; `false` for others.
- `oauth_configured` (bool): `providers::oauth::oauth_configured(id)` (only true for meta/google_ads/tiktok when env set — for others pass `false`).
- `auth_fields` — array of `{"key", "label", "secret", "required", "placeholder", "help"}` (all keys present, `secret`/`required` bool, `help` string — can be empty string `""`):
  - `meta`: `{key:"access_token", label:"Access token (system user or OAuth)", secret:true, required:true, placeholder:"EAA...", help:"Needs ads_management (and business_management for ad accounts) scope."}`
  - `google_ads`: `{key:"refresh_token", label:"OAuth refresh token", secret:true, required:false, placeholder:"1//...", help:"Recommended for long-lived access. Provide refresh_token or access_token."}`, `{key:"access_token", label:"OAuth access token", secret:true, required:false, placeholder:"ya29...", help:"Short-lived alternative to refresh_token."}`, `{key:"developer_token", label:"Google Ads developer token", secret:true, required:false, placeholder:"...", help:"Optional override — defaults to OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN on server."}` (NOTE: `developer_token` lives in `credentials` — `t03` `google_ads.rs` already reads `credentials.developer_token` then env!)
  - `tiktok`: `{key:"access_token", label:"TikTok advertiser access token", secret:true, required:true, placeholder:"...", help:"Sent in Access-Token header. Long-term token from Business Center app or OAuth."}`
  - `google_analytics`: `{key:"api_secret", label:"Measurement Protocol API secret", secret:true, required:true, placeholder:"...", help:"Created in GA4 Admin → Data Streams → Measurement Protocol API secrets."}`
  - `hubspot`: `{key:"access_token", label:"Private App token", secret:true, required:true, placeholder:"pat-...", help:"Needs crm.objects.contacts read and write scopes."}`
  - `mailchimp`: `{key:"api_key", label:"API key (key-usXX)", secret:true, required:true, placeholder:"abcd1234-us21", help:"Datacenter (us21 etc.) is inferred from the suffix after -."}`
  - `slack`: `{key:"access_token", label:"Bot User OAuth Token (xoxb-…)", secret:true, required:true, placeholder:"xoxb-...", help:"Needs chat:write scope; invite the bot to target channels."}`
- `config_fields` — stored in `public_config` (non-secret — same field shape):
  - `meta`: `{key:"ad_account_id", label:"Ad account ID", required:false, placeholder:"act_123456789", help:"Digits or act_ prefix. Required before audience sync test."}`, `{key:"pixel_id", label:"Pixel ID", required:false, placeholder:"118920441772", help:"Used by Conversions API flows (can override per flow)."}` — note `graph_api_version` also allowed optional (`required:false`, placeholder `"v25.0"`).
  - `google_ads`: `{key:"customer_id", label:"Customer ID", required:false, placeholder:"1234567890", help:"10-digit Google Ads customer ID (hyphens ok). Required before syncing."}`, `{key:"login_customer_id", label:"Manager (MCC) login-customer-id", required:false, placeholder:"1002218890", help:"Optional — manager account ID when accessing via MCC."}`.
  - `tiktok`: `{key:"advertiser_id", label:"Advertiser ID", required:true, placeholder:"7291840012", help:"Required — TikTok API calls and tests scope to this advertiser."}`, `{key:"pixel_code", label:"Pixel code", required:false, placeholder:"C7X9...", help:"Required for Events API flows (can also set per flow)."}` — careful: `validate_public_config` forbids keys containing `api_key`/`token`/`secret`/`password`/`credential`/`signing` — `pixel_code` and `advertiser_id` do NOT contain any forbidden substring. Verify `api_version` if included for HubSpot doesn't contain forbidden words — `api_version` contains `api_` not `api_key` — safe (only `api_key` forbidden — `t01` list was `secret`, `token`, `password`, `credential`, `api_key`, `private_key`, `signing` — `api_version` is safe).
  - `google_analytics`: `{key:"measurement_id", label:"Measurement ID", required:true, placeholder:"G-XXXXXXXXXX", help:"GA4 data stream Measurement ID."}`.
  - `hubspot`: optional `{key:"api_version", label:"CRM API version path", required:false, placeholder:"v3", help:"Default v3 (e.g. v3 or dated version like 2026-09)."}` or empty array `[]` — either fine (`t11` handles empty `config_fields`).
  - `mailchimp`: `{key:"server_prefix", label:"Server prefix (datacenter)", required:false, placeholder:"us21", help:"Inferred from API key suffix when blank."}`.
  - `slack`: `[]` (empty array).
- `data_exchanged` (non-empty string[] of safe data descriptions — never include raw secret names? Note existing `dashboard/integrations.rs` test checks catalog JSON text does NOT contain `"signing_secret"`, `"auth_token"`, `"secret_access"`, `"client_secret"` — avoid those exact substrings ANYWHERE in manifests (including `instructions` and `keywords` and `auth_fields`!) so `t10` can include manifests inside `integrations` JSON without tripping the secret-leak string check! Double check: do NOT use the words `"client_secret"` or `"auth_token"` or `"signing_secret"` or `"secret_access"` in manifest strings — say `"app secret (env)"` instead of `"client_secret"`!).
- `prerequisites` (string[], non-empty — include provider rules: TikTok `"TikTok rejects audience updates that leave fewer than 1,000 users."`; Google Ads `"Google Ads developer token (env OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN) with Customer Match access."`, `"OAuth user must have access to the ad customer (and MCC login customer ID if applicable)."`, consent note; Meta scopes & pixel note).
- `instructions` (string[], non-empty 3–5 numbered steps matching our real wizard/API flow).
- `keywords` (string search haystack — `"meta facebook instagram ads custom audiences conversions capi pixel"`, `"google ads customer match remarketing audiences offline jobs"`, etc.).

`pub(crate) fn roadmap_items() -> Vec<Value>`:
6 items `[{"id":"linkedin_ads","name":"LinkedIn Matched Audiences","category":"Ads & audiences","status":"coming_soon"}, {"id":"x_ads","name":"X (Twitter) Audiences","category":"Ads & audiences","status":"coming_soon"}, {"id":"pinterest","name":"Pinterest Audiences","category":"Ads & audiences","status":"coming_soon"}, {"id":"snapchat","name":"Snapchat Audiences","category":"Ads & audiences","status":"coming_soon"}, {"id":"klaviyo","name":"Klaviyo","category":"Messaging & email","status":"coming_soon"}, {"id":"salesforce","name":"Salesforce Marketing Cloud","category":"CRM","status":"coming_soon"}]` — exact keys `id`, `name`, `category`, `status` (`"coming_soon"`).

`pub(crate) async fn catalog_index(request: &Request) -> Result<Response, Response>`:
- `authorize_scope(request, Scope::Read).await?`.
- Return `Ok(json_resp(json!({"data": manifests(), "env": providers::oauth::env_status()}), 200))`.

---

## `flows.rs` (`t09`)

Inner fns (all `pub(crate) async fn name(request: &Request) -> Result<Response, Response>`): `list_flows`, `create_flow`, `get_flow`, `patch_flow`, `delete_flow`, `test_flow`, `sync_flow_now`.

Also export `pub(crate) fn validate_flow_target(provider: &str, kind: &str, segment_id: Option<Uuid>, target: &Value) -> Result<(), String>` so validation is pure & unit-testable — implement exact rules from CONTRACTS §5.3 (`t09` `flows.rs`):
1. Capability matrix check:
   - `meta` → `audience_sync` | `event_forward`
   - `tiktok` → `audience_sync` | `event_forward`
   - `google_ads` → `audience_sync`
   - `mailchimp` → `audience_sync`
   - `google_analytics` → `event_forward`
   - `hubspot` → `record_sync`
   - `slack` → `notification`
   Unknown `(provider, kind)` pair → `Err(format!("provider {provider} does not support {kind}"))`.
2. `target` must be a JSON object and `serde_json::to_string(target).map(|s| s.len()).unwrap_or(usize::MAX) <= 32_768` (use `.map(...).unwrap_or(usize::MAX)` — no `.unwrap()`).
3. Helper `fn req_str(target: &Value, key: &str) -> Option<String>` (`target.get(key).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())`).
4. Per-kind rules:
   - `audience_sync`:
     - `segment_id` must be `Some` else `Err("segment_id is required for audience_sync flows".into())`.
     - `identifier_priority` if present & non-null must be array of strings each in `["email","phone","external_id"]`, non-empty (max 3).
     - `mailchimp` requires `req_str(target, "list_id")` Some else `Err("list_id is required for Mailchimp audience sync".into())`.
     - `tiktok` `calculate_type` if present must be `"EMAIL_SHA256"` or `"PHONE_SHA256"`.
     - Optional string field lengths: `audience_id` ≤ 120 chars, `audience_name` ≤ 128 chars, `user_list_resource_name` ≤ 300 chars, `user_list_name` ≤ 200 chars.
   - `event_forward`:
     - `segment_id` must be `None` (`Err("event_forward flows are not bound to a segment (leave segment_id empty)".into())` if `Some` — OR ignore `segment_id` by forcing None in `create_flow` before validation — forcing None in `create_flow` for `event_forward` is friendlier to UI, do that: in `create_flow` set `seg_id = if kind == "event_forward" || (kind == "notification" && obj.get("segment_id").is_none()) { ... }` — simply `seg_id = if kind == "event_forward" { None } else { parsed_segment_id }` so UI never trips on stale `segment_id`).
     - `event_names` if present must be array of strings (≤200 items, each non-empty ≤120 chars). `event_mappings` if present must be object of string→string (≤200 entries, values non-empty strings). `param_mapping` if present object string→string. Validate keys of `event_mappings`/`event_names` length ≤120.
   - `record_sync` (HubSpot):
     - `segment_id` must be `Some` else `Err("segment_id is required for record_sync flows")`.
     - `field_mappings` if present must be object string→string (≤100 entries — source keys in `["email","phone","user_id"]` or profile attr names — reject source keys containing `token`/`secret`/`password`/`credential`! Values target property names non-empty ≤100 chars matching alphanumeric/underscore/dot). `default_properties` if present object (≤50 entries, string/number/bool scalar values).
     - `id_property` if present non-empty string ≤100 chars.
   - `notification` (Slack):
     - `req_str(target, "channel")` required non-empty ≤80 chars else `Err("channel is required for Slack notification flows")`.
     - `text_template` if present must be string ≤2000 chars (if absent/empty UI or handler sets default — handler fills default in `create_flow` if missing: `"Open-Engage: {{event_type}} for user {{user_id}}"`).
     - `event_types` if present must be array of strings — each either in 9 lifecycle event types OR any ingested custom event name ≤120 chars (allow custom event names too since `fan_out_tracked_event` matches `target.event_types`!). Max 50 entries. When `segment_id` is `None` and `event_types` missing/empty in `create_flow`, default `event_types` to `["segment.membership.changed"]` in `target` before insert (so Slack flow created without explicit event list still fires on segment events or lifecycle — `fan_out_lifecycle` handles segment membership when `segment_id` Some, and when `segment_id` None `fan_out_lifecycle` uses `target.event_types` for `segment.membership.changed` too! Check CONTRACTS §3 `match_lifecycle` for `notification` with `flow_seg` None: fires on `event_type` in `target.event_types` — so if `target.event_types` = `["segment.membership.changed"]` and `flow_seg` is None, lifecycle `segment.membership.changed` WOULD match `flow_seg` None branch if our `match_lifecycle` `flow_seg None` branch checks `target.event_types` for ANY lifecycle event including `segment.membership.changed` — verify `t01`'s `match_lifecycle` on disk so behavior is consistent and predictable. Read `crates/storage/src/delivery/connectors.rs` `match_lifecycle` in `t01`'s code and align `flows.rs` defaults accordingly — e.g. if `t01`'s `flow_seg None` branch checks `target.event_types`, then `segment.membership.changed` in `event_types` fires for ALL segment entries workspace-wide; document that in `detail`/UI help text).

### Handler behaviors (exact CONTRACTS §5.3 semantics)
- `list_flows` (`Scope::Read`): `q = query_map(request)` — parse `connection_id` and `segment_id` via `parse_query_uuid(&q, ...)` (if query has key non-empty and unparseable → `Err(field_err(key, "invalid_uuid", "invalid UUID"))` — nice strictness). Call `dstore::list_flows(&svc.pool, conn_id, seg_id)`. Also `conns = dstore::list_connections(&svc.pool)` → `std::collections::HashMap<Uuid, dstore::ConnectionRecord>` (`conns.into_iter().map(|c| (c.connection_id, c)).collect()`). Return `200` `json!({"data": flows.iter().map(|f| flow_json_with_map(f, &map)).collect::<Vec<_>>()})`.
- `create_flow` (`Scope::Admin`): `principal` & `actor`. `obj = body_object(request)?`, `reject_unknown_fields(&obj, &["connection_id","name","kind","segment_id","target"])`.
  - `connection_id` required valid Uuid string → `dstore::get_connection(&svc.pool, connection_id)` → if None return `Err(field_err("connection_id", "not_found", "connection not found"))`. Require `conn.status != "disconnected"`.
  - `name` required string 1..=200 chars trimmed.
  - `kind` required string in `dstore::FLOW_KINDS`.
  - `segment_id` optional string (or null → None) parse Uuid (`Err(field_err("segment_id",...))` if invalid string); for `event_forward` force `None`. If `Some(seg_uuid)` verify `dstore::segment_exists(&svc.pool, seg_uuid).await` is true (map DB err to internal; false → `field_err("segment_id", "segment_not_found", "segment not found")`).
  - `target` = `obj.get("target").cloned().unwrap_or_else(|| json!({}))` — apply defaults:
    - `slack` `notification`: if `target.get("text_template")` missing/empty → insert default string; if `segment_id` None and `target.get("event_types")` missing/empty array → insert `json!(["segment.membership.changed"])`? Actually for Slack alerts on specific journey events user picks `event_types` in UI; defaulting `event_types` to `["journey.entered","segment.membership.changed"]` is fine — choose `["journey.entered"]` default when `segment_id` None so alerts don't spam all message lifecycle events! Keep default `["journey.entered"]` when `segment_id` None (journey start alerts are high signal, documented in UI). If `segment_id` Some `event_types` not needed for `match_lifecycle` segment branch.
    - `audience_sync` `remove_on_exit` / `remove_on_erasure`: leave absent if not provided (`!= false` default true in storage & UI sends explicit values anyway).
  - Validate `validate_flow_target(&provider, &kind, seg_id, &target)` → on `Err(msg)` return `Err(field_err("target", "invalid_target", &msg))`.
  - Extra cross-field check for `meta` / `tiktok` / `google_analytics` `event_forward` (`pixel_id` / `pixel_code` / `measurement_id`):
    - `meta` requires `target.pixel_id` or `conn.public_config.pixel_id` non-empty else `Err(field_err("target", "pixel_required", "pixel_id is required for Meta Conversions API (set on connection or target)"))`.
    - `tiktok` `event_forward` requires `target.pixel_code` or `conn.public_config.pixel_code` non-empty else `Err(field_err("target", "pixel_code_required", "pixel_code is required for TikTok Events API"))`.
    - `google_analytics` `event_forward` requires `target.measurement_id` or `conn.public_config.measurement_id` non-empty else `Err(field_err("target", "measurement_id_required", "measurement_id is required for GA4"))`.
  - Begin tx → `dstore::insert_flow(&mut *tx, &dstore::NewFlow { connection_id, name, kind, segment_id: seg_id, target })` → `audit_conn(&mut *tx, "flow.created", &actor, "connector_flow", &flow.flow_id.to_string(), &json!({"kind": flow.kind, "provider": provider, "connection_id": connection_id.to_string()}))` → commit.
  - Return `201` `flow_json(&flow, Some(&conn))`.
- `get_flow` (`Scope::Read`): `flow_id` route param Uuid → `dstore::get_flow` (`404` if None) + `dstore::get_connection(&svc.pool, flow.connection_id)` → `200` `flow_json(&flow, conn.as_ref())`.
- `patch_flow` (`Scope::Admin`):
  - `flow = dstore::get_flow` (`404` if None); `conn = dstore::get_connection(..., flow.connection_id)` (`404`/`internal` if None).
  - `obj = body_object`, `reject_unknown_fields(&obj, &["name","status","segment_id","target"])`.
  - Build `FlowPatch` (`Default`):
    - `name` if present: string 1..=200 chars trimmed.
    - `target` if present: run `validate_flow_target` with new `seg_id` (compute prospective `new_seg_id` first: if `obj.contains_key("segment_id")` → if `obj["segment_id"].is_null()` `None` else `Some(parsed uuid)` and verify `segment_exists`; else `flow.segment_id`; then if `flow.kind == "event_forward"` force `None` and `patch.segment_id = Some(None)` if `flow.segment_id.is_some()`).
      Set `patch.target = Some(target_val)`. Also run the same `pixel_id`/`pixel_code`/`measurement_id` cross-check on the prospective target (merge `conn.public_config` fallback — same helper used by create!).
    - `status` if present: string — only `"active"` or `"paused"` allowed via patch (`Err(field_err("status", "invalid_status", "status must be active or paused"))`).
  - **Activation gate**: when `patch.status.as_deref() == Some("active")`:
    - Compute `candidate` = clone `flow` with `candidate.target = patch.target.clone().unwrap_or_else(|| flow.target.clone())`, `candidate.segment_id` = prospective `new_seg_id` — set `candidate.tested_config_sha256` to `None` if target or segment changed (matching `update_flow` rule!) — actually `update_flow` clears `tested_config_sha256` when `patch.target.is_some()` OR segment changed (`t01` `update_flow` clears on `patch.target.is_some()` — check `t01`'s `update_flow` code on disk to see exact condition — call `update_flow` INSIDE transaction FIRST (without `status='active'` if target changed, or apply patch with status paused then check then set active!). Cleanest atomic flow in ONE transaction with row lock (`get_flow_tx` inside tx — no lock needed for our purposes, use `get_flow` before tx for read, then inside tx `dstore::get_flow_tx` again to get latest state and compute accurately):
      1. Begin tx.
      2. Read `cur = dstore::get_flow_tx(&mut *tx, id)` (`404`/`NotFound` handled cleanly by returning `Err(prob(404...))` before commit — drop tx rollback).
      3. Apply `patch` via `dstore::update_flow(&mut *tx, id, &patch_without_activation_status)` where `patch_without_activation_status` has `status` set to `patch.status` ONLY when `patch.status == Some("paused")` else `None` (so target edits auto-pause as per `update_flow`, and we don't accidentally activate before fingerprint check).
      4. Re-fetch updated `updated = dstore::get_flow_tx(&mut *tx, id)` → now `updated` has exact `target`, `segment_id`, and `tested_config_sha256` after `update_flow` rules.
      5. If client requested `status == Some("active")`:
         - if `conn.status != "connected"` → return `Err(prob(409, "connection_not_ready", "Connection not active", "Connection must be in connected status (test connection first)."))` (dropping tx rolls back step 3 changes — that's fine & atomic: invalid activation attempt shouldn't half-apply edits? Actually user might edit target AND click Save active — rolling back edits with 409 forces them to Test first, which matches "test before activate"!). Return clean `409` `prob(409, "flow_test_required", "Flow test required", "Run a successful flow test with the current settings before activating.")` when `!dstore::flow_tested_ok(&updated, &conn)` or `conn.status != "connected"`.
         - else apply `status = 'active'` + `last_error = None` via a second `update_flow` with `FlowPatch { status: Some("active".into()), last_error: Some(None), ..Default::default() }` (passing `target: None, segment_id: None` so `update_flow` does NOT clear `tested_config_sha256`!). Re-fetch `final_flow`.
      6. Else (`status` paused or unchanged): `final_flow` = result of step 4 (or second `update_flow` for paused status already done in step 3).
      7. `audit_conn(&mut *tx, "flow.updated", ...)` (`payload` lists changed field names only, never `target` values? `target` has no secrets (validated by `validate_public_config`? `target` isn't validated by `validate_public_config` — `target` keys like `pixel_id`, `channel`, `list_id` are public identifiers, still keep audit payload to changed field names only — safer & smaller!). Commit tx.
  - Return `200` `flow_json(&final_flow, Some(&conn))`.
- `delete_flow` (`Scope::Admin`): `flow_id` Uuid; tx: `dstore::get_flow_tx` check exists (`404` if None), `dstore::delete_flow(&mut *tx, id)` + `audit_conn("flow.deleted", ...)` → commit → `200` `json!({"deleted": true})`.
- `test_flow` (`Scope::Admin`):
  - `flow` (`404`), `conn` (`get_connection` — 404/internal if missing). `obj = body_object(request)?` (handles empty body `{}`); `reject_unknown_fields(&obj, &["send_test_event"])`; `send_test_event = obj.get("send_test_event").and_then(Value::as_bool).unwrap_or(false)`.
  - `creds = decrypt_credentials_json(&svc.config.master_key, &conn).ok_or_else(internal)?`.
  - Call `t0 = Instant::now()`. If `send_test_event` is true:
    - Only supported when (`conn.provider == "meta"` and `flow.kind == "event_forward"`) OR `conn.provider == "slack"` and `flow.kind == "notification"` — else return `Err(field_err("send_test_event", "not_supported", "Explicit test send is only supported for Meta Conversions API (with test_event_code) and Slack notifications"))`.
    - Meta branch: `test_event_code` = `flow.target.get("test_event_code").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())` — if None return `Err(field_err("test_event_code", "test_event_code_required", "Set target.test_event_code before sending a test event to Meta Test Events"))`. Build `EventBatch` with 1 `EventItem`:
      `event_id = format!("oe_test_{}", Uuid::now_v7().simple())`, `event_name` = first mapped event name: first key of `target.event_mappings` (sorted keys for determinism — `serde_json::Map` is BTreeMap so `.keys().next()` is deterministic!) or `target.event_names[0]` or `"PageView"`, then `pcommon::map_event_name(&flow.target, base_name)`, `occurred_at = Utc::now()`, `user = Some(providers::UserIdentifiers { user_id: "openengage_test".into(), email: None, phone: None, external_id: Some("openengage-test-user".into()), attributes: json!({}) })`, `properties = json!({"value": 1.0, "currency": "USD"})`, `event_source_url = None, ip_address = None, user_agent = None, extra = json!({})` → `providers::send_events_for("meta", shared_client(), &providers::EventBatch { target: flow.target.clone(), conn_config: conn.public_config.clone(), credentials: creds.clone(), events: vec![item] }).await` → map `Ok(outcome)` to pass/fail (`failed_count == 0` → ok, `latency_ms = t0.elapsed().as_millis() as i32` or sum from outcome? Measure wall time with `t0` for real latency!). On `Err(e)` → convert to `(false, t0_ms, e.safe_message(), e.is_auth_invalid())`.
    - Slack branch: `providers::send_notification_for("slack", shared_client(), &providers::NotificationBatch { target: flow.target.clone(), conn_config: conn.public_config.clone(), credentials: creds.clone(), text: format!("[Open-Engage test] Flow '{}' connected successfully.", flow.name), user_ids_sample: vec![] }).await` → `Ok(out)` ok if `failed_count == 0`, else fail; `Err(e)` → `(false, ..., e.safe_message(), e.is_auth_invalid())`. Never persist test Slack response body raw beyond `capture` — `send_notification_for` returns `BatchOutcome` already bounded & redacted; we only store `"detail"` string from test (construct detail ourselves like `"Test Slack message sent (ts ...)"` — do NOT store full `outcome` into DB on flow test — `record_flow_test` only writes `tested_config_sha256` and `last_error`, NOT `response_preview` — clean, nothing extra stored!).
  - Else (normal non-destructive test): call `providers::test_target_for(&conn.provider, shared_client(), &flow.target, &conn.public_config, &creds).await`:
    - `Ok(out)` with `out.ok` → `pass = true`, `detail = out.detail`, `new_creds = out.new_credentials`.
    - `Ok(out)` with `!out.ok` → `pass = false`, `detail = out.detail`, `auth_bad = false`.
    - `Err(e)` → `pass = false`, `detail = e.safe_message()`, `auth_bad = e.is_auth_invalid()`, plus capture `e.status_code()` for response JSON (`status_code` optional — return in response `status_code` field).
  - Compute `fp = dstore::flow_fingerprint(&flow.kind, &flow.target, flow.connection_id, conn.secret_version)`.
  - Begin tx:
    - If `new_creds` Some encrypt & `save_connection_credentials(&mut *tx, conn.connection_id, &ct, &nonce)` (no `secret_version` bump).
    - `record_flow_test(&mut *tx, flow.flow_id, &fp, pass, if pass { None } else { Some(&detail) })`.
    - If `!pass && auth_bad` → also `mark_connection_auth_failed(&mut *tx, conn.connection_id, &detail)` (marks connection `needs_attention` and pauses active flows — consistent!).
    - `audit_conn(&mut *tx, "flow.test", &actor, "connector_flow", &flow.flow_id.to_string(), &json!({"ok": pass}))`.
    - `updated_flow = dstore::get_flow_tx(&mut *tx, flow.flow_id)` → commit.
  - Fetch fresh `updated_conn = dstore::get_connection(&svc.pool, conn.connection_id).await.ok().flatten().unwrap_or(conn)` (`unwrap_or` allowed) so `flow_json` computes `tested_ok` against latest `conn` (`secret_version` unchanged unless credentials rotated — not rotated here).
  - Return `200` `json!({"ok": pass, "latency_ms": latency_ms, "detail": detail, "error_kind": if pass { Value::Null } else if auth_bad { json!("auth_invalid") } else { json!("permanent_or_provider") }, "flow": flow_json(&updated_flow, Some(&updated_conn))})`. Note when `pass` is true and flow was `paused`, keep flow `status` `'paused'` (`record_flow_test` doesn't change status) — user then clicks Activate (Step 4) — clean 2-step explicit flow!
- `sync_flow_now` (`Scope::Admin`):
  - `flow` & `conn` (`404` if missing).
  - Require `flow.status == "active"` else `Err(prob(409, "flow_not_active", "Flow is not active", "Activate the flow before running a manual sync."))`.
  - Require `dstore::flow_tested_ok(&flow, &conn)` else `Err(prob(409, "flow_test_required", "Flow test required", "Run flow test before syncing."))`.
  - Require `flow.segment_id` Some and `flow.kind` in `["audience_sync", "record_sync"]` else `Err(prob(422, "segment_required_for_sync", "Segment flow required", "Sync now requires an active audience_sync or record_sync flow bound to a segment."))` (or return `Err(field_err("segment_id", ...))` 422).
  - `member_count = dstore::segment_member_count(&svc.pool, seg_id).await` (on Err → `internal()`).
  - `op` = `"upsert"` for `record_sync` else `"add"`.
  - Begin tx → `delivery_id = dstore::insert_delivery_and_job(&mut *tx, &dstore::NewDelivery { flow_id: flow.flow_id, kind: "audience_snapshot".into(), op: op.into(), subject_id: None, dedupe_key: format!("snapshot:{}:{}", flow.flow_id.simple(), Uuid::now_v7().simple()), payload: json!({"trigger": "manual_sync_now"}), max_attempts: None, due_at: None, item_count: member_count as i32 }).await` → `audit_conn(&mut *tx, "flow.sync_now", &actor, "connector_flow", &flow.flow_id.to_string(), &json!({"members": member_count}))` → commit.
  - `delivery_id` `Option<Uuid>` — if `None` (extremely unlikely UUID collision) → `internal()` else return `202` `json!({"delivery_id": did.to_string(), "status": "queued", "members": member_count})`.

## Tests & finish
- Add pure `#[cfg(test)] mod tests` inside `flows.rs` testing `validate_flow_target` matrix (meta audience_sync ok with segment; meta event_forward rejects wrong kind on google_ads; mailchimp missing list_id rejected; slack channel required; record_sync field_mappings token key rejected) — write correct tests, DO NOT run `cargo test`.
- Do NOT run `cargo test` or full builds. One optional `cargo check -p openengage` near the end — fix errors ONLY in `catalog.rs` and `flows.rs` (ignore errors in other workers' files).
- Run `rustfmt --edition 2021 apps/openengage/src/http/handlers/connectors/catalog.rs apps/openengage/src/http/handlers/connectors/flows.rs`.
- Report summary in `worker_done`, explicitly confirming `manifests()` and `roadmap_items()` are `pub(crate)` sync functions available to `t10`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

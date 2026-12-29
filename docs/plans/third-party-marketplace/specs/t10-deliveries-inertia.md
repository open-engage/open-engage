# t10 — HTTP Deliveries API and Inertia pages (`/integrations`, `/integrations/setup`, `/integrations/sync-runs`)

Worker **t10**. Implement deliveries REST handlers and all Inertia page loaders for the third-party marketplace. `t01` wired routes and module declarations; `t09` provides `catalog::manifests()` and `catalog::roadmap_items()`. **Always call them via path `crate::http::handlers::connectors::catalog::manifests()` and `crate::http::handlers::connectors::catalog::roadmap_items()` per contract — do NOT edit `catalog.rs` even if `t09` is still running while you work** (compile checks of other files' WIP are not your concern during the wave).

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §5.3 `deliveries.rs`, §5.4 Inertia props (plus exact prop names clarified below), §3 storage functions.
2. `docs/plans/third-party-marketplace/PLAN.md` — §7 API and Inertia routes.
3. On-disk files:
   - `apps/openengage/src/http/handlers/connectors/common.rs` and `handlers/connectors.rs` (verify exact `pub(crate)` visibility of `common` and exported helper names — use `use crate::http::handlers::connectors::common::{conn_json, flow_json, flow_json_with_map, delivery_list_json, delivery_detail_json, stats_json, authorize_scope, field_err, prob, internal, json_resp, query_map, route_param, svc_or_internal, Scope, Uuid, Value, json, DateTime, Utc, dstore, ...}` — import from `common` only what `common.rs` actually exports on disk, and import `serde_json::{json, Value}` / `uuid::Uuid` directly if `common` doesn't re-export them).
   - `apps/openengage/src/http/handlers/dashboard.rs` (`gate`, `svc_or_500`, `session_json`, `query_map`, `props`, `inertia`, `Page`, `Request` via `use super::*;` — `dashboard/integrations.rs` already compiles with `use super::*;` and `use laravel::inertia::{self, props};` and `use serde_json::{Value, json};` — copy its imports block!). Also check `dashboard.rs` for `provider_env_status`, `env.ses`/`env.twilio`/`env.fcm`/`env.apns`, `fmt_ts`, `destination_json` — already used in `dashboard/integrations.rs`.
   - `apps/openengage/src/http/handlers/dashboard/segments.rs` (`segments_index` — find the existing storage helper it calls to list segments and reuse that helper for the wizard's segment dropdown — NO raw SQL in handler; `crates/storage/src/dashboard.rs` has `segment_catalog` too — read the function `segments_index` uses and pick the clean one returning segment id/name/member_count, mapping to plain JSON `{segment_id, name, member_count}` up to 200 items).
   - `crates/storage/src/delivery/connectors.rs` — exact signatures on disk of `list_flows`, `list_connections`, `get_flow`, `get_connection`, `list_deliveries`, `delivery_stats`, `get_delivery`, `replay_delivery`, `replay_retriable`, `flow_tested_ok`, `DELIVERY_STATUSES`, `CONNECTOR_PROVIDERS`, `DeliveryFilter`.

## You may edit (ONLY these 3 files)
- `apps/openengage/src/http/handlers/connectors/deliveries.rs`
- `apps/openengage/src/http/handlers/dashboard/integrations.rs`
- `apps/openengage/src/http/handlers/dashboard/connectors.rs`

Do NOT edit `dashboard.rs`, `connectors.rs` (parent API module), `catalog.rs`, `flows.rs`, `common.rs` or any other file. Never `.unwrap()`, `.expect()`, `panic!`, `todo!`. Do NOT edit `SegmentDetail.tsx` or `Overview.tsx`.

---

## 1. `deliveries.rs` — inner handlers `pub(crate) async fn name(request: &Request) -> Result<Response, Response>`

Exact names expected by `t01`'s `connectors.rs` macro wrappers: `list_deliveries`, `get_delivery`, `replay_delivery`, `replay_batch`. (Avoid shadowing imported `dstore::get_delivery` / `dstore::replay_delivery` — call them via `dstore::get_delivery` qualified path so local fn name `get_delivery` doesn't collide, and don't `use dstore::*` glob import that brings `get_delivery` unqualified into scope — import `dstore` module itself and call `dstore::get_delivery`!)

### `list_deliveries` (`Scope::Read`)
- `authorize_scope(request, Scope::Read).await?`, `svc = svc_or_internal().await?`, `q = query_map(request)`.
- Parse `flow_id` and `connection_id` optional UUIDs (empty/missing → None; non-empty invalid UUID → `Err(field_err(key, "invalid_uuid", "invalid UUID"))`).
- `provider` optional — if non-empty must be in `dstore::CONNECTOR_PROVIDERS` else `field_err("provider", ...)`.
- `status` optional — if non-empty must be in `dstore::DELIVERY_STATUSES` else `field_err("status", ...)`.
- `limit` = `q.get("limit").and_then(|s| s.parse::<i64>().ok()).unwrap_or(50).clamp(1, 200)`.
- Cursor from `q.get("cursor")` non-empty string `"<rfc3339>|<uuid>"`: `split_once('|')` → both parse (`DateTime::parse_from_rfc3339` → `.with_timezone(&Utc)`, `Uuid::parse_str`) else `Err(field_err("cursor", "invalid_cursor", "invalid pagination cursor"))`. When both present pass `cursor_created_at: Some(ts), cursor_delivery_id: Some(id)` else `None, None`.
- `filter = dstore::DeliveryFilter { flow_id, connection_id, provider, status, limit, cursor_created_at, cursor_delivery_id }`.
- `rows = dstore::list_deliveries(&svc.pool, &filter).await` and `stats = dstore::delivery_stats(&svc.pool).await` (map `Err` to `internal()`).
- `next_cursor`: if `(rows.len() as i64) >= limit` → `rows.last()` → `json!(format!("{}|{}", r.created_at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true), r.delivery_id))` else `Value::Null`.
- Return `Ok(json_resp(json!({"data": rows.iter().map(delivery_list_json).collect::<Vec<_>>(), "summary": stats_json(&stats), "next_cursor": next_cursor}), 200))`.

### `get_delivery` (`Scope::Read`)
- `Scope::Read`, `id = parse_uuid_route(request, "delivery_id")?` → `dstore::get_delivery(&svc.pool, id).await` (`None` → `Err(prob(404, "not_found", "Not Found", "delivery not found"))`).
- Return `200` `json!({"delivery": delivery_detail_json(&d)})`.

### `replay_delivery` (`Scope::Admin`)
- `principal = authorize_scope(request, Scope::Admin).await?`, `actor = actor_id_of(&principal)` (check `actor_id_of` in `common.rs` — use it as written).
- `d = dstore::get_delivery(&svc.pool, id)` (`404` if None).
- Pre-checks: `flow = dstore::get_flow(&svc.pool, d.flow_id)` and `conn = dstore::get_connection(&svc.pool, d.connection_id)`:
  - flow None or `flow.status != "active"` → `Err(prob(409, "flow_not_active", "Flow is not active", "Activate the flow before replaying deliveries."))`
  - conn None or `conn.status != "connected"` → `Err(prob(409, "connection_not_ready", "Connection not connected", "Reconnect or resume the connection before replaying deliveries."))`
  - `!dstore::flow_tested_ok(&flow, &conn)` → `Err(prob(409, "flow_test_required", "Flow test required", "Run flow test with current settings before replaying."))`
- Begin tx → `new_id = dstore::replay_delivery(&mut *tx, id).await` (`None` → `Err(prob(409, "replay_conflict", "Replay conflict", "Delivery could not be replayed"))`, tx dropped) → `audit_conn(&mut *tx, "delivery.replayed", &actor, "connector_delivery", &new_id.to_string(), &json!({"source_delivery_id": id.to_string(), "flow_id": d.flow_id.to_string()}))` (map audit Err to `internal()` before commit so atomic) → commit.
- Return `202` `json!({"delivery_id": new_id.to_string(), "source_delivery_id": id.to_string()})`.

### `replay_batch` (`Scope::Admin`)
- `principal = authorize_scope(request, Scope::Admin).await?`, `actor = actor_id_of(&principal)`. `obj = body_object(request)?` — `reject_unknown_fields(&obj, &["flow_id","limit"])`.
- `flow_id` optional string Uuid (`field_err` on invalid string); `limit` optional integer `i64` clamp `1..=500` default `100`.
- `new_ids = dstore::replay_retriable(&svc.pool, flow_id, limit).await.map_err(|e| { tracing::warn!(error=%e, "replay_retriable failed"); internal() })?`.
- If `!new_ids.is_empty()`: begin small tx, best-effort `audit_conn` (`"delivery.replay_batch"`, actor, `"connector_delivery_batch"`, `"batch"`, payload `{"count": new_ids.len(), "flow_id": flow_id.map(|u| u.to_string())}`) — log warn on audit error without failing completed replays, commit if no error.
- Return `202` `json!({"replayed": new_ids.len(), "delivery_ids": new_ids.iter().map(|u| u.to_string()).collect::<Vec<_>>()})`.

---

## 2. `dashboard/integrations.rs` — Marketplace Inertia page

Keep `pub(super) async fn integrations_index(request: Request) -> laravel::Result<Page>` name & signature and `use super::*;`.

### Structure for testability (pure builders + thin async loader)
- Keep `Indicators` struct (`ses`, `twilio`, `fcm`, `apns`, `webhooks: Option<WebhookEvidence>`), `WebhookEvidence`, `ALLOWED_STATUSES`, and built-in `fn catalog(ind: &Indicators) -> Vec<Value>` returning the **7 existing built-in cards** with ALL their exact existing fields and `status` in `ALLOWED_STATUSES` (`http-sdk-ingestion`, `file-imports`, `signed-webhooks`, `ses-email`, `twilio-sms`, `push-notifications`, `in-app-messages`). Add `"entry_type": "builtin"` on each built-in entry (and optional `"connector_provider": Value::Null` or omit — omit `connector_provider` on built-ins so `t11` can do `entry.connector_provider ? ... : ...` cleanly; add `"entry_type": "builtin"` string on built-ins).
- Add small plain stats structs (`#[derive(Default, Clone)]`):
  `struct ProviderCounts { total: i64, connected: i64, attention: i64, tested_ok: i64 }` and `#[derive(Default)] struct ConnectorCounts { by_provider: std::collections::HashMap<String, ProviderCounts>, read_failed: bool }` — plus pure `fn counts_from_connections(conns: &[dstore::ConnectionRecord]) -> ConnectorCounts` (`tested_ok` = count where `status == "connected"` and `last_test_status.as_deref() == Some("passed")`; `connected` = `status == "connected"` count; `attention` = `status == "needs_attention"` count).
- `fn connector_cards(cc: &ConnectorCounts) -> Vec<Value>` — maps `crate::http::handlers::connectors::catalog::manifests()` (7 manifests) into cards where EACH object has:
  - All `IntegrationEntry` fields:
    - `id`: `format!("connector-{}", provider_id)` (`connector-meta`, `connector-google_ads`, `connector-tiktok`, `connector-google_analytics`, `connector-hubspot`, `connector-mailchimp`, `connector-slack`)
    - `name`: manifest `name` (`"Meta"`, `"Google Ads"`, `"TikTok"`, `"Google Analytics 4"`, `"HubSpot"`, `"Mailchimp"`, `"Slack"`)
    - `provider`: human label (`provider_label` from manifest or `name`)
    - `category`: manifest `category` (`"Ads & audiences"`, `"Analytics"`, `"CRM"`, `"Messaging & email"`)
    - `direction`: `"Data out"`
    - `purpose`: explicit per-provider copy (below)
    - `setup_method`: if `supports_oauth` `"OAuth or manual token / API key in console"` else `"Token / API key in console (encrypted at rest)"`
    - `status`: `"unknown"` if `cc.read_failed`, else `"not_configured"` if `pc.total == 0`, else `"configured"` if `pc.tested_ok > 0`, else `"configured_unverified"` — always in `ALLOWED_STATUSES`!
    - `status_detail`: human sentence from counts (`"Connected: 1 account · last test passed"` etc.)
    - `evidence`: `"delivery.connector_connections rows and last recorded test (no live probe on page load)"`
    - `verification`: `"last_test_delivered"` if `pc.tested_ok > 0` else `"not_probed"` (use `"last_test_delivered"` — already used for built-in webhook verified status)
    - `data_exchanged`: from manifest
    - `prerequisites`: from manifest
    - `instructions`: from manifest
    - `action_href`: `format!("/integrations/setup?provider={provider_id}")` (starts with `/`)
    - `action_label`: `"Connect"` if `pc.total == 0` else `"Add flow"`
    - `requires_scope`: `"admin"`
    - `keywords`: manifest `keywords` + `" connector marketplace third party "`
  - Extra UI fields on each connector card:
    - `"entry_type": "connector"`
    - `"connector_provider": provider_id` (`"meta"`, `"google_ads"`, `"tiktok"`, `"google_analytics"`, `"hubspot"`, `"mailchimp"`, `"slack"`)
    - `"ui_status"`: `"unknown"` if read_failed else `"not_connected"` if `pc.total == 0` else `"needs_attention"` if `pc.attention > 0 && pc.connected == 0` else `"connected"` if `pc.connected > 0` else `"configured"`
    - `"connected_count": pc.connected`, `"total_count": pc.total`, `"attention_count": pc.attention`
    - `"capabilities_summary"`: array of strings = each capability's `label` (`["Custom Audience sync", "Conversions API"]`)
    - `"accent"`, `"short"`, `"supports_oauth"`, `"oauth_configured"` copied from manifest
    - `"manifest"`: full manifest `Value` clone (convenient for UI!)
  - Purpose strings per `provider_id`:
    - `meta`: `"Sync segment audiences to Custom Audiences and forward conversion events to Pixel with deduplication."`
    - `google_ads`: `"Sync SHA-256 hashed email and phone lists into Customer Match user lists via Offline User Data Jobs."`
    - `tiktok`: `"Build TikTok Custom Audiences and send server events to Events API for ad optimization."`
    - `google_analytics`: `"Forward server-side and offline conversion events into GA4 with user_id and custom parameters."`
    - `hubspot`: `"Upsert contact properties from profile traits and map segments to CRM fields."`
    - `mailchimp`: `"Sync audience segments to Mailchimp lists as subscribed or unsubscribed with merge fields."`
    - `slack`: `"Post alerts to Slack channels when high-value users enter a segment or lifecycle event fires."`
- Full page catalog `integrations` = `connector_cards` (7, first — Google/Meta/TikTok prominent) concatenated with built-in `catalog(&ind)` (7 built-ins after).
- Run/keep `assert_registry_sound` on all 14 entries — verify in tests all `status` in `ALLOWED_STATUSES`, unique `id`s, `action_href` starts `/`, non-empty string fields, non-empty arrays `data_exchanged`/`prerequisites`/`instructions` (manifests already non-empty), and serialized JSON contains NONE of `"signing_secret"`, `"auth_token"`, `"secret_access"`, `"client_secret"` (`t09` was told manifests avoid those 4 strings; if your purpose/instructions add text never use those 4 strings — also avoid `"credentials_ciphertext"`!).

### `integrations_index` async loader
1. `svc = svc_or_500().await?`, `session` via `gate` (`Err` → `Login` 401 as existing).
2. `env = provider_env_status()`, `webhooks` from `dstore::destination_summary` as existing.
3. `conn_result = dstore::list_connections(&svc.pool).await` → `connections = match &conn_result { Ok(v) => v.clone(), Err(_) => Vec::new() }` (log `tracing::error!` on Err), `conn_read_failed = conn_result.is_err()`. `ConnectorCounts` computed from `connections` (`read_failed = conn_read_failed`).
4. `flows = dstore::list_flows(&svc.pool, None, None).await.unwrap_or_default()` (`unwrap_or_default` allowed — log warn on Err).
5. `stats = dstore::delivery_stats(&svc.pool).await.ok()` — when None pass zero `DeliveryStats` (`dstore::DeliveryStats { delivered_24h: 0, failed_24h: 0, queued: 0, retrying: 0, needs_action: 0 }` — check field names on disk).
6. Build `conns_map: std::collections::HashMap<uuid::Uuid, dstore::ConnectionRecord>` for `flow_json_with_map`.
7. Render `"Dashboard/Integrations"` with `props!`:
   - `"integrations" => json!({"data": all_cards, "next_cursor": Value::Null})`
   - `"connections" => json!({"data": connections.iter().map(conn_json).collect::<Vec<_>>()})`
   - `"flows" => json!({"data": flows.iter().map(|f| flow_json_with_map(f, &conns_map)).collect::<Vec<_>>()})`
   - `"summary" => json!({ "connected_apps": connections.iter().filter(|c| c.status == "connected").count(), "active_flows": flows.iter().filter(|f| f.status == "active").count(), "delivered_24h": stats.delivered_24h, "needs_attention": connections.iter().filter(|c| c.status == "needs_attention").count() })`
   - `"sync_stats" => stats_json(&stats)`
   - `"roadmap" => crate::http::handlers::connectors::catalog::roadmap_items()` (`Vec<Value>` plain array — in `props!` `Vec<Value>` may need `json!(...)` — use `json!(crate::http::handlers::connectors::catalog::roadmap_items())` so it serializes cleanly!)
   - `"env" => crate::http::handlers::connectors::common`? No — `open_engage_connectors::providers::oauth::env_status()`
   - `"filters" => json!({"q": q.get("q").cloned().unwrap_or_default(), "category": q.get("category").cloned().unwrap_or_default(), "tab": q.get("tab").cloned().unwrap_or_default(), "connection_id": q.get("connection_id").cloned().unwrap_or_default(), "segment_id": q.get("segment_id").cloned().unwrap_or_default()})` (all five strings — clean!)
   - `"indicators_unavailable" => indicators_unavailable || conn_read_failed` (plus on destinations read error set `indicators_unavailable` true as before)
   - `"session" => session_json(&session)`

### Inline unit tests in `dashboard/integrations.rs`
Update `#[cfg(test)] mod tests` to match your pure functions — cover:
1. Nothing configured (`ConnectorCounts::default()`) + `indicators` default with `webhooks: Some(default)` → built-in expectations preserved (`signed-webhooks` `not_configured`, `ses-email` `not_configured`, `http-sdk-ingestion` `available`, `in-app-messages` `available`) AND all 7 third-party cards `status == "not_configured"`, `ui_status == "not_connected"`. Assert all 14 unique ids and `assert_registry_sound`.
2. Meta configured (`ProviderCounts { total: 1, connected: 1, attention: 0, tested_ok: 1 }` for `"meta"`) → meta card `status == "configured"`, `ui_status == "connected"`, `connected_count == 1`. TikTok attention (`total: 1, connected: 0, attention: 1, tested_ok: 0`) → `ui_status == "needs_attention"`.
3. Destinations unreadable (`webhooks: None`) and/or `cc.read_failed = true` → `signed-webhooks` `status == "unknown"` (and third-party `status == "unknown"` when `read_failed`) — verify `push-notifications` detail text check preserved like existing test.

---

## 3. `dashboard/connectors.rs` — Inertia loaders for wizard & sync runs

Exact names required by `dashboard.rs` (from `t01`): `pub(super) async fn connector_setup_index(request: Request) -> laravel::Result<Page>` and `pub(super) async fn connector_runs_index(request: Request) -> laravel::Result<Page>`.

Auth pattern in both (identical to `integrations_index`):
```rust
let svc = svc_or_500().await?;
let session = match gate(&request, svc).await {
    Ok(s) => s,
    Err(_) => return Ok(inertia::render("Login", props! {}).with_status(401)),
};
```

### `connector_setup_index` → Inertia `"Dashboard/ConnectorSetup"` props (exact keys)
Query params read via `query_map(&request)`:
- Load `connections_all = dstore::list_connections(&svc.pool).await.unwrap_or_else(|e| { tracing::warn!(error=%e, "setup connections read failed"); Vec::new() })`.
- Build `conns_map` (`HashMap<Uuid, ConnectionRecord>`).
- Resolve `flow_id` from `q.get("flow_id").and_then(|s| Uuid::parse_str(s).ok())` → `flow_rec = dstore::get_flow(&svc.pool, fid).await.ok().flatten()`.
- Resolve connection record:
  - If `flow_rec` is Some AND (`q.get("connection_id")` missing or equals `flow_rec.connection_id`) → connection is `conns_map.get(&flow_rec.connection_id)`.
  - Else if `q.get("connection_id")` parses Uuid → look in `conns_map` (or `dstore::get_connection` if not in map — use `connections_all` find which covers all listed connections up to 500).
  - Else `None`.
- Resolve `provider`:
  - If connection resolved → `connection.provider.clone()`
  - Else `q.get("provider")` if in `dstore::CONNECTOR_PROVIDERS` → that string
  - Else `"meta"`.
- Find `manifest` from `catalog::manifests()` matching `m["id"] == provider` → `Value` (`Value::Null` if not found — shouldn't happen).
- `conn_json_opt` = `connection.map(conn_json).unwrap_or(Value::Null)`; `flow_json_opt` = `flow_rec.map(|f| flow_json(&f, conns_map.get(&f.connection_id))).unwrap_or(Value::Null)`.
- `provider_conns` = `connections_all` filtered `c.provider == provider` mapped `conn_json`.
- Segments list via existing storage helper (find in `dashboard/segments.rs` how `segments_index` loads segments; call that storage fn with page size ~200 and no filter, convert each item to `json!({"segment_id": ..., "name": ..., "member_count": ...})`). If helper returns `Page`/cursor rows struct with `segment_id`/`name`/`member_count` fields map fields accordingly (read the helper!). Fallback if helper signature hard to use: find another existing storage list fn (`grep "pub async fn" crates/storage/src/segments* crates/storage/src/dashboard.rs`) — use existing function, NO raw SQL in handler. Cap to 200 items. Wrap as `json!({"data": items})`.
- Render `"Dashboard/ConnectorSetup"` with `props!` containing:
  - `"provider" => provider` (`String`)
  - `"manifest" => manifest` (`Value`)
  - `"connection" => conn_json_opt.clone()`
  - `"flow" => flow_json_opt.clone()`
  - `"initial_connection" => conn_json_opt` (alias — same value)
  - `"initial_flow" => flow_json_opt` (alias — same value)
  - `"connections" => json!({"data": provider_conns})`
  - `"segments" => json!({"data": segment_items})` (`{"data": [...]}` PageList shape)
  - `"manifests" => json!(catalog::manifests())` (plain array of all 7 manifests for provider switcher)
  - `"env" => open_engage_connectors::providers::oauth::env_status()`
  - `"oauth_start_url" => oauth_url_value` where `oauth_url_value` = `json!(format!("/v1/connectors/oauth/{provider}/start"))` if provider in `["meta","google_ads","tiktok"]` else `Value::Null`
  - `"oauth_error" => q.get("oauth_error").cloned().map(Value::String).unwrap_or(Value::Null)`
  - `"segment_id" => q.get("segment_id").cloned().map(Value::String).unwrap_or(Value::Null)` (initial segment preselect when coming from Flows tab `segment_id` link)
  - `"session" => session_json(&session)`

### `connector_runs_index` → Inertia `"Dashboard/ConnectorRuns"` props (exact keys)
- `q = query_map(&request)`.
- Parse filters `flow_id`, `connection_id` optional Uuids (`filter(|s| !s.is_empty())` then `Uuid::parse_str().ok()`), `provider` optional non-empty string (if in `CONNECTOR_PROVIDERS` else None), `status` optional non-empty string (if in `DELIVERY_STATUSES` else None).
- Build `DeliveryFilter { flow_id, connection_id, provider: provider.clone(), status: status.clone(), limit: 50, cursor_created_at: None, cursor_delivery_id: None }`.
- `rows = dstore::list_deliveries(&svc.pool, &filter).await.unwrap_or_else(|_| Vec::new())` (log warn on Err).
- `stats = dstore::delivery_stats(&svc.pool).await` — on Err build zero stats struct explicitly (`dstore::DeliveryStats { delivered_24h: 0, failed_24h: 0, queued: 0, retrying: 0, needs_action: 0 }` — verify field names on disk).
- `next_cursor` computed same way as `list_deliveries` (limit 50).
- `connections = dstore::list_connections(&svc.pool).await.unwrap_or_default()` (or `unwrap_or_else(|_| Vec::new())`), `conns_map` built.
- `flows = dstore::list_flows(&svc.pool, None, None).await.unwrap_or_else(|_| Vec::new())`.
- Render `"Dashboard/ConnectorRuns"` with `props!`:
  - `"deliveries" => json!({"data": rows.iter().map(delivery_list_json).collect::<Vec<_>>(), "next_cursor": next_cursor})`
  - `"summary" => stats_json(&stats)`
  - `"flows" => json!({"data": flows.iter().map(|f| flow_json_with_map(f, &conns_map)).collect::<Vec<_>>()})`
  - `"connections" => json!({"data": connections.iter().map(conn_json).collect::<Vec<_>>()})`
  - `"filters" => json!({ "flow_id": flow_id.map(|u| u.to_string()).unwrap_or_default(), "connection_id": connection_id.map(|u| u.to_string()).unwrap_or_default(), "provider": provider.unwrap_or_default(), "status": status.unwrap_or_default() })` (all four strings, `""` when unset — TS type `string | null` accepts `string`!)
  - `"session" => session_json(&session)`

## Finish rules
- Do NOT run `cargo test` or full builds. One optional `cargo check -p openengage` at end — fix errors ONLY in your 3 files (ignore errors from parallel workers' WIP files). Ensure `dashboard/integrations.rs` inline tests are logically consistent with your pure functions.
- Run `rustfmt --edition 2021 apps/openengage/src/http/handlers/connectors/deliveries.rs apps/openengage/src/http/handlers/dashboard/integrations.rs apps/openengage/src/http/handlers/dashboard/connectors.rs`.
- Report in `worker_done`: props exact shapes emitted on each Inertia page, tests updated, check results.

Placement: this machine (local), local workspace shared with coordinator and swarm.

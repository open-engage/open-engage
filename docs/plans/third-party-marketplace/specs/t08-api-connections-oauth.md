# t08 — HTTP API: Connections CRUD/Test and OAuth start/callback

Worker **t08**. Implement third-party connection and OAuth HTTP handlers. `t01` already pre-created all submodules, route registrations, and `connectors/common.rs` helpers (`t01` finished before you started — read `t01`'s actual `common.rs` and `handlers/connectors.rs` first and use the helpers as they exist on disk!).

## Read first
1. `docs/plans/third-party-marketplace/CONTRACTS.md` — §5 (`t08` behavior details, common helpers, JSON shapes `conn_json`/`flow_json_with_map`) and §3 storage functions.
2. `docs/plans/third-party-marketplace/PLAN.md` — §7 API surface.
3. On-disk files:
   - `apps/openengage/src/http/handlers/connectors.rs` (exact inner function names & signatures expected, plus how `oauth_callback_handler` is registered)
   - `apps/openengage/src/http/handlers/connectors/common.rs` (`use super::common::*;` brings helpers — check what's exported so you don't shadow)
   - `apps/openengage/src/http/handlers/delivery/destinations.rs` (inner `Result<Response, Response>` handler style, `parse_json_body`/`body_bytes`, transactions)
   - `apps/openengage/src/http/handlers/webauthn_oidc.rs` lines 630–660 (`state` HMAC pattern + `302` redirect via `json_resp(json!({}), 302).with_status(302).with_header("location", ...)`)
   - `apps/openengage/src/services.rs` (`Services` fields: `svc.pool`, `svc.config.master_key` type — check `master_key` is `Vec<u8>` or `[u8]` and pass `&svc.config.master_key` to `encrypt_secret` / `encrypt_credentials_json`).
   - `crates/storage/src/delivery/connectors.rs` (exact signatures of `insert_connection`, `get_connection`, `update_connection`, `delete_connection_tx`, `touch_connection_test`, `list_flows`, `flow_tested_ok` — call them exactly).

## You may edit (ONLY these 2 files)
- `apps/openengage/src/http/handlers/connectors/connections.rs`
- `apps/openengage/src/http/handlers/connectors/oauth.rs`

Do NOT edit `handlers/connectors.rs`, `handlers/connectors/common.rs`, routes files, or any other file. Never use `.unwrap()`, `.expect()`, `panic!`, `todo!`. Never log credential values.

---

## `connections.rs` — inner handlers `pub(crate) async fn name(request: &Request) -> Result<Response, Response>` (exact names from `t01`)

Start each file body with `use super::common::*;` (`super` is `handlers::connectors` module, so `super::common` — if `connections.rs` is in `handlers/connectors/`, `super` IS `handlers::connectors` — verify on disk how `t01` declared module and `common` visibility; `use super::common::*;` or `use super::*; use super::common::*;`).

### `list_connections` (`Scope::Read`)
- `let _principal = authorize_scope(request, Scope::Read).await?;`
- `let svc = svc_or_internal().await?;`
- `let rows = dstore::list_connections(&svc.pool).await.map_err(|e| { tracing::warn!(error=%e, "connector list_connections failed"); internal() })?;`
- `Ok(json_resp(json!({"data": rows.iter().map(conn_json).collect::<Vec<_>>() }), 200))`.

### `get_connection_detail` (`Scope::Read`)
- `Scope::Read`, parse `connection_id` via `parse_uuid_route(request, "connection_id")?`.
- Fetch connection (`dstore::get_connection(&svc.pool, id)` → 404 `Err(prob(404, "not_found", "Not Found", "connection not found"))` if `None`).
- `flows = dstore::list_flows(&svc.pool, Some(id), None)`.
- Build `flow_json_with_map` map or `flows.iter().map(|f| flow_json(f, Some(&conn)))`.
- Return `200` `json!({"connection": conn_json(&conn), "flows": ...})`.

### `create_connection` (`Scope::Admin`)
- `authorize_scope(request, Scope::Admin)` → `principal`; `actor = actor_id_of(&principal)`.
- `obj = body_object(request)?`; `if let Some(p) = reject_unknown_fields(&obj, &["provider","name","auth_type","credentials","public_config"]) { return Err(p); }`.
- `provider`: string, must be in `dstore::CONNECTOR_PROVIDERS` else `Err(field_err("provider", "invalid_provider", "unsupported connector provider"))`.
- `name`: string trim 1..=200 chars (count chars via `.chars().count()` — pass trimmed `name` into `NewConnection`).
- `auth_type`: optional string in `["oauth","token","api_key","basic"]`; default: `"api_key"` for `google_analytics`, `mailchimp`, `hubspot` else `"token"`.
- `credentials`: `obj.get("credentials")` — call `validate_credentials_for(provider, creds_val)` (from `common.rs`) → on `Err(msg)` return `Err(field_err("credentials", "invalid_credentials", &msg))`. Never include credential values in error message (use only `msg` from validation which describes missing key names, not values).
- `public_config`: `obj.get("public_config").cloned().unwrap_or_else(|| json!({}))` — `validate_public_config(&pc)` → on `Err(msg)` return `Err(field_err("public_config", "invalid_public_config", &msg))`.
- Encrypt: `let (ct, nonce) = encrypt_credentials_json(&svc.config.master_key, &credentials).ok_or_else(internal)?;`
- Transaction: `let mut tx = svc.pool.begin().await.map_err(|_| internal())?;` → `dstore::insert_connection(&mut *tx, &dstore::NewConnection { provider, name, auth_type, credentials_ciphertext: ct, credentials_nonce: nonce, public_config: pc, created_by: Some(actor.clone()), initial_status: None })` → `audit_conn(&mut *tx, "connection.created", &actor, "connector_connection", &record.connection_id.to_string(), &json!({"provider": provider, "name": record.name})).await` (audit payload has NO secrets!) → `tx.commit()`.
- Return `Ok(json_resp(conn_json(&record), 201))` — verify `conn_json` top-level is the connection object itself (`flow`/`connection` key? CONTRACTS says `POST /v1/connectors/connections` → `201` `conn_json` — return `conn_json` directly so frontend `res.data.connection_id` works — yes return `conn_json` directly, and UI reads `data.connection_id`). Keep consistent with CONTRACTS §5.3 (`201` `conn_json`).

### `patch_connection` (`Scope::Admin`)
- `Scope::Admin`, id parse, existing `get_connection` (`404` if none).
- `obj = body_object`, `reject_unknown_fields(&obj, &["name","status","public_config","credentials"])` — ALSO allow `"public_config"` merge vs replace? CONTRACTS §5.3 says: client sends full desired `public_config` (replace when passed) — keep replace semantics for `public_config` (`validate_public_config` on it).
- `credentials` handling (**partial merge for rotation**):
  - If `credentials` key present in `obj`:
    - Validate it is a JSON object with 1..=20 keys whose values are strings (`validate` basic shape — do NOT require all provider required keys yet because we merge!).
    - Decrypt existing credentials: `let mut merged = decrypt_credentials_json(&svc.config.master_key, &existing).unwrap_or_else(|| json!({}));`
    - For each `(k, v)` in incoming credentials object: if `v` is a string and `v.trim().is_empty()` → skip empty string (UI sends only filled fields or empty strings — skipping empty strings prevents accidentally wiping secrets with blank form fields! Also support explicit clear? Keep skip-empty-strings rule — tokens/secrets never intentionally set to `""`). Else set `merged[k] = v.clone()`. Reject non-string values with `field_err`.
    - Call `validate_credentials_for(provider, &merged)` on merged result → `Err(msg)` → `field_err`.
    - Encrypt `merged` → `(new_ct, new_nonce)` → set `patch.credentials_ciphertext = Some(new_ct)`, `patch.credentials_nonce = Some(new_nonce)` (this bumps `secret_version` and resets test fields in `update_connection` — exactly what explicit rotation should do!).
- `status` if present: must be in `["connected","paused","needs_attention"]` (do not allow client setting `disconnected` via patch — delete handles removal; validate clear error otherwise). If `name` present: validate 1..=200 chars.
- Build `dstore::ConnectionPatch { name, status, public_config, credentials_ciphertext, credentials_nonce, health_detail: None }` → run `update_connection` + `audit_conn("connection.updated", ..., payload = json!({"fields": updated_field_names_array}))` in ONE tx → commit.
- Return `200` `conn_json(&updated)` (if `update_connection` returned `None` → 404).

### `delete_connection` (`Scope::Admin`)
- `Scope::Admin`, id parse, fetch existing (`404` if none).
- `q = query_map(request)`. `force = q.get("force").map(|s| s == "true" || s == "1").unwrap_or(false)`.
- If `!force && existing.active_flow_count > 0` → `Err(prob(409, "active_flows_exist", "Active flows exist", "Pause or remove active flows on this connection first, or confirm removal with force=true."))`.
- Begin tx → `dstore::delete_connection_tx(&mut *tx, id)` (cascades flows & deliveries via FK) → `audit_conn(&mut *tx, "connection.deleted", &actor, "connector_connection", &id.to_string(), &json!({"provider": existing.provider, "force": force}))` → commit.
- Return `Ok(json_resp(json!({"deleted": true}), 200))`.

### `test_connection` (`Scope::Admin`) — non-destructive
- `Scope::Admin`, id parse, `conn = get_connection` (`404` if none).
- `creds = decrypt_credentials_json(&svc.config.master_key, &conn).ok_or_else(internal)?`.
- `let t0 = std::time::Instant::now();`
- Call `providers::test_connection_for(&conn.provider, shared_client(), &conn.public_config, &creds).await`.
- On `Ok(out)`:
  - `ok = out.ok`, `latency = out.latency_ms.clamp(0, 600_000) as i32` (use measured `t0.elapsed().as_millis()` if `out.latency_ms` is 0 and you want — adapters already measure `latency_ms`, trust `out.latency_ms.max(1)`).
  - `status_after`: if `ok` → `"connected"` (clear `needs_attention` on successful test!), else if `conn.status == "needs_attention"` → `"needs_attention"` else `conn.status.clone()` (`"paused"` stays `"paused"` if manually paused — don't unpause manually paused connections on failed test; on passed test only move from `needs_attention` or `connected` to `"connected"` — if `conn.status == "paused"` and test passed keep `"paused"`! Rule: `status_after = if ok { if conn.status == "paused" { "paused" } else { "connected" } } else { conn.status.clone() }` — if `conn.status` was `"needs_attention"` and test failed → stays `"needs_attention"`; if `conn.status == "connected"` and test fails non-auth (e.g. customer_id typo config) → set `"needs_attention"`? Set `"needs_attention"` on failed test for visibility: `status_after = if ok { if conn.status == "paused" { "paused" } else { "connected" } } else { "needs_attention" }` — clear & intuitive: failed test marks needs attention; passed test restores connected unless manually paused!). Use that simple rule.
  - `new_creds_pair`: if `out.new_credentials` is Some `nc` → encrypt `encrypt_credentials_json(&svc.config.master_key, &nc)` → map `(ct, nonce)` → pass `as_ref().map(|(ct, n)| (ct.as_slice(), n.as_slice()))` into `touch_connection_test`. (Note `touch_connection_test` does NOT bump `secret_version` — OAuth refresh inside test shouldn't bump secret_version — good.)
  - `updated = dstore::touch_connection_test(&mut *tx, id, ok, latency, error_opt, status_after, new_creds_ref, None).await` (inside tx with `audit_conn("connection.test", &actor, "connector_connection", &id.to_string(), &json!({"ok": ok}))` — audit payload only `ok` bool, never `detail` which could contain provider text — `detail` is redacted by adapters anyway, still keep audit payload tiny).
  - Return `200` `json!({"ok": ok, "latency_ms": latency, "detail": detail_string, "provider_ref": out.provider_ref, "connection": conn_json(&updated_or_conn)})`.
- On `Err(e: providers::ProviderError)`:
  - `status_after = if e.is_auth_invalid() { "needs_attention" } else { "needs_attention" }` — same `"needs_attention"` on failed test (simple).
  - Call `touch_connection_test(&mut tx, id, false, 0, Some(&e.safe_message()), "needs_attention", None, None)` + `audit_conn` (`{"ok": false}`) in tx + commit.
  - Return `200` (HTTP 200 with `ok: false` — UI renders result card without toast error):
    `json!({"ok": false, "latency_ms": out_or_t0_ms, "detail": e.safe_message(), "status_code": e.status_code(), "error_kind": if e.is_auth_invalid() { "auth_invalid" } else if matches!(e, providers::ProviderError::Retryable { .. }) { "retryable" } else { "permanent" }, "connection": conn_json(&updated)})`.
- Ensure `latency_ms` on `Err` path = `t0.elapsed().as_millis().min(600_000) as i32` (not 0 — real measured ms!).

---

## `oauth.rs` — `oauth_start` inner fn and `oauth_callback_handler` plain handler

State token design (stateless HMAC-signed JSON payload):
- Payload JSON: `json!({"p": provider, "a": actor_id, "n": nonce_hex, "exp": exp_unix})` — serialized via `serde_json::to_vec`.
- HMAC: `use hmac::{Hmac, Mac}; use sha2::Sha256;` (`type HmacSha256 = Hmac<Sha256>;` — `hmac` and `sha2` in `apps/openengage/Cargo.toml`). `HmacSha256::new_from_slice(&svc.config.master_key)` (handle `Err` → internal error). `mac.update(&payload_bytes)`, `mac.finalize().into_bytes()`.
- Encoding: `use base64::Engine; use base64::engine::general_purpose::URL_SAFE_NO_PAD;` (`base64` in app deps). State string = `format!("{}.{}", URL_SAFE_NO_PAD.encode(&payload_bytes), URL_SAFE_NO_PAD.encode(mac_bytes))`.
- Verification on callback:
  - Split on `'.'` into exactly 2 parts (`let Some((p1, p2)) = state.split_once('.') else ...` and ensure no more `.` — `state.matches('.').count() == 1`).
  - Decode both with `URL_SAFE_NO_PAD.decode(...)` (`Result` handle with `match`/`ok_or`).
  - Recompute HMAC over decoded `payload_bytes` → compare 32-byte arrays in constant time using `subtle::ConstantTimeEq::ct_eq(&expected[..], &decoded_mac[..]).into()` (`subtle` in app deps — `use subtle::ConstantTimeEq;` and `bool::from(...)`). Never early-exit string equality on MAC.
  - Parse `payload_bytes` as JSON `Value`, extract `p` (`provider` must be in `["meta","google_ads","tiktok"]`), `a` (`actor_id` non-empty string), `exp` (`i64` — must be `>= Utc::now().timestamp()` else expired → reject).

Helpers inside `oauth.rs` (private):
- `fn sign_state(master_key: &[u8], provider: &str, actor_id: &str, now_ts: i64) -> Option<String>` — nonce from `rand::random::<[u8;16]>()` hex (`hex` crate in app deps — yes `hex = { workspace = true }` in `apps/openengage/Cargo.toml`), `exp = now_ts + 600` (10-minute window).
- `fn verify_state(master_key: &[u8], state: &str, now_ts: i64) -> Option<(String, String)>` → returns `Some((provider, actor_id))` on valid signature + expiry, `None` otherwise.
- `fn callback_url(request: &Request) -> String` → `format!("{}/integrations/oauth/callback", public_base_url(request))` (`public_base_url` from `common.rs` strips trailing `/` — ensure `public_base_url` has no trailing slash so no double `//integrations`).
- `fn redirect302(location: String) -> Response` → `json_resp(json!({}), 302).with_status(302).with_header("location", location)`.
- `fn setup_redirect(provider: Option<&str>, key: &str, val: &str) -> String` → builds `"/integrations/setup?..."` using `urlencode` from `common.rs` (from `super::common::*` — verify `urlencode` exported; if `common.rs` named it differently check on disk and use what's exported). Append `provider=` if Some (percent-encoded via `urlencode`) plus `key=urlencode(val)`. Never put `code`, `state`, or tokens in redirect URL!

### `oauth_start` (`pub(crate) async fn oauth_start(request: &Request) -> Result<Response, Response>`)
- `let principal = authorize_scope(request, Scope::Admin).await?;`
- `let svc = svc_or_internal().await?;`
- `provider = route_param(request, "provider")` — validate `matches!(provider, "meta" | "google_ads" | "tiktok")` else `Err(prob(404, "not_found", "Not Found", "unsupported OAuth provider"))`.
- `let Some((client_id, _secret)) = providers::oauth::oauth_client_creds(provider) else { return Err(field_err("provider", "oauth_not_configured", "OAuth app credentials are not configured on this server (set OPENENGAGE_* env vars) or use manual token entry.")); };`
- `redirect_uri = callback_url(request)`.
- `state = sign_state(&svc.config.master_key, provider, &actor_id_of(&principal), Utc::now().timestamp()).ok_or_else(internal)?`.
- `url = providers::oauth::build_authorize_url(provider, &client_id, &redirect_uri, &state).map_err(|_| internal())?`.
- Return `Ok(redirect302(url))`.

### `oauth_callback_handler` (`pub(crate) async fn oauth_callback_handler(request: Request) -> laravel::Result<Response>`)
Wrap inner `async fn callback_inner(request: &Request) -> Result<Response, Response>` and return `Ok(match callback_inner(&request).await { Ok(r) => r, Err(r) => r })`.
Inside `callback_inner`:
- `let svc = svc_or_internal().await?;`
- `q = query_map(request)`.
- If `q.get("error")` has non-empty string (`err_code`) → extract `provider` hint from state if `q.get("state")` decodable via `verify_state` (`provider_of_state_unverified` NOT needed — only verified state for `provider` param; fallback no provider param) → return `Ok(redirect302(setup_redirect(provider_opt, "oauth_error", &format!("OAuth authorization declined: {}", q.get("error_description").or(Some(err_code)).map(String::as_str).unwrap_or("cancelled")))))` — cap error text 160 chars and pass through `urlencode`.
- `state` = `q.get("state")` non-empty else return `Ok(redirect302("/integrations/setup?oauth_error=missing_state".into()))` (URL string literal safe).
- `let Some((provider, actor_id)) = verify_state(&svc.config.master_key, state, Utc::now().timestamp()) else { return Ok(redirect302("/integrations/setup?oauth_error=invalid_or_expired_state".into())); };`
- `code` = `q.get("code")` (or `q.get("auth_code")` — TikTok returns `auth_code` per docs; Meta/Google return `code` — accept `q.get("code").or_else(|| q.get("auth_code"))` filter non-empty). If missing → redirect to `setup_redirect(Some(&provider), "oauth_error", "missing_authorization_code")`.
- `redirect_uri = callback_url(request)`.
- `let (creds, pub_cfg) = match providers::oauth::exchange_code(shared_client(), &provider, code, &redirect_uri).await { Ok(v) => v, Err(e) => return Ok(redirect302(setup_redirect(Some(&provider), "oauth_error", &e.safe_message()))), };`
  - `e.safe_message()` already redacted of secrets — pass through `urlencode` in `setup_redirect`, cap `setup_redirect` error string to 300 chars before encoding.
- `let Some((ct, nonce)) = encrypt_credentials_json(&svc.config.master_key, &creds) else { return Ok(redirect302(setup_redirect(Some(&provider), "oauth_error", "token_encryption_failed"))); };`
- Friendly unique name: `format!("{} OAuth {}", provider_label(&provider), &Uuid::now_v7().simple().to_string()[..8])` (`&s[..8]` on ASCII simple hex UUID is safe).
- Begin tx → `record = dstore::insert_connection(&mut *tx, &dstore::NewConnection { provider: provider.clone(), name, auth_type: "oauth".into(), credentials_ciphertext: ct, credentials_nonce: nonce, public_config: pub_cfg, created_by: Some(actor_id), initial_status: Some("connected") })` → `audit_conn(&mut *tx, "oauth.connected", &actor_id_for_audit, "connector_connection", &record.connection_id.to_string(), &json!({"provider": provider}))` (save actor_id clone before moving into NewConnection) → commit. If DB insert fails (`Err`) → redirect with `oauth_error=connection_save_failed` (don't return 500 JSON page mid-OAuth redirect — redirect back to wizard with error banner!).
- Success → `Ok(redirect302(format!("/integrations/setup?provider={}&connection_id={}", urlencode(&provider), record.connection_id)))`.

## Self-check & finish
- Never log `state`, `code`, or `credentials`. Never return secrets in JSON.
- Optional `#[cfg(test)] mod tests` inside `oauth.rs` testing `sign_state`/`verify_state` roundtrip, tampered payload rejection, expired `exp` rejection (`now_ts` param makes expiry testable without sleeping — pass `now_ts` into sign too or sign at fixed `now_ts` — design `sign_state(master_key, provider, actor_id, now_ts)` taking `now_ts` parameter so tests pass fixed timestamps! Good — make `sign_state` take `now_ts: i64` and `oauth_start` pass `Utc::now().timestamp()`). Write tests, do NOT run `cargo test`.
- Do NOT run `cargo test` or full builds. One optional `cargo check -p openengage` at end — fix errors ONLY in your 2 files (ignore other modules' WIP errors from parallel workers).
- Run `rustfmt --edition 2021 apps/openengage/src/http/handlers/connectors/connections.rs apps/openengage/src/http/handlers/connectors/oauth.rs`.
- Report summary in `worker_done`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

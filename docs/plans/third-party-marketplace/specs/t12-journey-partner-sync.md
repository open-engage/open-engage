# t12 — Journey `partner_sync` node (Braze-style Audience Sync canvas step)

Worker **t12**. Add a real third-party **Audience Sync** action node (`type: "partner_sync"`) to journeys: validation at publish, execution on journey runs, and authoring UI in the journey builder. `t01` added `open_engage_storage::delivery::enqueue_partner_sync_for_run` and `audience_flow_exists` (full storage functions in `crates/storage/src/delivery/connectors.rs`).

## Read first
1. `docs/plans/third-party-marketplace/PLAN.md` — §5/§6 `partner_sync` node behavior (Braze Canvas Audience Sync step inspiration from Context7 research).
2. `docs/plans/third-party-marketplace/CONTRACTS.md` — §3 item 36 (`enqueue_partner_sync_for_run` and `audience_flow_exists` signatures — READ `crates/storage/src/delivery/connectors.rs` on disk to verify exact argument order and return types before calling!).
3. Journey engine & UI files (read all places `"webhook"` appears as a node type so `partner_sync` is handled everywhere a non-template action node is handled):
   - `crates/engine/src/journeys/definitions.rs` (`NODE_TYPES` const around line 20–32, `required_labels` around line 35, node config validation around line 250–345 — notice `"webhook"` branch checks `destination_id` via `store::destination_exists`; check what `store` alias refers to at top of `definitions.rs` — use fully-qualified `open_engage_storage::delivery::audience_flow_exists(pool, id)` to avoid any alias confusion!)
   - `crates/engine/src/journeys/transitions.rs` (around lines 300–405 — `"webhook"` branch advances to `next_node(&def, &current, "next")`, marks run failed on error via `store::set_run_state(..., "failed", ...)`; check exact variables in scope: `pool`, `run` (`run.run_id`, `run.journey_id`, `run.user_id`, `run.journey_version`), `lease` — verify variable name/type of `lease` in that scope — `Uuid` vs `Option<Uuid>` — read the enclosing function signature and webhook block carefully, `current` (node id string), `context`).
   - Grep `rg -n '"webhook"' crates/engine/src/journeys apps/openengage/resources/js` to find EVERY match site for node type `"webhook"` (including node capability/feature checks, compiler/validation helpers, journey tests helpers if listing node types, frontend node palette, node labels, node config inspector, edge rules). Handle `partner_sync` alongside `"webhook"` in every place where immediate action nodes belong — except places specific to webhook payload rendering (`payload` body) or template selection (`send_email` etc. have `template_id`, `partner_sync` does NOT use templates or `destination_id` — it uses `flow_id`).

## You may edit (STRICT — ONLY these files)
- Under `crates/engine/src/journeys/` (backend journey module is exclusively yours — no other worker touches this directory):
  - `crates/engine/src/journeys/definitions.rs`
  - `crates/engine/src/journeys/transitions.rs`
  - `crates/engine/src/journeys/tests.rs` (optional — add/adjust pure or DB test cases only if you want coverage for later test run; do NOT break existing tests!)
  - Any other `.rs` file inside `crates/engine/src/journeys/` ONLY IF your grep shows `"webhook"` node-type matching there that `partner_sync` must mirror (verify necessity first!).
- Frontend journey builder files (ONLY these 4):
  - `apps/openengage/resources/js/lib/journeyGraph.ts`
  - `apps/openengage/resources/js/lib/journeyGraph.test.ts`
  - `apps/openengage/resources/js/pages/Dashboard/JourneyDetail.tsx`
  - `apps/openengage/resources/js/components/journeys/JourneyCanvas.tsx` (only if node palette/labels/inspector live here — read where node type lists and config forms actually live; if inspector form lives in another component under `components/journeys/` — e.g. a node-inspector component — grep for `'webhook'` in `apps/openengage/resources/js/components/journeys/` and if found in ONE specific inspector file, you MAY also edit that single journey node inspector file under `components/journeys/`, but NO other files outside `components/journeys/`! List every extra file you edit in your `worker_done` report).

Do NOT edit `crates/engine/src/connectors*`, `crates/storage/`, `apps/openengage/src/`, `lib/navigation.ts`, `Integrations.tsx`, `Journeys.tsx` (list page — only touch `JourneyDetail.tsx`), or `Cargo.toml`/`package.json`. Preserve all pre-existing uncommitted changes in these files (`definitions.rs` or frontend journey files may have uncommitted work — read before editing and make targeted minimal edits, never rewrite whole files blindly!). Never `git checkout`/`git reset`.

## Node specification: `type: "partner_sync"`

Graph JSON node shape (mirrors `webhook` node flat config fields — notice `"webhook"` node reads `node.get("destination_id")` and `node.get("payload")` at top level of node object, not nested under `config` — verify in `definitions.rs` and `transitions.rs` and store `partner_sync` fields the same way, at top level of node object!):
- `type`: `"partner_sync"`
- `flow_id`: string UUID of a `delivery.connector_flows` row with `kind = 'audience_sync'`
- `op`: `"add"` (default) or `"remove"` — membership action on the partner audience for the user reaching this step
- `on_error` (or `on_missing_flow` — pick ONE field name and use it consistently in validation, engine and UI: use **`on_error`**, values `"continue"` (default — skip sync if flow inactive/missing and continue journey) or `"fail"` (fail run step like failed webhook)) — pass `on_missing_flow` argument to storage = `"continue"` when `node["on_error"] == "continue"` or absent/default, else `"fail"` when `"fail"`.

### Backend validation (`definitions.rs`)
- Add `"partner_sync"` to `NODE_TYPES` list (keep all existing entries).
- `required_labels(node)`: include `"partner_sync"` in the same arm as `"webhook"` / `"update_attribute"` → `vec!["next".to_string()]` (immediate action node with single `next` outgoing edge).
- Config validation branch `"partner_sync" => { ... }` (mirror `"webhook"` branch placement and error style `errors.push(fe(&format!("{base}.flow_id"), "journey_invalid_node", "..."))` — read `fe` and existing `field_err` helper names in `definitions.rs`):
  - Parse `flow_id` string into `Uuid` — invalid/missing → push field error `journey_invalid_node` with clear message `"flow_id must be an active audience_sync flow ID (create an audience sync flow under Integrations first)"`.
  - Valid Uuid → call `open_engage_storage::delivery::audience_flow_exists(pool, id).await.unwrap_or(false)` — verify `audience_flow_exists(pool: &PgPool, id: Uuid) -> Result<bool>` arg types on disk — if false push field error on `{base}.flow_id` (`"journey_invalid_node"`, `"audience sync flow not found — select an existing audience_sync flow from Integrations"`). Also check flow is `active`? `audience_flow_exists` checks `kind='audience_sync'`; also check `status='active'` — add storage call? Do NOT edit storage; use `audience_flow_exists` for existence at publish time (or also fetch via `open_engage_storage::delivery::get_flow(pool, id)` — `get_flow` returns `FlowRecord` with `.status` and `.kind` — use `open_engage_storage::delivery::get_flow(pool, id).await.ok().flatten()` and require `f.kind == "audience_sync"` — allowing publish when flow exists even if paused or requiring active? Webhook requires `destination_exists` — check what `destination_exists` checks (`status` active?) — mirror `webhook` strictness: require flow exists with `kind == "audience_sync"`; also allow `status == "active"` OR warn? Keep deterministic: require `kind == "audience_sync"` (active requirement checked at runtime with `on_error` handling) — or require active too for safety so journeys don't publish pointing at dead flows — choose requiring `kind == "audience_sync"` AND `status == "active"` if `webhook` destination check requires active destination (read `destination_exists` SQL in storage to match convention!).
  - `op` if present must be `"add"` or `"remove"` (else push field error `{base}.op` `"op must be add or remove"`).
  - `on_error` if present must be `"continue"` or `"fail"` (else field error `{base}.on_error`).

### Backend execution (`transitions.rs` and any other engine runtime dispatch site)
- Mirror `"webhook"` branch structure (`"partner_sync" => { ... }`):
  - Read `flow_id` parsed Uuid; if invalid → fail run step via `store::set_run_state(..., "failed", Some(&current), Some(context), Some("partner_sync_error"))` (mirror exact args of nearby `webhook` failure `set_run_state` call — copy its exact parameter list!).
  - `op` = `node.get("op").and_then(Value::as_str).unwrap_or("add")` (`"remove"` or `"add"`).
  - `on_missing_flow` = if `node.get("on_error").and_then(Value::as_str) == Some("fail")` { `"fail"` } else { `"continue"` }.
  - Call `open_engage_storage::delivery::enqueue_partner_sync_for_run(pool, run.run_id, lease_id_val, run.journey_id, &run.user_id, &current, flow_id, op, on_missing_flow).await` — check `lease` variable in scope in `transitions.rs` (`set_run_state` nearby used `Some(lease)` so `lease` is `Uuid` — pass `lease` directly if `lease: Uuid`, or `lease_id` var name read from code). Also verify `pool` variable type in `transitions.rs` (`&PgPool` or `&sqlx::PgPool` — pass as-is).
    - `Ok(())` → advance `current = next_node(&def, &current, "next")` with exact same `None` handling as `webhook` branch after enqueue (copy webhook's `next_node` None branch verbatim so missing `next` edge behaves identically!).
    - `Err(open_engage_storage::StorageError::Conflict(_))` (lease lost) → return `Err(EngineError::Storage(e))` or same error handling as `enqueue_webhook_node` `Err(e)` arm — copy webhook's exact `Err` arms so lease-lost conflicts propagate identically to webhook node!
    - `Err(open_engage_storage::StorageError::NotFound(_))` (flow inactive and `on_error == "fail"`) → mark run failed with reason `"partner_sync_flow_inactive"` and return `Ok(())` (exact mirror of webhook's `set_run_state(..., "failed", ..., Some("webhook_error"))` pattern).
  - Also check if journeys engine has another match on node types for progress logging/exit/dwell/reporting — mirror `"webhook"` there via your grep across `crates/engine/src/journeys/`.

## Frontend authoring UI
Read `apps/openengage/resources/js/lib/journeyGraph.ts` and how `webhook` nodes are created, validated, labeled and edited in `JourneyDetail.tsx` / `JourneyCanvas.tsx` (and any inspector component found by grep):
- Add `partner_sync` to node type definitions/unions/defaults in `journeyGraph.ts` (mirror `webhook` node defaults: `{ type: 'partner_sync', flow_id: '', op: 'add', on_error: 'continue' }`, label `"Partner Sync"` or `"Audience sync"`, `next` edge requirement if `journeyGraph.ts` has edge rule maps — check `journeyGraph.test.ts` expectations and update/add tests for `partner_sync` — write vitest tests in `journeyGraph.test.ts` following existing test style, do NOT run vitest!).
- Palette / node picker in `JourneyDetail.tsx` (or canvas component): add `"Audience sync (partner)"` option so user can insert a `partner_sync` node from the same place `"webhook"` is inserted.
- Node configuration form (where `webhook` node edits `destination_id` / `payload`):
  - For `partner_sync` nodes show:
    - Flow selector `<select>` loading `audience_sync` flows: fetch via `apiGet('/v1/connectors/flows', { quiet: true })` on mount (or when editing a `partner_sync` node — simple `useEffect` in component with cleanup/ignore flag) filtering `flows` to `kind === 'audience_sync'` (`res.data?.data ?? []`), options `"{flow.name} ({flow.provider}) — {flow.status}"` (`value={flow.flow_id}`); include current `flow_id` as fallback option if not in loaded list so existing saved flow_id never disappears. While loading show `"Loading audience sync flows…"` muted hint. If fetch fails or list empty show hint with link `<Link href="/integrations?tab=flows">Create an audience sync flow in Integrations</Link>` (use `Link` from `@inertiajs/react` or `router.visit` — match page imports).
    - `Membership action` `<select>`: `add` → `"Add user to audience"`, `remove` → `"Remove user from audience"`.
    - `If flow is inactive or missing` `<select>` (`target` field `on_error`): `continue` → `"Skip sync and continue journey"`, `fail` → `"Fail journey run at this step"`.
    - Short help text: `"Adds or removes the user in the selected third-party audience flow using its tested target mapping. Delivery runs asynchronously via PostgreSQL jobs."`
  - Ensure saving/serializing node config includes `flow_id`, `op`, `on_error` for `partner_sync` and does NOT require `template_id`/`destination_id` (check `JourneyDetail.tsx` node serialization/validation before save — wherever `webhook` gets special-cased without `template_id`, include `partner_sync` in that non-template list!). Grep `JourneyDetail.tsx` for `webhook` and `template_id` to find every branch that would otherwise reject a node without `template_id` — critical catch: many builders validate `if (!node.template_id) error` for send nodes, or only skip `template_id` requirement for `['webhook', 'wait_duration', ...]` — find that allowlist and add `'partner_sync'`!

## Rules & finish
- No `.unwrap()`, `.expect()`, `panic!`, `todo!` in Rust. Never log PII/secrets.
- Do NOT run `cargo test` or `vitest` (tests run after all waves). One optional `cargo check -p open-engage-engine` at end — fix ONLY errors in your owned files (`crates/engine/src/journeys/*`); ignore other workers' WIP files.
- Run `rustfmt --edition 2021 --config skip_children=true` on the backend Rust files you edited.
- Report in `worker_done`: exact files edited (full paths), node fields & semantics, where `template_id` non-requirement was registered, tests added/updated in `journeyGraph.test.ts`.

Placement: this machine (local), local workspace shared with coordinator and swarm.

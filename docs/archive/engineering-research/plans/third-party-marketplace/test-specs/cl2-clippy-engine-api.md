# cl2 — Clippy cleanup for engine connectors runtime and HTTP/Inertia connector handlers

You are Worker **cl2** in a cleanup swarm (`cargo test --workspace` currently passes 308/308). Your job: make `cargo clippy` emit **ZERO warnings for YOUR owned files**, without changing runtime behavior and without touching files outside your list.

## You may edit (STRICT — ONLY these files)
- `crates/engine/src/connectors.rs` and `crates/engine/src/connectors/` (`pii.rs`, `runtime.rs`, `snapshot.rs`, `worker.rs`)
- `apps/openengage/src/http/handlers/connectors.rs`
- Files inside `apps/openengage/src/http/handlers/connectors/` (`common.rs`, `catalog.rs`, `connections.rs`, `deliveries.rs`, `flows.rs`, `oauth.rs`)
- `apps/openengage/src/http/handlers/dashboard/connectors.rs`
- `apps/openengage/src/http/handlers/dashboard/integrations.rs`

Do NOT edit any other file (never `crates/engine/src/lib.rs`, `app.rs`, `Cargo.toml`, tests under `tests/`, or frontend files). Do NOT run `cargo clippy --fix` blindly because it rewrites files outside your list and other parallel work — read `cargo clippy` warnings and apply targeted `edit`s ONLY to your owned files. Never `git checkout`/`git reset`.

## Known warnings in your files (run fresh clippy for full current list)
- Many `needless_borrow` ("deref which would be done by auto-deref" — `&mut *tx` → `tx` or similar — verify borrow/move semantics compile before keeping change!)
- `crates/engine/src/connectors/runtime.rs`: function `too_many_arguments` (8/7) — do NOT change the function's public/caller signature if callers call it positionally; you MAY add `#[allow(clippy::too_many_arguments)]` on that single private function with a one-line why comment (allowed exception), or group only internal helper params if both caller and callee are inside your owned files.
- `flows.rs`: 5 `collapsible_if`, 1 `match` like `matches!`, 1 `if` collapsible into outer `match` — apply clippy's exact collapse suggestions carefully preserving short-circuit logic.
- `dashboard/connectors.rs`: collapsible `if` — apply carefully.
- **`oauth.rs`: "this assertion is always `false`"** — inspect this test assertion carefully! If a test assertion is tautological/wrong (e.g. comparing a value to itself or inverted boolean condition), fix the TEST to assert the REAL intended behavior (e.g. distinct states differ, or tampered token rejected while valid token accepted). If it is in non-test code, investigate and fix root cause. Run `cargo test -p openengage --lib http::handlers::connectors` to verify OAuth unit tests genuinely pass with the corrected assertion.

## Rules
- Preserve public function signatures and runtime behavior 100%. Only use targeted `#[allow(clippy::too_many_arguments)]` where signature change isn't warranted; otherwise fix code cleanly, never blanket `#[allow]` at module top.
- Never introduce `.unwrap()`, `.expect()`, `panic!`.
- Another cleanup worker (`cl1`) works concurrently on connectors/storage crates and runs cargo — cargo build lock serializes builds; be patient, never kill cargo.

## Verify before finishing
1. `cargo clippy -p open-engage-engine -p openengage --all-targets 2>&1 | grep -E "warning|error|-->"` — verify ZERO warnings point to any file in YOUR owned list above (warnings in `journeys/`, `delivery/`, `handlers/other` pre-existing files are NOT yours — do not touch them).
2. Run:
   - `OPENENGAGE_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:28771/postgres' OPENENGAGE_DB_MAX_CONNECTIONS=4 cargo test -p open-engage-engine --lib connectors` → passes (4 tests).
   - `cargo test -p openengage --lib` → passes (50 tests).
3. Run `rustfmt --edition 2021 --config skip_children=true` on edited Rust files (with `skip_children=true` so module roots like `handlers/connectors.rs` don't cascade into other files).
4. Report in `worker_done`: files edited, remaining clippy warnings in owned files (must be 0), exact test results, and what you did for the `oauth.rs` tautological assertion warning.

Placement: this machine (local), local workspace shared with coordinator and swarm.

Extra note on `oauth.rs:263` `assert!(false, "sign_state returned None")`: replace with `assert!(opt.is_some(), "sign_state returned None"); let Some(s) = opt else { return; };` (do NOT use `panic!` or `unreachable!` — `clippy::panic` is deny in this workspace, and do NOT use `unwrap`/`expect`).

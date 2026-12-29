# cl1 — Clippy cleanup for provider adapters & storage connectors module

You are Worker **cl1** in a cleanup swarm (testing phase complete: `cargo test --workspace` passes 308/308). Your job: make `cargo clippy` emit **ZERO warnings for YOUR owned files**, without changing runtime behavior and without touching any file outside your list.

## You may edit (STRICT — ONLY these files)
- Files inside `crates/connectors/src/providers/` (`common.rs`, `oauth.rs`, `meta.rs`, `google_ads.rs`, `tiktok.rs`, `ga4.rs`, `slack.rs`, `hubspot.rs`, `mailchimp.rs`, `mod.rs`)
- `crates/storage/src/delivery/connectors.rs`

Do NOT edit any other file (do NOT edit `crates/connectors/src/webhooks.rs`, `ses.rs`, `twilio.rs`, `push.rs`, `lib.rs` or `Cargo.toml`). Do NOT run `cargo clippy --fix` blindly because it would also rewrite files outside your list or other workers' files — instead run `cargo clippy` to read warnings and apply targeted `edit` changes ONLY to your owned files. Never run `git checkout`/`git reset` or touch uncommitted changes outside your files.

## Known warning classes in your files (from last clippy run — run fresh to see all)
- `needless_borrow` ("deref which would be done by auto-deref" — e.g. `&mut *conn` passed where `conn`/`tx` expected — check type before removing so `FnMut`/move semantics still compile!)
- `common.rs`: `chunks_exact` with constant chunk size (`chunk_size` / `as_chunks` suggestion — apply exact clippy suggestion carefully so slice lengths identical), `let...else` may be rewritten with `?`
- `tiktok.rs`: single-pattern `match` → `if let`
- `google_ads.rs`: elidable lifetime `'a` and `.iter().cloned().collect()` on slice → `.to_vec()`
- `hubspot.rs`: `if` with identical blocks (combine condition with `||` preserving short-circuit safety — check blocks truly identical!), `.enumerate()` index unused (use `.iter()`)
- `mailchimp.rs`: `if` with identical blocks
- `storage/src/delivery/connectors.rs`: inspect and fix its warnings in that file only.

## Rules
- Preserve behavior and public signatures 100% (other workers/coordinator tests depend on exact signatures!). Never silence warnings with broad `#[allow(...)]` unless there is no clean fix (e.g. `clippy::too_many_arguments` on a required-signature function may be `#[allow(clippy::too_many_arguments)]` on that single function with a brief comment why).
- Clippy `unwrap_used`/`expect_used`/`panic` are denied — do not introduce them.
- Another cleanup worker (`cl2`) is working concurrently on engine/apps files and running cargo — cargo's build lock will serialize your `cargo clippy` runs. Be patient and never kill cargo.

## Verify before finishing
Run:
1. `OPENENGAGE_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:28771/postgres' cargo clippy -p open-engage-connectors -p open-engage-storage --all-targets 2>&1 | grep -E "warning|error|--> "` — verify ZERO warnings point to any file inside `crates/connectors/src/providers/` or `crates/storage/src/delivery/connectors.rs` (warnings in pre-existing `webhooks.rs`/`ses.rs` etc. are NOT yours — leave them!).
2. `cargo test -p open-engage-connectors --lib` and `OPENENGAGE_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:28771/postgres' cargo test -p open-engage-storage --lib` — both pass 100% (65 connectors tests, 5 storage tests).
3. Run `rustfmt --edition 2021` on only the files you edited.
4. Report in `worker_done`: files edited, clippy warnings remaining in your files (must be 0), test result lines.

Placement: this machine (local), local workspace shared with coordinator and swarm.

Extra note: `meta.rs` line ~1418 has `assert!(false, "expected a built CAPI event")` inside a `#[cfg(test)]` test `let ... else` branch. Do NOT use `panic!`/`unreachable!` (workspace `clippy::panic` denies them) and do NOT leave `assert!(false)` (`assertions_on_constants` warn). Replace with: `assert!(opt.is_some(), "expected a built CAPI event"); let Some(val) = opt else { return; };` (same pattern for any other `assert!(false, ...)` in your owned test modules). Also `meta.rs` is in `crates/connectors/src/providers/` (your scope).

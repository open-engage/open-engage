# Agent build-efficiency instructions

This repository is developed on machines with limited disk (~256 GB). Treat
developer productivity and disk consumption as first-class requirements.

## Default workflow (mandatory)

- Use `scripts/dev.sh` for Cargo commands; it defaults `CARGO_TARGET_DIR` to a
  shared per-user cache (`~/.cache/openengage/cargo-target`) so worktrees and
  checkouts reuse compiled dependencies. Do not create new uncontrolled
  `target/` directories inside worktrees.
- For routine API, dashboard, integration and UI work run package-scoped fast
  checks, not workspace builds:
  - `scripts/dev.sh check` (openengage core: no analytics/search heavy features)
  - `scripts/dev.sh check-crate <crate>` (one crate)
  - `scripts/dev.sh test <crate> <filter>` / `scripts/dev.sh test-lib <crate>`
  - `scripts/dev.sh web-test` / `scripts/dev.sh web-typecheck`
- Use `scripts/dev.sh check-full` or `cargo test --workspace` only when changing
  shared contracts/features, before a PR merge, or when explicitly requested.
- Avoid release/dist builds (`scripts/dev.sh release|dist`) and Docker rebuilds
  unless the task needs them; prefer `cargo check` and dev builds. Dev default
  profile uses `debug = 0` for fast builds; use `--profile dev-symbols` when
  debug symbols are needed.
- Never run `cargo fmt --all`/`cargo clippy --workspace --all-targets` casually
  as a substitute for targeted checks; use `scripts/dev.sh` targeted commands.
- Keep heavy dependencies isolated: analytics/DataFusion and search are
  optional features (`analytics`, `search`); default production/CI builds keep
  full features, fast dev checks use `--no-default-features`.

## Disk hygiene

- Inspect first: `scripts/dev.sh disk`.
- Bounded/safe cleanup only: `scripts/dev.sh clean-incremental` (incremental
  cache), `scripts/dev.sh clean-docker-cache` (builder cache only, never
  volumes), `scripts/dev.sh clean-target` (current checkout build artifacts).
- Never delete source files, uncommitted changes, `node_modules` needed by the
  task, PostgreSQL volumes, exports or unrelated projects.
- New worktrees: run `scripts/dev.sh share-target` (or `link-all-worktrees`) so
  their `target/` symlinks to the shared cache. Existing non-empty local
  targets are not discarded automatically.
- Keep Docker build context small (`.dockerignore`); use multi-stage builds and
  BuildKit cache mounts; avoid retaining large build caches indefinitely.

## Verification expectations

- Report exact commands run and results; do not claim tests/builds that were not
  run. Prefer targeted tests for iteration, final combined checks before PR.

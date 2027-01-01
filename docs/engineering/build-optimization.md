# Build performance and disk efficiency (2027-01-01)

Goal: keep the repository sustainable on a 256 GB developer machine and in
agent worktrees. Measurements below are from this machine (Apple Silicon
macOS, 8 logical CPUs, 16 GiB RAM, Rust 1.100.1, PostgreSQL 18 disposable only
for tests). Baseline = branch state before this optimization pass; Optimized =
same source with the profiles/config/commands described here.

## Baseline measurements (before)

| Measurement | Baseline result |
| --- | ---: |
| Clean dev build `cargo build -p openengage` (all 5 bins, default dev profile) | 164.96 s, target 7.8 GB, 5 × 484 MB binaries |
| Incremental rebuild after touching `apps/openengage/src/lib.rs` | 15.63 s (relinks 5 binaries) |
| Clean engine test compile `cargo test -p open-engage-engine --tests --no-run` | 142.15 s, target 7.5 GB (1.0 GB incremental cache) |
| Clean release build `cargo build --release -p openengage` (all 5 bins, thin LTO) | still linking the 2nd of 5 binaries after 14m06s; stopped to avoid disk/time blow-up |
| Docker image / BuildKit cache | pre-existing `open-engage-app:latest` image 246,071,455 bytes (built 2026-12-31 from older source, 64.5 MB binary); cold build of the old Dockerfile was not run (expected >20 min and large context) |
| Workspace test target directory with baseline config | up to ~21.5–40 GB on disk during verification |

Baseline issues found:
- Default dev profile kept `line-tables-only` debug info for workspace crates
  and 5 identical 484 MB binaries linked on every app change.
- `cargo build -p openengage` built all five binaries (only `openengage` is
  needed for the server/Docker image); dev commands were not package/bin scoped.
- `engine` and `app` always compiled DataFusion/Arrow (analytics) and search
  code even for routine API/dashboard/integration work.
- No shared Cargo target cache across worktrees; each checkout/worktree could
  create its own multi-GB `target/`.
- Dockerfile copied all sources before building, had no BuildKit cache mounts,
  built every binary (`cargo build --release -p openengage`), ran as root and
  carried a larger build context.
- CI workflows had no Rust dependency cache; every job rebuilt all crates.
- 53 duplicate crate versions existed (44 reviewed baseline in
  `scripts/check-dependencies.sh`); the guard was already failing on the
  pre-optimization branch (`53 > 44`) and flagged `testkit`'s own bin as a
  production testkit import.
- Dependency feature minimization opportunities: analytics/search are optional
  for routine builds; production default remains full features.

## Optimizations implemented

### Cargo profiles (root `Cargo.toml`)
- `dev`: `debug = 0`, `incremental = true` (fast iteration, small target);
  `dev-symbols` restores `line-tables-only` for debugging; dependencies never
  carry debug info in dev.
- `test`: explicit `opt-level = 0`, `debug = 0`, `incremental = true`,
  `package."*".debug = false`.
- `release`: `opt-level = 3`, `lto = "thin"`, `codegen-units = 16`,
  `incremental = false`, `strip = "symbols"`, `debug = 0` (panic strategy
  kept at the default `unwind`); `release-fast` for faster non-LTO release
  iteration.
- `dist`: minimal production profile `lto = "fat"`, `codegen-units = 1`,
  `strip = "symbols"`, `debug = 0`, `incremental = false` for smallest binary.
- `bench`: no debug info, incremental off.

### Heavy dependency isolation (features)
- `open-engage-engine`: `analytics` and `search` are optional features
  (`default = ["full"]`, `full = ["analytics", "search"]`); default production
  behavior unchanged. Columnar segment evaluation compiles only with
  `analytics`; search segment service compiles only with `search`.
- `openengage` app: `default = ["full"]` with `full = ["analytics", "search"]`;
  analytics endpoint/service and arrow-json are gated behind `analytics`;
  search endpoint is gated behind `search`. Fast dev checks use
  `cargo check -p openengage --no-default-features --lib --bins`, avoiding
  DataFusion/Arrow analytics compilation for API/dashboard/integration work;
  production/Docker/CI use default full features.
- Storage/domain/search crate boundaries unchanged (storage remains core for
  SQL/repositories/blocks; further storage compaction feature split tracked as
  follow-up).

### Dependency resolution
- Aligned low-risk duplicate versions: workspace `reqwest 0.12 -> 0.13`
  (`rustls`, `json`, `http2`, `form`), `aes-gcm 0.10 -> 0.11`,
  `hmac 0.12 -> 0.13`, `sha2 0.10 -> 0.11`, `sha1 0.10 -> 0.11`,
  `base64 0.22 -> 0.23`; duplicate crate names dropped from 53 to 43 and the
  reviewed guard baseline was updated in `scripts/check-dependencies.sh`.
- Kept workspace features minimal (`sqlx` postgres/tokio/rustls, `reqwest`
  rustls/no default, `chrono` no default, `datafusion` sql-only).

### Shared target cache, agent worktrees and disk hygiene
- `scripts/dev.sh` exports `CARGO_TARGET_DIR` to
  `${XDG_CACHE_HOME:-$HOME/.cache}/openengage/cargo-target` (override with
  `OPENENGAGE_SHARED_TARGET`, `OPENENGAGE_LOCAL_TARGET=1` for local target).
- `scripts/share-target.sh` safely symlinks worktree `target/` to the shared
  cache (migrates only when shared cache is empty; never deletes source/data).
- `scripts/clean-build.sh` provides `report`, incremental-cache cleanup,
  current-checkout target cleanup (never shared cache), and bounded Docker
  builder cache pruning (8 GB/7-day retention; never volumes).
- `AGENTS.md` persists rules for agents to use package-scoped scripts, avoid
  full workspace/release/Docker builds by default, and respect disk hygiene.

### Docker and CI
- Multi-stage Dockerfile with BuildKit cache mounts for Cargo registry and
  `/src/target`, release build only `--bin openengage`, `lld` linking, stripped
  runtime binary, non-root runtime user, minimal Debian slim + CA certs, and
  explicit `OPENENGAGE_EXPORT_DIR` ownership.
- Expanded `.dockerignore` to exclude docs/benchmarks/tests/other SDKs and
  build outputs from the Docker context.
- CI workflows use `Swatinem/rust-cache@v2` and `CARGO_INCREMENTAL=0` to cap
  cache size and reuse compiled dependencies.

## Optimized measurements (after)

All builds below used fresh `CARGO_TARGET_DIR` directories except where noted,
with current uncommitted optimization changes.

| Measurement | Optimized result | Delta vs baseline |
| --- | ---: | --- |
| Fast dev build `cargo build -p openengage --no-default-features --bin openengage` | 91.35 s, target 2.4 GB, binary 196 MB | 164.96 s -> 91.35 s (~45% faster), 7.8 GB -> 2.4 GB (~69% smaller), binary 484 MB -> 196 MB |
| Incremental fast dev rebuild after touching `apps/openengage/src/lib.rs` | 3.96 s | 15.63 s -> 3.96 s (~75% faster) |
| Full-feature dev build `cargo build -p openengage` (all 5 bins) | 154.34 s, target 7.5 GB, 5 × 472 MB | modest: 164.96 s -> 154.34 s; disk 7.8 GB -> 7.5 GB |
| Full-feature incremental dev rebuild | 19.99 s | no improvement vs 15.63 s (dependency non-incremental + 5 bin relinks; use fast dev path) |
| Clean engine test compile `cargo test -p open-engage-engine --tests --no-run` | 154.13 s, target 7.5 GB | no material improvement vs 142.15 s / 7.5 GB (noise/regression; test profile still kept) |
| Clean release single binary `cargo build --release -p openengage --bin openengage` | 529.42 s (8m49s), target 2.8 GB, stripped binary 157 MB | baseline all-5-bin release exceeded 14m06s and was stopped |
| Docker cold build (BuildKit cache mounts) | 679.63 s total; Rust release step 616.7 s | old Dockerfile cold build not run (expected >20 min) |
| Docker cached rebuild (no source change) | 19.74 s | dependency/asset/target layers reused from BuildKit cache |
| Docker image `openengage:buildopt` | 389,076,599 bytes (~371 MiB); runtime layers: base 108 MB + CA/user 11 MB + binary 166 MB + assets 2.76 MB | pre-existing old-commit image 246,071,455 bytes had a 64.5 MB binary; current binary is 166 MB due to feature growth, so not apples-to-apples |
| BuildKit cache retained after Docker build | 5.431 GB | bounded cleanup available via `scripts/dev.sh clean-docker-cache` (8 GB/7-day policy) |
| Duplicate crate names | 43 | 53 -> 43 |

Validation run after the optimization:
- `cargo test -p open-engage-storage --lib -- --test-threads=1`: 67 passed
  (with disposable PostgreSQL 18).
- `cargo test -p open-engage-engine --lib -- --test-threads=1`: 149 passed.
- `cargo test -p openengage --lib -- --test-threads=1`: 112 passed.
- `cargo test -p open-engage-engine --test marketplace_db_worker --no-run`:
  compiles.
- `cargo check -p openengage --no-default-features --all-targets` and
  `cargo check -p open-engage-engine --no-default-features --lib`: pass.
- Production/default `cargo check -p openengage --all-targets`: passes.

## Trade-offs and follow-ups

- `dev` default `debug = 0` trades backtrace line info for build speed/disk;
  use `--profile dev-symbols` for debugging sessions. Test compilation did not
  improve measurably in this pass (154 s vs 142 s baseline, same ~7.5 GB), so
  the main win is the fast no-default-features dev build (45% faster, 69% less
  disk) and incremental loop (75% faster).
- Thick LTO (`dist`) is slower to build; use `release`/`release-fast` for
  iteration and reserve `dist` for final Docker/artifact builds. `dist` and
  `release-fast` were not separately benchmarked.
- Fast app feature set omits `/v1/analytics/*` and `/v1/search/events` routes
  (dev-only check/build); `full` default preserves all production routes and
  all default CI/Docker builds use full features.
- Remaining 43 duplicate crate names are mostly transitive from `sqlx`/`hkdf`
  (`base64`, `hmac`, `sha2`, `digest`, etc.), `tower-http`, `rand` and platform
  crates; further alignment requires framework/sqlx upgrades, tracked as
  follow-up.
- Docker image is larger in absolute bytes than the pre-existing old-commit
  image because the current binary is 166 MB vs 64.5 MB; same-commit old
  Dockerfile build was not measured (runtime layer budget is now explicit in
  the multi-stage file and cached rebuilds take ~20 s).
- Storage still compiles Arrow/Parquet via `open-engage-formats` for canonical
  block codec; splitting block/compaction storage behind features is a future
  follow-up to shrink minimal API-only checks further.
- Pre-existing `scripts/check-dependencies.sh` SQL-boundary guard still reports
  4 sites outside `crates/storage`/`crates/migrators`; dependency checks pass
  with 43 reviewed duplicates.

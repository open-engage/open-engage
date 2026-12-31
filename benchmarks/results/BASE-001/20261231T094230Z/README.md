# BASE-001 baseline run — 20261231T094230Z

**Task:** BASE-001 (M00) — establish a reproducible disposable PostgreSQL 18 baseline environment and record the current baseline before production changes.  
**Question:** Can the 2026-12-30 historical baseline be reproduced with the existing harnesses on a fresh disposable PostgreSQL 18 environment at the current commit?  
**Hypothesis:** All three existing harnesses (`bench/v0.1`, `bench/sdk-pipeline`, `bench/scale`) pass against disposable `TestDb` databases; historical ingest/read measurements reproduce within ±30% on the same hardware/PG class; unavailable historical code states or missing harnesses are explicitly marked unreproduced.

## Verdict

- **Environment / harnesses:** PASS — disposable PostgreSQL 18.7 (`postgres:18`, image `sha256:6ffe...`) started via `bench/postgres18/disposable.sh`; all three harnesses ran and passed with raw artifacts stored here.
- **Historical reproduction:** 25 of 33 historical numbers **reproduced** within ±30%; 8 **unreproduced**:
  - 4 historical short-batch "before" numbers: uncommitted pre-optimization worktree not present in commit `9887bf8` / product code `4606307`;
  - 2 read p95 values (`segment_catalog` -53.57%, `aggregate_sql` +34.64%) outside the ±30% threshold (n=10, p95 = max sample; p50s matched);
  - 2 reporting comparison numbers (`overview_metrics` 1,043.0 / 327.2 ms): no committed reporting harness/fixture in the repository.
- **Correctness baseline:** workspace tests 570 passed / 0 failed / 2 ignored (64 binaries); `bench/v0.1` all semantic checks; `bench/sdk-pipeline` baseline 8 passed + 2 ignored live passed; `bench/scale` verified exact counts on 5 short runs + 1M run.
- **Quality gate caveat:** `./scripts/check-quality.sh required` stopped at `cargo fmt --check` on 12 pre-existing `crates/storage` formatting diffs under local rustfmt 1.11.0 / rustc 1.100.1. Clippy, dependency checks, testkit lifecycle and workspace tests pass independently. No unrelated source was reformatted.
- **No production behavior, schema, tests, or dependencies changed.** No production data or secrets used.

## Environment (summary; full details in `environment.txt`)

- Hardware/OS: Apple M1, 8 logical CPUs, 16 GiB host RAM, macOS 26.6.2 (25G83), Darwin 25.6.0 arm64.
- Docker: 29.10.2, linux/aarch64 VM, 8 CPUs, 8,424,591,360 B (7.85 GiB) RAM.
- PostgreSQL: 18.7 (Debian 18.7-1.pgdg13+5), `postgres:18` image `sha256:6ffe8a1f493d046f17c6ba72238347d9b9c63bf90d1dd385ecee394942eaf8bc`.
- Settings: `fsync=on`, `synchronous_commit=on`, `shared_buffers=128MB`, `work_mem=4MB`, `maintenance_work_mem=64MB`, `max_connections=100`, `wal_compression=off`, `wal_level=replica`, `full_page_writes=on`, `checkpoint_timeout=300s`, `max_wal_size=1024MB`, `min_wal_size=80MB`, `autovacuum=on`, `autovacuum_max_workers=3`.
- Commit: measured HEAD `9887bf8dded816e4ff802d735cf414967e885a2f`; product code identical to `4606307` (docs-only difference). Toolchain: cargo/rustc 1.100.1, rustfmt 1.11.0, node v25.8.0. Release scale binary sha256 `9dfd7c5bead250ba2eb6ce507042b15a0d0169e97fc0eb72f5111e10ad405b30`.
- Fixture manifest (`fixture-manifest.json`) and harness config (`config.json`) record seeds, counts, distributions, hashes and fixture-only quota override (`app.limits=1,000,000,000` inside disposable ingestion DB only).

## Headline measured results (this goal)

| Harness | Result |
| --- | --- |
| `bench/v0.1` (5 runs, debug) | All checks pass; `preview_ms` median 8 ms, range 7–10 ms; audience 25/100; test finished median 0.39 s; warmed max RSS ~101 MiB |
| `bench/sdk-pipeline` baseline | 8 passed, 0 failed, 2 ignored; 5.97 s; phase metrics 44/103/22/12/11 ms; `total_ms=5963` |
| `bench/sdk-pipeline --ignored` | 2 passed (live real binary + Node web SDK, web SDK smoke); 6.01 s; live totals events 3 / dedupe 4 / signals 3 / profiles 1 / consent revoked |
| `bench/scale` short batch (5 fresh DBs) | Median 8,223.8 events/s (range 7,739.9–8,393.9), median p50 30.19 ms, median p95 34.53 ms; all correctness totals exact |
| `bench/scale` 1M release (1 run) | 7,301.3 events/s engine (7,125.2 wall); 1,000,000 events/dedupe/track IDs/signals, 100,000 orders, 10,000 profiles/dirty users, 0 duplicates/rejections; DB growth 1,153,794,048 B (1,154 B/event); WAL 3,375,169,568 B; bulk seed 19.043 s; batch p50 32.81 ms / p95 41.52 ms |
| Workspace tests | 570 passed, 0 failed, 2 ignored (64 binaries) with `OPENENGAGE_PSQL=bench/postgres18/psql.sh` |
| `cargo fmt --check` | Pre-existing failure: 12 diffs in `crates/storage` (rustfmt 1.11.0); no files changed |
| `cargo clippy --workspace --all-targets -- -D warnings` | Pass (exit 0) |

Full historical-vs-measured table with verdicts, deltas and environment deltas is in `summary.md` / `summary.json`, and in `docs/engineering/benchmarks/baseline.md`.

## Reproduce (copy-pasteable)

Requirements: Docker daemon with local `postgres:18` image, Rust toolchain, Node for `--ignored` SDK tests. The host does not need `psql` (the container wrapper is used).

```sh
# From repository root at commit b72a63c (measured product code 9887bf8/4606307)
export OPENENGAGE_TEST_DATABASE_URL="$(bench/postgres18/disposable.sh up)"
export OPENENGAGE_PSQL="$PWD/bench/postgres18/psql.sh"

# Self-test for the disposable PG18 helper (starts/removes a temporary container)
bash bench/postgres18/test.sh

# Quality gate pieces (full required gate stops at pre-existing cargo fmt drift on this toolchain)
./scripts/check-quality.sh required
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# bench/v0.1 x5
for i in 1 2 3 4 5; do ./bench/v0.1/smoke.sh; done

# bench/sdk-pipeline baseline + live ignored suite
cargo test --locked -p openengage --test sdk_pipeline -- --nocapture
cargo test --locked -p openengage --test sdk_pipeline -- --ignored --nocapture

# bench/scale release: defaults smoke + 5 short runs + 1M run
cargo build --release -p open-engage-engine --example engagement_scale
target/release/examples/engagement_scale
for i in 1 2 3 4 5; do target/release/examples/engagement_scale; done
OPENENGAGE_SCALE_INGEST_EVENTS=1000000 OPENENGAGE_SCALE_USERS=10000 \
  OPENENGAGE_SCALE_BULK_EVENTS=1000000 \
  /usr/bin/time -l target/release/examples/engagement_scale

bench/postgres18/disposable.sh down
```

`OPENENGAGE_TEST_DATABASE_URL` points only at the disposable local container (`127.0.0.1:55433`, test-only credentials defined in `bench/postgres18/disposable.sh`; redacted in artifacts). Never point it at an existing or production database.

## Artifacts

- `environment.txt` — hardware, OS, Docker, PostgreSQL version/settings, commit, binary/source hashes, environment deltas
- `config.json` — harness knobs, commands, concurrency, build profiles, binary/source hashes
- `fixture-manifest.json` — seeds, generators, counts, distributions, hashes, determinism notes
- `summary.json` / `summary.md` — aggregates, per-run values, verdicts, historical classification, limitations
- `raw/commands.log` — exact commands and exit notes
- `raw/events.jsonl` (47 records), `raw/measures.jsonl` (247 records) — parsed from raw logs, timestamps from log mtimes
- `raw/*.log`, `raw/*.exit` — raw harness outputs and exit codes
- `SHA256SUMS` — artifact checksums

## Limitations / threats to validity

- Single 1M run as configured (historical 1M run also single); short-batch has 5 fresh runs, spread 7.96% (<20% threshold).
- Read timings n=10; nearest-rank p95 = maximum sample; p99/p99.9 not measured; two p95s outside ±30% marked unreproduced.
- Existing harnesses emit aggregate logs only (no per-batch/request raw samples, no EXPLAIN plans); raw JSONL contains every logged phase/run value.
- Co-tenant containers (`open-engage-app-1`, `open-engage-postgres-1`) were running on the same Docker VM (idle state unverified), like the historical shared-machine caveat.
- Dashboard npm checks skipped (`apps/openengage/node_modules` absent); host lacked `psql`, so container wrapper was used.
- Scale fixtures deterministic in counts/distributions, not byte-identical in timestamps/IDs (`now()`/`uuidv7()`).
- Pre-existing `cargo fmt` drift not fixed (unrelated source could not be reformatted).
- Historical "before" and reporting comparison numbers marked unreproduced, not fabricated or deleted.

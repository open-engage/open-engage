# BASE-001 baseline run summary — 20261231T094230Z

- **Task:** BASE-001 — Establish reproducible baseline environment and record current baseline
- **Run ID:** `20261231T094230Z`
- **Measured repository commit:** `9887bf8dded816e4ff802d735cf414967e885a2f` (product code identical to `4606307`; `4606307..9887bf8` is docs-only, 0 non-doc files differ)
- **Branch:** `desxz/base-001-baseline`
- **Date:** 2026-12-31 UTC
- **Evidence labels:** **Measured (this goal)** = values below produced by this run and stored in this directory; **Measured (historical)** = 2026-12-30 capacity plan quoted via `docs/engineering/benchmarks/baseline.md`; **Verified** = repository source/config at the measured commit.

## Result

All three existing harnesses ran successfully against fresh disposable PostgreSQL 18 `TestDb` databases at the recorded commit, and raw artifacts are stored here. Historical 2026-12-30 measurements were **reproduced within ±30%** for 25 of 33 classified numbers; 8 are **unreproduced** (4 absent historical "before" code-state numbers, 2 read p95 outliers, 2 reporting comparison numbers with no committed harness/fixture). Nothing was fabricated, and historical figures were not overwritten.

The workspace required quality gate (`./scripts/check-quality.sh required`) does **not** complete cleanly on this host because `cargo fmt --all -- --check` fails on 12 pre-existing formatting diffs in `crates/storage` under local `rustfmt 1.11.0` / `rustc 1.100.1`. No source was reformatted (out of BASE-001 scope). Its other stages pass independently: dependency checks, testkit lifecycle, clippy, and the full workspace test suite (with the `psql` wrapper noted below).

## Environment (Measured/Verified)

| Item | Value |
| --- | --- |
| Host | Apple M1, 8 logical CPUs, 16 GiB RAM, macOS 26.6.2 (25G83), Darwin 25.6.0 arm64 |
| Docker | Docker 29.10.2, linux/aarch64 VM: 8 CPUs, 8,424,591,360 B (7.85 GiB) RAM |
| PostgreSQL image/version | `postgres:18` image `sha256:6ffe8a1f493d046f17c6ba72238347d9b9c63bf90d1dd385ecee394942eaf8bc`; PostgreSQL **18.7** (Debian 18.7-1.pgdg13+5) |
| Required PG settings | `fsync=on`, `synchronous_commit=on`, `shared_buffers=128MB` (16384x8kB), `work_mem=4MB`, `max_connections=100` |
| Other PG settings | `maintenance_work_mem=64MB`, `wal_compression=off`, `wal_level=replica`, `full_page_writes=on`, `checkpoint_timeout=300s`, `max_wal_size=1024MB`, `min_wal_size=80MB`, `autovacuum=on`, `autovacuum_max_workers=3`, `default_toast_compression=pglz` (full settings in `environment.txt`) |
| Toolchain | cargo/rustc 1.100.1 (Homebrew), rustfmt 1.11.0, node v25.8.0 |
| Release binary (scale) | `target/release/examples/engagement_scale`, 7,707,376 B, sha256 `9dfd7c5bead250ba2eb6ce507042b15a0d0169e97fc0eb72f5111e10ad405b30` |
| Client/server topology | local Rust process -> host loopback `127.0.0.1:55433` -> Docker port forward -> disposable container `5432` |
| Disposable container | `oe-bench-pg18`, no volume, `--rm`, label `open-engage.benchmark=disposable-pg18`; test-only credentials in `bench/postgres18/disposable.sh` |
| Environment deltas vs historical | Historical plan recorded Apple M1, Docker 8 CPUs / 7.85 GiB, PG 18.7, `fsync`/`synchronous_commit` on, loopback Docker port (same class). Not recorded historically: macOS/Docker/rustc versions, co-tenant load; current host had two unrelated co-tenant containers (`open-engage-app-1`, `open-engage-postgres-1`) running on the same Docker VM and 9.3 GiB host disk free before runs. Host had no `psql`; workspace tests used `OPENENGAGE_PSQL=bench/postgres18/psql.sh` through the disposable container. |

## Harnesses (Measured, this goal)

### 1. `bench/v0.1` smoke — 5 fresh DBs, debug build

Command: `./bench/v0.1/smoke.sh` with `OPENENGAGE_TEST_DATABASE_URL` from `bench/postgres18/disposable.sh url`.

- 5/5 runs passed; semantic checks: empty 0 profiles/0 events, repeated seed 100 profiles/150 events (idempotent), audience preview exact 25 of 100 profiles, missing `usr_missing` returns `ProfileNotFound`.
- `preview_ms` per run: `[8, 7, 9, 7, 10]`; median/p50 = **8 ms**, p95 = **10 ms** (nearest-rank, n=5; caveat p95=max).
- Test process finished median **0.39 s** (per run `[0.53, 0.39, 0.45, 0.36, 0.37]`); warmed max RSS max **106,364,928 B (~101 MiB)** (run 1's 783,106,048 B includes cargo compilation).
- Raw logs: `raw/bench-v0.1-run1..5.log`.

### 2. `bench/sdk-pipeline` — baseline + `--ignored` live suite

Commands:
`cargo test --locked -p openengage --test sdk_pipeline -- --nocapture` and
`cargo test --locked -p openengage --test sdk_pipeline -- --ignored --nocapture`.

- Baseline: **8 passed, 0 failed, 2 ignored**, 5.97 s. Phase metrics: `batch_v2` 44 ms (1571 B), `consent_delivery` 103 ms, `batch_v2` 22 ms (704 B), `batch_v2` 12 ms (704 B), `batch_v1` 11 ms (705 B), `total_ms=5963`.
- Ignored live suite: **2 passed** (real binary + Node web SDK live pipeline, and web SDK smoke), 6.01 s. Live reconciliation totals: `events=3 dedupe=4 signals=3 profiles=1 consent=revoked delivery_blocked=true`. No secret/PII use beyond fresh disposable DB and fixed synthetic fixtures.
- Raw logs: `raw/sdk-pipeline-baseline.log`, `raw/sdk-pipeline-ignored.log`.

### 3. `bench/scale` release harness — defaults smoke, 5 short runs, 1 full 1M run

Build: `cargo build --release -p open-engage-engine --example engagement_scale` (exit 0, 52.03 s).

- **Defaults smoke** (5,000 ingest events, 250 users, 20,000 bulk events, 200 bulk users, 10 read runs): passed. Ingest **7,337.9 events/s** engine (7,189.7 wall), batch p50 33.22 ms / p95 44.07 ms / p99 48.27 ms, 0 duplicates/rejections; verified 5,000 events/dedupe/track message IDs/signals, 500 orders, 250 profiles/IDs, 250 dirty users; DB growth 6,848,512 B (1,370 B/event); cluster WAL delta 13,768,160 B. Bulk seed 20,000 events in 230.8 ms; reads logged. Raw log: `raw/scale-smoke.log`.
- **Short-batch comparison (5 fresh DBs, 5,000 events, 250 users, batch 250, 20 batches)**: all passed with exact correctness totals each run. Per-run committed throughput: `[8223.8, 8356.3, 8393.9, 8014.5, 7739.9]` events/s → **median 8,223.8**, range **7,739.9–8,393.9** (spread 7.96% of median, below the 20% methodology noise threshold). Median of per-run p50 = **30.19 ms**; median of per-run p95 = **34.53 ms**. Raw logs: `raw/scale-short-run1..5.log`.
- **Full 1M run** (`OPENENGAGE_SCALE_INGEST_EVENTS=1000000 OPENENGAGE_SCALE_USERS=10000 OPENENGAGE_SCALE_BULK_EVENTS=1000000`, release): passed in 171.90 s wall. Ingest: 1,000,000 accepted, 0 duplicates, 0 rejected; **7,301.3 events/s** engine (7,125.2 wall), engine 136.96 s / wall 140.35 s; batch p50 32.81 ms, p95 41.52 ms, p99 61.85 ms, min 25.86 ms, max 177.29 ms; **cluster WAL delta 3,375,169,568 B (~3,375 B/event)** (new metric, not in historical figures); verified `events=1,000,000 dedupe=1,000,000 track_message_ids=1,000,000 orders=100,000 profiles=10,000 external_ids=10,000 journey_signals=1,000,000 dirty_users=10,000`; DB growth **1,153,794,048 B (1,100.34 MB, 1,154 B/event)**; max RSS 12,419,072 B. Bulk SQL seed: 1,000,000 events / 10,000 profiles in **19.043 s** (52,512 rows/s); verified counts/sample profile. Reads (10 timed calls after 1 warm-up, n=10 p95=max):
  - `dashboard_overview` p50 6.36 / p95 8.98 ms
  - `dashboard_profiles` p50 22.11 / p95 25.17 ms
  - `event_browser_profile_timeline` p50 0.70 / p95 1.15 ms (50 rows)
  - `profile_order_stats` p50 0.58 / p95 0.85 ms
  - `segment_catalog` p50 1.15 / p95 1.43 ms
  - `segment_evaluation_preview` p50 92.04 / p95 109.31 ms (500 profiles)
  - `aggregate_sql event_type_analytics_7d` p50 533.44 / p95 854.57 ms (total 1,000,000; order_completed 100,000)
  - `pg_event_volume_24h` p50 0.75 / p95 1.36 ms (24 rows; total 958,240)
  - Raw log: `raw/scale-1m.log`.
- Fixture-only override: `app.limits` raised to 1,000,000,000 inside each disposable ingestion DB; deployment defaults unchanged.

### 4. Quality gate and workspace tests

| Check | Command | Result |
| --- | --- | --- |
| `check-dependencies.sh` | via `check-quality.sh required` | **PASS** — 9 workspace packages, 44 reviewed duplicate versions |
| `testkit` lifecycle | `cargo test -p open-engage-testkit --test lifecycle` | **PASS** — 4 tests in `raw/quality-gate.log` (lines 154–162) |
| `cargo fmt --check` | `cargo fmt --all -- --check` | **FAIL (pre-existing)** — exit 1, 12 diffs in `crates/storage` under rustfmt 1.11.0; `raw/fmt-check.log` |
| Clippy | `cargo clippy --workspace --all-targets -- -D warnings` | **PASS** — exit 0; `raw/clippy.log` |
| Workspace tests | `cargo test --workspace` with `OPENENGAGE_PSQL=bench/postgres18/psql.sh` | **PASS** — exit 0, 64 test binaries, 570 passed, 0 failed, 2 ignored; `raw/workspace-tests.log` |
| Dashboard npm checks | not reached (script exited at fmt stage) | not run because `apps/openengage/node_modules` is absent |
| First workspace test attempt (no psql) | `cargo test --workspace` | **FAIL** — only `sdks/server-rust/tests/outbox_pg.rs` 5 tests panicked because host lacks `psql`; resolved with container wrapper; `raw/workspace-tests-no-psql.log` |

## Historical 2026-12-30 classification

Tolerance: **±30%** per `docs/engineering/benchmarks/baseline.md` §6 step 3 (applied to numeric measurements; hardware/PG settings are the same class). **Environment delta shared by all rows:** historical = Apple M1, Docker 8 CPUs / 7.85 GiB, PostgreSQL 18.7, `fsync` and `synchronous_commit` on, loopback Docker port, shared dev machine; this run = same class (Apple M1, Docker 8 CPUs / 7.85 GiB, PostgreSQL 18.7, `fsync`/`synchronous_commit` on, loopback port), with environment deltas: macOS 26.6.2, Docker 29.10.2, rustc/cargo 1.100.1 (not recorded historically), two co-tenant containers active on the Docker VM, host disk 9.3 GiB free at capture. Full per-row notes are in `summary.json`. Scope note: the 2026-12-30 plan's calculated workload-sizing tables (arrival rates, 30-day bytes, admission defaults) are **Calculated/Verified**, not benchmark measurements, and are not reclassified here; all **Measured (historical)** values from baseline §4.1–§4.4 are covered below.

| ID | Metric | Historical (H) | Measured (this goal) | Delta | Verdict | Note |
| --- | --- | ---: | ---: | ---: | --- | --- |
| H-4.1-before-median | Short-batch before median committed events/s | 451.7 | — | — | **unreproduced** | Historical 'before' was an uncommitted worktree before set-based ingestion; code state absent from 9887bf8/4606307 (out of scope to revert). |
| H-4.1-before-range | Short-batch before observed range events/s | 410.7-471.0 | — | — | **unreproduced** | Historical 'before' was an uncommitted worktree before set-based ingestion; code state absent from 9887bf8/4606307 (out of scope to revert). |
| H-4.1-before-p50 | Short-batch before batch p50 ms | 490.45 | — | — | **unreproduced** | Historical 'before' was an uncommitted worktree before set-based ingestion; code state absent from 9887bf8/4606307 (out of scope to revert). |
| H-4.1-before-p95 | Short-batch before batch p95 ms | 691.96 | — | — | **unreproduced** | Historical 'before' was an uncommitted worktree before set-based ingestion; code state absent from 9887bf8/4606307 (out of scope to revert). |
| H-4.1-final-median | Short-batch final median committed events/s (5 runs) | 8875.9 | 8223.8 | -7.35% | **reproduced** | Same class; within ±30%. |
| H-4.1-final-range | Short-batch final observed events/s range (5 runs) | 8285.3-9246.3 | 7739.9-8393.9 | low -6.58%, high -9.22% | **reproduced** | Same class; within ±30%. |
| H-4.1-final-p50 | Short-batch final median batch p50 ms (median of 5 per-run p50s) | 27.5 | 30.19 | +9.78% | **reproduced** | Same class; within ±30%. |
| H-4.1-final-p95 | Short-batch final median batch p95 ms (median of 5 per-run p95s) | 33.82 | 34.53 | +2.10% | **reproduced** | Same class; within ±30%. |
| H-4.2-engine-time | 1M engine time seconds | 118.83 | 136.96 | +15.26% | **reproduced** | Same class; within ±30%. |
| H-4.2-throughput | 1M engine throughput events/s | 8415 | 7301.3 | -13.23% | **reproduced** | Same class; within ±30%. |
| H-4.2-wall-time | 1M wall time incl. payload construction seconds | 122.14 | 140.35 | +14.91% | **reproduced** | Same class; within ±30%. |
| H-4.2-wall-throughput | 1M wall throughput events/s | 8187 | 7125.2 | -12.97% | **reproduced** | Same class; within ±30%. |
| H-4.2-p50 | 1M batch p50 ms | 28.35 | 32.81 | +15.73% | **reproduced** | Same class; within ±30%. |
| H-4.2-p95 | 1M batch p95 ms | 35.97 | 41.52 | +15.43% | **reproduced** | Same class; within ±30%. |
| H-4.2-duplicates-rejections | 1M duplicates / rejections | 0 / 0 | 0 / 0 | — | **reproduced** | Same class; within ±30%. |
| H-4.2-verified | 1M verified DB contents (events, distinct message IDs, dedupe, journey signals, dirty users) | 1,000,000 / 1,000,000 / 1,000,000 / 1,000,000 / 10,000 | 1,000,000 / 1,000,000 / 1,000,000 / 1,000,000 / 10,000 | — | **reproduced** | Same class; within ±30%. |
| H-4.2-db-growth-bytes | 1M pg_database_size growth bytes | 1124229120 | 1153794048 | +2.63% | **reproduced** | Same class; within ±30%. |
| H-4.2-db-growth-per-event | 1M database growth bytes/event | 1124 | 1154 | +2.67% | **reproduced** | Same class; within ±30%. |
| H-4.3-seed | 1M bulk SQL fixture seed time seconds | 16.92 | 19.043 | +12.55% | **reproduced** | Same class; within ±30%. |
| H-4.3-timeline-p50 | Timeline, 50 rows for one profile p50 ms | 0.76 | 0.7 | -7.89% | **reproduced** | Same class; within ±30%. |
| H-4.3-timeline-p95 | Timeline, 50 rows for one profile p95 ms | 1.18 | 1.15 | -2.54% | **reproduced** | Same class; within ±30%. |
| H-4.3-order-stats-p50 | Order statistics for one profile p50 ms | 0.53 | 0.58 | +9.43% | **reproduced** | Same class; within ±30%. |
| H-4.3-order-stats-p95 | Order statistics for one profile p95 ms | 0.78 | 0.85 | +8.97% | **reproduced** | Same class; within ±30%. |
| H-4.3-segment-catalog-p50 | Segment field suggestions / segment_catalog p50 ms | 1.14 | 1.15 | +0.88% | **reproduced** | Same class; within ±30%. |
| H-4.3-segment-catalog-p95 | Segment field suggestions / segment_catalog p95 ms | 3.08 | 1.43 | -53.57% | **unreproduced** | p95 -53.57% (>30% threshold); n=10 p95 equals max sample; p50 matched (+0.88%). |
| H-4.3-profile-directory-p50 | Profile directory, 50 rows p50 ms | 22.02 | 22.11 | +0.41% | **reproduced** | Same class; within ±30%. |
| H-4.3-profile-directory-p95 | Profile directory, 50 rows p95 ms | 26.95 | 25.17 | -6.60% | **reproduced** | Same class; within ±30%. |
| H-4.3-segment-preview-p50 | Segment evaluation inputs (500-profile preview, 7-day order predicate) p50 ms | 79.13 | 92.04 | +16.31% | **reproduced** | Same class; within ±30%. |
| H-4.3-segment-preview-p95 | Segment evaluation inputs (500-profile preview, 7-day order predicate) p95 ms | 92.4 | 109.31 | +18.30% | **reproduced** | Same class; within ±30%. |
| H-4.3-aggregate-sql-p50 | Aggregate SQL (GROUP BY type, distinct users) p50 ms | 508.06 | 533.44 | +5.00% | **reproduced** | Same class; within ±30%. |
| H-4.3-aggregate-sql-p95 | Aggregate SQL (GROUP BY type, distinct users) p95 ms | 634.73 | 854.57 | +34.64% | **unreproduced** | p95 +34.64% (>30% threshold); n=10 p95 equals max sample; p50 matched (+5.00%). |
| H-4.4-overview-before | Reporting: overview_metrics median before ms (120k profiles/120k sends/...) | 1043 | — | — | **unreproduced** | No committed reporting harness/fixture (temporary 120k-profile comparison absent); current overview fixture is different, not comparable. |
| H-4.4-overview-after | Reporting: overview_metrics median after ms (120k profiles/120k sends/...) | 327.2 | — | — | **unreproduced** | No committed reporting harness/fixture (temporary 120k-profile comparison absent); current overview fixture is different, not comparable. |

## Limitations and threats to validity

- Single 1M full run as configured (historical 1M run was also single); no 5-run spread for 1M metrics. Short-batch has 5 fresh runs.
- Read timings use `n = 10` per query, so nearest-rank p95 is the maximum sample and p99/p99.9 are not measured; two p95 values exceed ±30% and are marked unreproduced.
- Existing harnesses emit aggregate logs only; no per-batch/per-request raw samples or `EXPLAIN (ANALYZE, BUFFERS)` plans are emitted. `raw/events.jsonl` and `raw/measures.jsonl` record every logged phase/run value parsed from raw logs.
- Co-tenant Docker containers were running on the same VM (idle state not verified), mirroring the historical shared-machine caveat.
- Host lacked `psql`; workspace tests used the committed container `psql` wrapper. Dashboard npm checks were skipped because `node_modules` is absent.
- Scale fixtures have deterministic counts/distributions but use `Utc::now()`/`statement_timestamp()`/`uuidv7()` for timestamps/IDs, so rows are not byte-identical across runs.
- `cargo fmt --check` pre-existing drift is an environment/toolchain observation, not fixed here to avoid unrelated changes.
- Historical "before" short-batch figures and the separate reporting comparison cannot be reproduced from committed code/harness; they are marked unreproduced, not deleted or overwritten.

## Artifact index

- `README.md` — question, commands, result, verdict, limitations
- `environment.txt` — hardware, OS, Docker, PostgreSQL version/settings, commit, build hashes
- `config.json` — harness knobs, commands, profiles, concurrency, limits/flags, binary/source hashes
- `fixture-manifest.json` — seeds, generator, counts, distributions, hashes
- `summary.json` — machine-readable summary, per-run values, classification, limitations
- `raw/commands.log` — commands run with exit notes
- `raw/events.jsonl` — 47 records (one per observed harness phase/run/request)
- `raw/measures.jsonl` — 247 records (throughput, latency, growth, WAL, seed, memory)
- `raw/*.log`, `raw/*.exit` — raw harness outputs and exit codes
- `SHA256SUMS` — checksums of all committed run artifacts

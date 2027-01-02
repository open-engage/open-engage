> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# BASE-001 completion evidence

- **Task:** BASE-001 — Establish reproducible baseline environment and record current baseline
- **Completed:** 2026-12-31
- **Owner role:** performance-engineer
- **Branch:** `desxz/base-001-baseline` (base commit `9887bf8`; product code identical to `4606307` — `4606307..9887bf8` is docs-only)
- **Run ID:** `20261231T094230Z`
- **Artifacts:** `benchmarks/results/BASE-001/20261231T094230Z/` (historical artifact or harness removed; not current evidence)

## Acceptance criteria

1. **Disposable PostgreSQL 18 baseline environment documented (hardware, config, commit)** — **met**.
   - Committed disposable environment helper under `bench/postgres18/` (`disposable.sh`, `psql.sh`, `test.sh`, `README.md`): starts an ephemeral `postgres:18` container (`oe-bench-pg18`, `--rm`, no volume, label `open-engage.benchmark=disposable-pg18`, loopback port `55433->5432`, test-only credentials); `TestDb::fresh` creates/drops unique `oe_test_<uuid>` databases. `test.sh` self-test passes (PASS: disposable PostgreSQL 18 helper).
   - Recorded environment in `environment.txt`: Apple M1, 8 logical CPUs, 16 GiB host RAM, macOS 26.6.2 (25G83), Darwin 25.6.0 arm64; Docker 29.10.2 linux/aarch64 VM 8 CPUs / 8,424,591,360 B (7.85 GiB) RAM; PostgreSQL **18.7** (Debian 18.7-1.pgdg13+5, `postgres:18` image `sha256:6ffe8a1f493d046f17c6ba72238347d9b9c63bf90d1dd385ecee394942eaf8bc`); `fsync=on`, `synchronous_commit=on` (default kept, no relaxed durability), `shared_buffers=128MB`, `work_mem=4MB`, `maintenance_work_mem=64MB`, `max_connections=100`, `wal_compression=off`, `wal_level=replica`, `full_page_writes=on`, `checkpoint_timeout=300s`, `max_wal_size=1024MB`, `min_wal_size=80MB`, `autovacuum=on`, `autovacuum_max_workers=3`, `default_toast_compression=pglz`; measured HEAD `9887bf8dded816e4ff802d735cf414967e885a2f`; cargo/rustc 1.100.1, rustfmt 1.11.0, node v25.8.0.
2. **Existing harnesses (bench/v0.1, bench/scale, sdk-pipeline) run and raw results/artifacts are stored** — **met**.
   - Raw logs, exit codes, `events.jsonl` (47 records), `measures.jsonl` (247 records), `environment.txt`, `config.json`, `fixture-manifest.json`, `summary.json`, `summary.md`, `raw/commands.log`, `SHA256SUMS` under `benchmarks/results/BASE-001/20261231T094230Z/`. Values were parsed programmatically from raw logs; nothing hand-transcribed or fabricated.
   - `bench/v0.1` (debug): 5/5 fresh-DB runs passed. `preview_ms` `[8,7,9,7,10]` → median 8 ms, range 7–10 ms; audience 25/100; empty/seed/idempotent-seed/ProfileNotFound checks passed; test finished median 0.39 s; warmed max RSS 106,364,928 B (~101 MiB).
   - `bench/sdk-pipeline`: baseline 8 passed / 0 failed / 2 ignored (5.97 s; phase metrics 44/103/22/12/11 ms; `total_ms=5963`); `--ignored` live suite 2 passed (6.01 s; real binary + Node web SDK and web SDK smoke; live totals `events=3 dedupe=4 signals=3 profiles=1 consent=revoked delivery_blocked=true`).
   - `bench/scale` (release binary sha256 `9dfd7c5bead250ba2eb6ce507042b15a0d0169e97fc0eb72f5111e10ad405b30`, 7,707,376 B):
     - defaults smoke passed: 7,337.9 events/s engine (7,189.7 wall), batch p50 33.22 / p95 44.07 / p99 48.27 ms, exact correctness counts;
     - 5 short runs (5,000 events, 250 users) passed with exact totals: committed throughput `[8223.8, 8356.3, 8393.9, 8014.5, 7739.9]` → **median 8,223.8**, range **7,739.9–8,393.9** (spread 7.96%); median of per-run p50 30.19 ms, median of per-run p95 34.53 ms;
     - configured 1M run (`OPENENGAGE_SCALE_INGEST_EVENTS=1000000 OPENENGAGE_SCALE_USERS=10000 OPENENGAGE_SCALE_BULK_EVENTS=1000000`) passed in 171.90 s wall: 1,000,000 accepted, 0 duplicates, 0 rejected; **7,301.3 events/s** engine (7,125.2 wall); batch p50 32.81 / p95 41.52 / p99 61.85 ms (min 25.86, max 177.29); verified `events=1,000,000 dedupe=1,000,000 track_message_ids=1,000,000 orders=100,000 profiles=10,000 external_ids=10,000 journey_signals=1,000,000 dirty_users=10,000`; DB growth **1,153,794,048 B** (1,154 B/event); cluster WAL delta **3,375,169,568 B**; bulk SQL seed 19.043 s; reads: `dashboard_overview` p50 6.36 / p95 8.98 ms, `dashboard_profiles` p50 22.11 / p95 25.17 ms, `event_browser_profile_timeline` p50 0.70 / p95 1.15 ms, `profile_order_stats` p50 0.58 / p95 0.85 ms, `segment_catalog` p50 1.15 / p95 1.43 ms, `segment_evaluation_preview` p50 92.04 / p95 109.31 ms, `aggregate_sql` p50 533.44 / p95 854.57 ms, `pg_event_volume_24h` p50 0.75 / p95 1.36 ms.
     - Fixture-only quota override `app.limits=1,000,000,000` inside the disposable ingestion DB; deployment defaults unchanged.
3. **Historical 2026-12-30 numbers either reproduced or explicitly marked unreproduced** — **met**.
   - All 33 `Measured (historical)` numbers from `docs/engineering/benchmarks/baseline.md` §4.1–§4.4 classified in baseline.md §7 (historical artifact or harness removed; not current evidence) and `summary.json`/`summary.md`, using the ±30% tolerance from §6 step 3 (same hardware/PG class): **25 reproduced**, **8 unreproduced**.
   - Unreproduced: 4 historical short-batch "before" numbers (uncommitted pre-set-based-ingestion worktree absent from `9887bf8`/`4606307`; reverting product code is out of BASE-001 scope); `segment_catalog` p95 1.43 vs 3.08 ms (−53.57%) and `aggregate_sql` p95 854.57 vs 634.69 ms (+34.64%) — both n=10 p95 equals the max sample; their p50s reproduced (+0.88% / +5.00%); 2 reporting `overview_metrics` numbers (1,043.0 / 327.2 ms) with no committed reporting harness/fixture.
   - Historical figures were preserved unchanged and remain labelled Measured (historical). Calculated/Verified workload-sizing tables were not reclassified.

## Verification

| Item | Command | Result |
| --- | --- | --- |
| Helper self-test | `bash bench/postgres18/test.sh` | **PASS** — starts/removes uniquely named test container, checks label/PG 18/version/`psql.sh` wrapper/idempotent teardown |
| Dependency checks | via `./scripts/check-quality.sh required` | **PASS** — 9 packages, 44 reviewed duplicate versions |
| Testkit lifecycle | via `./scripts/check-quality.sh required` | **PASS** — 4 tests (`raw/quality-gate.log` lines 154–162) |
| `cargo fmt --check` | `cargo fmt --all -- --check` | **FAIL (pre-existing)** — exit 1, 12 formatting diffs in `crates/storage` under rustfmt 1.11.0 / rustc 1.100.1; preserved in `raw/fmt-check.log`; no source reformatted |
| Clippy | `cargo clippy --workspace --all-targets -- -D warnings` | **PASS** — exit 0 (`raw/clippy.log`) |
| Workspace tests | `OPENENGAGE_PSQL=$PWD/bench/postgres18/psql.sh cargo test --workspace` | **PASS** — exit 0; 64 test binaries, 570 passed, 0 failed, 2 ignored (`raw/workspace-tests.log`) |
| First workspace test attempt (host lacks `psql`) | `cargo test --workspace` | **FAIL** — only 5 `sdks/server-rust/tests/outbox_pg.rs` tests panicked for missing `psql`; resolved with the committed container wrapper (`raw/workspace-tests-no-psql.log`) |
| `check-quality.sh required` | `./scripts/check-quality.sh required` | **FAIL at fmt stage only** — pre-existing drift above; does not reach/cover npm stages (dashboard npm checks skipped because `apps/openengage/node_modules` absent); other stages verified independently |

## Tests added/changed

- Added `bench/postgres18/test.sh` (executable shell test for `disposable.sh` and `psql.sh`), written first and observed failing (exit 127, missing `disposable.sh`) before `disposable.sh` was added; then extended for `psql.sh` and observed failing before it existed. Final run passes.
- No production code, schema, tests, or dependencies changed. Documentation and benchmark artifact generation are config/docs changes covered by the replacement verification above rather than unit tests.

## Review

- **Self-review:** performed on the final diff; scope limited to `bench/postgres18/`, `benchmarks/results/BASE-001/20261231T094230Z/`, and BASE-001 docs (`docs/engineering/evidence/BASE-001.md`, `docs/engineering/benchmarks/baseline.md`, `docs/engineering/implementation/tasks/BASE-001.md`, `docs/engineering/implementation/TASK_GRAPH.yaml`, `docs/engineering/IMPLEMENTATION_STATUS.md`). No production files touched; no secrets/PII in artifacts (test-only credentials redacted in `raw/commands.log`; disposable test DB only).
- **Independent reliability/architecture review:** read-only general subagent review verified all 48 artifact SHA-256 hashes, all 247 measure values against raw logs, commit scope, and helper safety; verdict *needs changes* for documentation-only corrections (testkit count 4 not 2, README commit pointer `b72a63c`, §6 step 3 citation, dashboard-check wording, `psql.sh` ownership guard). All findings fixed in follow-up: evidence/summary/README/baseline corrected, `SHA256SUMS` regenerated for edited artifacts, `psql.sh` now refuses unowned containers, and `test.sh` exercises the refusal path. No production code/schema/dependency changes, so review is documentation/evidence-level.

## Remaining limitations / unverified

- Single 1M run (as configured historically); short-batch has 5 fresh runs. Read timings n=10, so p95 equals max and p99/p99.9 were not measured; two p95 outliers marked unreproduced.
- Existing harnesses emit aggregate logs only (no per-batch/request raw samples, no `EXPLAIN (ANALYZE, BUFFERS)` plans).
- Co-tenant containers (`open-engage-app-1`, `open-engage-postgres-1`) were running on the same Docker VM during measurement (idle state unverified), matching the historical shared-machine caveat.
- Dashboard npm checks were skipped (`node_modules` absent); `cargo fmt --check` pre-existing drift remains unfixed by design.
- Disposable container `oe-bench-pg18` is removed via `bench/postgres18/disposable.sh down` after the run; no production data/secrets were accessed.
- Historical "before" and separate reporting comparison numbers cannot be reproduced from committed code/harness; marked unreproduced rather than deleted or overwritten.

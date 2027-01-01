# INT-001 — Unified side-effect ledger claim/attempt benchmark

- **Task:** INT-001
- **Run:** `20270101T065928Z`
- **Evidence label:** **Measured (this goal)** for latency/throughput inputs from `raw/results.jsonl` and `raw/time.txt`; throughput and per-intent values are **Calculated** from measured latencies. See `summary.json` for machine-readable aggregates.
- **Commit:** `a2be6222bc94349b60d9387c295c6569eeed38cb` on branch `desxz/int-001-side-effect-ledger`, clean source tree at run time (`working_tree_status=""`); artifact files were untracked until the follow-up docs commit. Migration head 23 (`0022_side_effect_ledger.sql` + `0023_side_effect_ledger_review_fixes.sql`).
- **Harness:** `crates/engine/examples/side_effect_ledger_bench.rs` (release build, binary `sha256 ed6ea5ec8e00bc47063b803033da3a796a51c17fcf421d3ffb1e2d567c16e197`, size 6,329,472 bytes; source copy under `source/`).
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64 in disposable Docker container `oe-pg18-int001-w` (`postgres:18`, loopback `127.0.0.1:55482->5432`, no CPU/memory limits), default settings (`shared_buffers=128MB`, `work_mem=4MB`, `effective_cache_size=4GB`, `fsync=on`, `synchronous_commit=on`, `wal_compression=off`).
- **Host load:** shared Apple M1 development host with co-tenant activity (load averages 7.28/5.14/4.80 before and 6.29/5.22/4.86 after the run). Concurrent `cargo test` processes from another worktree (`sto-003-compaction`) were observed using the shared `CARGO_TARGET_DIR` during the run. Variance is disclosed below.

## Question / hypothesis

How fast can the INT-001 ledger claim pending intents (provider-scoped `SKIP LOCKED` batch) and execute an accepted attempt end-to-end through `tick` (reclaim/provider-reconciliation scan + ambiguity scan + claim + `mark_in_flight` + fenced `record_attempt_result`/receipt persistence) on a disposable PostgreSQL 18 database, with an in-process immediate fake adapter (no network/provider latency)?

## Method

- 20 independent runs, each against a fresh `TestDb::fresh` database (unique `oe_test_<uuid>`, migrated through the active chain to head 23, dropped with `DROP DATABASE ... WITH (FORCE)` on explicit teardown). One untimed full-config warm-up run preceded the measured run and is excluded from raw results.
- Deterministic fixture generator `int-001-fixture-v1` (seed 9001, scope `int-001-benchmark`, provider `bench_provider`): per run 500 claim-phase intents + 500 attempt-phase intents; payload is a synthetic deterministic JSON object whose PostgreSQL `jsonb::text` size is 514–518 bytes (`fixture_text` 432 ASCII chars; renamed from `body` because body/content keys are rejected by the final claim-check redaction policy). Per-run fixture SHA-256 and dedupe scheme are in `fixture-manifest.json`.
- **Claim phase:** 5 samples per run of `claim_due_for_provider(provider, limit=100, lease_ttl=60s)`; each sample returns exactly 100 distinct rows verified as `status=claimed`, `fencing_token=1`, `attempts=1`, lease present. Claim latency excludes pool acquisition and stdout emission; per-run claim wall throughput includes loop/emission overhead.
- **Attempt phase:** 20 ticks per run of `tick(&pool, adapter, LedgerConfig{batch_size:25, lease_ttl:60s, adapter_timeout:30s default}, &context)` draining 500 pending intents. Each tick does reclaim + provider reconciliation scan + ambiguity scan + provider-scoped claim + per-intent `mark_in_flight` + in-process immediate `Accepted` adapter call (outside DB connection) + fenced `record_attempt_result` with synchronous receipt. Harness asserts every tick reports `claimed==accepted`, zero stale/retry/failed/unknown/needs_review/reclaimed/reconciled/processed, 500 adapter calls with unique intent/attempt/idempotency keys, 500 accepted intents, 500 attempt rows and 500 receipts before publishing.
- Single sequential client, tokio `current_thread`, pool max 20 (`OPENENGAGE_DB_MAX_CONNECTIONS` unset), no `RUST_LOG`, no fixture overrides; `DeploymentContext("int-001", "benchmark")` passed to runtime entry points.
- Sampling caveat (nearest-rank, no interpolation): claim n=100 (5/run × 20); attempt tick n=400 (20/run × 20). p50/p95/p99 for claim are rank 50/100, 95/100 and 99/100; p50/p95/p99 for attempt tick are rank 200/400, 380/400 and 396/400.
- Reproduce:

```sh
OPENENGAGE_PG18_CONTAINER=oe-pg18-int001-w OPENENGAGE_PG18_PORT=55482 bench/postgres18/disposable.sh up
CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=0 cargo build -p open-engage-engine --example side_effect_ledger_bench --release --offline
# untimed warm-up run (excluded from raw)
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55482/postgres \
OPENENGAGE_LEDGER_BENCH_RUNS=1 target/release/examples/side_effect_ledger_bench > /dev/null
# measured run
/usr/bin/time -l sh -c 'OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55482/postgres \
OPENENGAGE_LEDGER_BENCH_RUNS=20 target/release/examples/side_effect_ledger_bench > raw/results.jsonl 2> raw/progress.log' 2> raw/time.txt
```

## Results (Measured (this goal), throughput Calculated)

Sample-level nearest-rank percentiles:

| Operation | n | min | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Claim batch (100 intents) latency ms | 100 | 4.92 | 7.61 | 17.86 | 23.77 | 66.19 |
| Attempt tick batch (25 intents) latency ms | 400 | 60.21 | 92.35 | 195.27 | 258.46 | 438.99 |
| Calculated per-intent attempt latency ms (tick ms / 25) | 400 | 2.41 | 3.69 | 7.81 | 10.34 | 17.56 |

Per-run values (median / min / max of per-run medians or calculated wall throughput):

| Series | median | min | max | run spread `(max-min)/median` |
| --- | ---: | ---: | ---: | ---: |
| Claim batch median latency ms | 7.33 | 5.47 | 12.74 | 99.1% |
| Claim phase throughput intents/s (wall) | 12885 | 4153 | 15900 | 91.2% |
| Attempt tick median batch latency ms | 86.26 | 70.47 | 171.22 | 116.8% |
| Attempt phase throughput intents/s (wall) | 264.6 | 145.2 | 349.8 | 77.3% |

- **Calculated throughput at p50 (formula: intents / p50 latency):** claim 13132.1 intents/s (100 / 7.6149 ms); attempt batch 270.7 intents/s (25 / 92.3480 ms). Sample-level calculated-throughput percentiles (nearest-rank): claim min 1510.91/s, p50 13111.53/s, p95 18467.65/s, p99 19556.88/s, max 20322.11/s; attempt tick min 56.95/s, p50 270.48/s, p95 369.65/s, p99 398.28/s, max 415.23/s. All per-run values are in `summary.json`.
- **Correctness:** all 20 runs passed; `final.complete=true`; raw JSONL 582 lines (1 meta, 20 setup, 20 fixture, 100 claim, 400 attempt_tick, 20 run_summary, 20 teardown, 1 final); all claim/tick samples `ok=true`; zero stale/retry/failed/unknown/needs_review/reclaimed/processed outcomes and harness-asserted `reconciled=0`; payload SQL jsonb bytes 514–518; all 20 fixture hashes recorded; each run verified 500 accepted intents, 500 attempt rows, 500 receipts and 500 distinct adapter calls with unique idempotency keys.
- **Setup/fixture (separate from timed samples):** migration setup median 212.25 ms (min 191.07–max 361.94); fixture seed median 1580.70 ms (min 1080.21–max 3875.63).
- **Process:** `time -l` real 87.80 s, maximum resident set size 10911744 bytes (user 3.27 s, sys 2.43 s; peak memory footprint 1229632 bytes).

## Variance note (methodology §4)

Run spread is `(max-min)/median` (methodology §4 median range). All four per-run series exceed the 20% guideline on this shared Apple M1 development host: claim median latency 99.06%, claim throughput 91.17%, attempt tick median latency 116.80%, attempt throughput 77.29%. Claim latency medians range 5.4703–12.7357 ms; attempt tick medians range 70.4671–171.2169 ms, with fast runs ([1, 2, 3, 4, 6, 8, 9, 10, 12, 13, 14, 18, 20]) below 100 ms and slower runs ([5, 7, 15, 16, 17]) at or above 120 ms. Single-sample maxima (claim 66.1851 ms in run 11; attempt tick 438.9857 ms in run 17) were retained. Host load averages were 7.28/5.14/4.80 before and 6.29/5.22/4.86 after the measured run; concurrent `cargo test` processes from another worktree (`sto-003-compaction`) were observed using the shared `CARGO_TARGET_DIR` during the run alongside shared desktop/host activity. The run count is 20 (claim n=100, attempt tick n=400) after an untimed warm-up and the spread persisted. No outlier was removed and `raw/results.jsonl` is unchanged. Sample-level percentiles (n=100/400) are reported alongside full per-run values; numbers are measurements on this environment, not capacity targets or service-level guarantees.

## Verdict

The INT-001 ledger claim and accepted-attempt persistence path is functional and fully checked on disposable PostgreSQL 18 at commit `a2be6222bc94349b60d9387c295c6569eeed38cb`. On this host, claim batches of 100 intents complete in `7.61` ms p50 (`17.86` ms p95, `23.77` ms p99; median per-run wall throughput `12885` intents/s), and a 25-intent tick iteration completes in `92.35` ms p50 (`195.27` ms p95, `258.46` ms p99; calculated `3.69` ms per intent p50; median per-run wall throughput `264.6` intents/s) with an immediate in-process adapter. Variance is high and disclosed; these are not capacity commitments.

## Limitations / threats to validity

- Single shared development machine (Apple M1, 8 logical CPUs, 16 GiB RAM), Docker loopback, no CPU/memory limits, default PostgreSQL settings, release build; co-tenant/host scheduling and concurrent cargo tests from another worktree produced the disclosed >20% run spread.
- In-process fake adapter returns immediate `Accepted` with no network/provider latency; measurements cover ledger reclaim/reconciliation scan, claim, `mark_in_flight`, fenced outcome commit, attempt row and synchronous receipt persistence only. Adapter timeout default 30s was not triggered.
- Synthetic deterministic JSON payload (SQL jsonb text 514–518 bytes), not real provider payloads; only the accepted happy path is timed. Retry backoff, ambiguous/unknown handling, timeout, reconciliation, dispositions/replay, lease expiry/reclaim, duplicate callbacks, stale fencing rejection and concurrent claims/dispositions are covered by `crates/engine/tests/side_effect_ledger.rs`, not by latency numbers here.
- No mixed workload, concurrent workers/queues, provider rate limits, WAL/disk growth, crash injection or EXPLAIN plans were benchmarked.
- This artifact contains only the final 20-run measured output at clean commit `a2be6222bc94349b60d9387c295c6569eeed38cb` (binary hash in `environment.txt`); the earlier `20261231T213044Z` and `20270101T051128Z` artifacts are historical/superseded and must not be cited for the final code.

## Artifact contents

- `raw/results.jsonl`, `raw/progress.log`, `raw/time.txt` — raw JSONL records (582 lines), harness stderr (empty) and `/usr/bin/time -l` output.
- `config.json`, `fixture-manifest.json`, `environment.txt` — knobs, fixture hashes/counts, commit/build/host/PostgreSQL settings and host load.
- `source/` — verbatim copies of the measured harness, storage/engine integration modules, redaction policy module and migrations 0022 + 0023 at `a2be6222bc94349b60d9387c295c6569eeed38cb`.
- `summary.json`, `summary.md` — aggregates, per-run values, percentiles, checks, variance note, limitations.
- `SHA256SUMS` — SHA-256 of every artifact file except itself (15 files), computed last.

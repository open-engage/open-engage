> **SUPERSEDED / HISTORICAL — do not cite for the final INT-001 code.**
> Measured at commit `7875013f1a2d29d1e297bbcbddcb5818527559c7` (migration head 23), before the
> independent re-review fixes in `a2be6222bc94349b60d9387c295c6569eeed38cb` (migration 0023 dedupe/constraint fixes,
> adapter timeout, provider reconciliation, redaction, metrics and alert rules). Raw data and source snapshots are
> unchanged; only this notice and the corresponding `SHA256SUMS` entries were updated.
> Current artifact: `benchmarks/results/INT-001/20270101T065928Z/` at commit
> `a2be6222bc94349b60d9387c295c6569eeed38cb` (migration head 23).

# INT-001 — Unified side-effect ledger claim/attempt benchmark

- **Task:** INT-001
- **Run:** `20270101T051128Z`
- **Evidence label:** **Measured (this goal)** for latency/throughput inputs from `raw/results.jsonl` and `raw/time.txt`; throughput and per-intent values are **Calculated** from measured latencies. See `summary.json` for machine-readable aggregates.
- **Commit:** `7875013f1a2d29d1e297bbcbddcb5818527559c7` on branch `desxz/int-001-side-effect-ledger`, clean source tree at run time (`working_tree_status=""`); artifact files were untracked until the follow-up docs commit. Migration head 23 (`0022_side_effect_ledger.sql` + `0023_side_effect_ledger_review_fixes.sql`).
- **Harness:** `crates/engine/examples/side_effect_ledger_bench.rs` (release build, binary `sha256 80cc8e7ff37bc4569c42e0a5a88c56a732928756e09aca195501d3a453deff36`, size 6,217,200 bytes; source copy under `source/`).
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64 in disposable Docker container `oe-pg18-int001-w` (`postgres:18`, loopback `127.0.0.1:55482->5432`, no CPU/memory limits), default settings (`shared_buffers=128MB`, `work_mem=4MB`, `effective_cache_size=4GB`, `fsync=on`, `synchronous_commit=on`, `wal_compression=off`).
- **Host load:** shared Apple M1 development host with significant co-tenant activity (load averages 9.95/6.10/5.33 before and 5.52/5.73/5.27 after the run: Brave Browser, WindowServer, Orca, opencode, OrbStack, Time Machine backupd and other desktop activity). Variance is disclosed below.

## Question / hypothesis

How fast can the INT-001 ledger claim pending intents (provider-scoped `SKIP LOCKED` batch) and execute an accepted attempt end-to-end through `tick` (reclaim/ambiguity scan + claim + `mark_in_flight` + fenced `record_attempt_result`/receipt persistence) on a disposable PostgreSQL 18 database, with an in-process immediate fake adapter (no network/provider latency)?

## Method

- 20 independent runs, each against a fresh `TestDb::fresh` database (unique `oe_test_<uuid>`, migrated through the active chain to head 23, dropped with `DROP DATABASE ... WITH (FORCE)` on explicit teardown). One untimed full-config warm-up run preceded the measured run and is excluded from raw results.
- Deterministic fixture generator `int-001-fixture-v1` (seed 9001, scope `int-001-benchmark`, provider `bench_provider`): per run 500 claim-phase intents + 500 attempt-phase intents; payload is a synthetic deterministic JSON object whose PostgreSQL `jsonb::text` size is 514–518 bytes (`fixture_text` 432 ASCII chars; renamed from `body` because body/content keys are rejected by the final claim-check redaction policy). Per-run fixture SHA-256 and dedupe scheme are in `fixture-manifest.json`.
- **Claim phase:** 5 samples per run of `claim_due_for_provider(provider, limit=100, lease_ttl=60s)`; each sample returns exactly 100 distinct rows verified as `status=claimed`, `fencing_token=1`, `attempts=1`, lease present. Claim latency excludes pool acquisition and stdout emission; per-run claim wall throughput includes loop/emission overhead.
- **Attempt phase:** 20 ticks per run of `tick(&pool, adapter, LedgerConfig{batch_size:25, lease_ttl:60s}, &context)` draining 500 pending intents. Each tick does reclaim/ambiguity scan + provider-scoped claim + per-intent `mark_in_flight` + in-process immediate `Accepted` adapter call (outside DB connection) + fenced `record_attempt_result` with synchronous receipt. Harness asserts every tick reports `claimed==accepted`, zero stale/retry/failed/unknown/needs_review/reclaimed/processed, 500 adapter calls with unique intent/attempt/idempotency keys, 500 accepted intents, 500 attempt rows and 500 receipts before publishing.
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
| Claim batch (100 intents) latency ms | 100 | 5.20 | 8.11 | 14.10 | 17.27 | 18.51 |
| Attempt tick batch (25 intents) latency ms | 400 | 54.96 | 134.50 | 183.40 | 221.88 | 262.60 |
| Calculated per-intent attempt latency ms (tick ms / 25) | 400 | 2.20 | 5.38 | 7.34 | 8.88 | 10.50 |

Per-run values (median / min / max of per-run medians or calculated wall throughput):

| Series | median | min | max | run spread |
| --- | ---: | ---: | ---: | ---: |
| Claim batch median latency ms | 8.13 | 5.65 | 10.39 | 83.8% |
| Claim phase throughput intents/s (wall) | 10453 | 7470 | 15874 | 112.5% |
| Attempt tick median batch latency ms | 139.05 | 59.18 | 164.01 | 177.2% |
| Attempt phase throughput intents/s (wall) | 174.8 | 156.9 | 401.2 | 155.8% |

- **Calculated throughput at p50 (formula: intents / p50 latency):** claim 12328.9 intents/s (100 / 8.1110 ms); attempt batch 185.9 intents/s (25 / 134.5042 ms). Sample-level calculated-throughput percentiles (nearest-rank): claim min 5402.61/s, p50 12324.50/s, p95 17790.03/s, p99 19102.04/s, max 19220.30/s; attempt tick min 95.20/s, p50 185.61/s, p95 429.36/s, p99 444.77/s, max 454.88/s. All per-run values are in `summary.json`.
- **Correctness:** all 20 runs passed; `final.complete=true`; raw JSONL 582 lines (1 meta, 20 setup, 20 fixture, 100 claim, 400 attempt_tick, 20 run_summary, 20 teardown, 1 final); all claim/tick samples `ok=true`; zero stale/retry/failed/unknown/needs_review/reclaimed/processed outcomes; payload SQL jsonb bytes 514–518; all 20 fixture hashes recorded; each run verified 500 accepted intents, 500 attempt rows, 500 receipts and 500 distinct adapter calls with unique idempotency keys.
- **Setup/fixture (separate from timed samples):** migration setup median 234.18 ms (min 192.13–max 397.22); fixture seed median 2128.07 ms (min 1181.75–max 2855.54).
- **Process:** `time -l` real 99.11 s, maximum resident set size 10633216 bytes (user 3.28 s, sys 2.71 s; peak memory footprint 1229632 bytes).

## Variance note (methodology §4)

All four per-run series exceed the 20% guideline on this shared Apple M1 development host: claim median latency 83.75%, claim throughput 112.50%, attempt tick median latency 177.16%, attempt throughput 155.79%. Per-run results remain bimodal: fast attempt runs (1, 5, 6, 7, 11) have median tick latency ~59–69 ms / wall throughput ~294–401 intents/s, while slow runs are ~106–164 ms / ~157–215 intents/s; claim latency medians range 5.6532–10.3880 ms. Host load averages were 9.95/6.10/5.33 before and 5.52/5.73/5.27 after the measured run, with co-tenant Brave/Orca/OrbStack/Time Machine backupd activity. The run count is 20 (claim n=100, attempt tick n=400) after an untimed warm-up and the spread persisted. No outlier was removed and `raw/results.jsonl` is unchanged. Sample-level percentiles (n=100/400) are reported alongside full per-run values; numbers are measurements on this environment, not capacity targets or service-level guarantees.

## Verdict

The INT-001 ledger claim and accepted-attempt persistence path is functional and fully checked on disposable PostgreSQL 18. On this host, claim batches of 100 intents complete in `8.11` ms p50 (`14.10` ms p95, `17.27` ms p99; median per-run wall throughput `10453` intents/s), and a 25-intent tick iteration completes in `134.50` ms p50 (`183.40` ms p95, `221.88` ms p99; calculated `5.38` ms per intent p50; median per-run wall throughput `174.8` intents/s) with an immediate in-process adapter. Variance is high and disclosed; these are not capacity commitments.

## Limitations / threats to validity

- Single shared development machine (Apple M1, 8 logical CPUs, 16 GiB RAM), Docker loopback, no CPU/memory limits, default PostgreSQL settings, release build; co-tenant/host scheduling produced the disclosed bimodal spread and >20% run spread.
- In-process fake adapter returns immediate `Accepted` with no network/provider latency; measurements cover ledger reclaim/ambiguity scan, claim, `mark_in_flight`, fenced outcome commit, attempt row and synchronous receipt persistence only (including synchronous DB writes, pool acquires and harness JSON emission outside per-sample latency).
- Synthetic deterministic JSON payload (SQL jsonb text 514–518 bytes), not real provider payloads; only the accepted happy path is timed. Retry backoff, ambiguous/unknown handling, dispositions/replay, lease expiry/reclaim, duplicate callbacks, stale fencing rejection and concurrent claims/dispositions are covered by `crates/engine/tests/side_effect_ledger.rs`, not by latency numbers here.
- No mixed workload, concurrent workers/queues, provider rate limits, WAL/disk growth, crash injection or EXPLAIN plans were benchmarked.
- This artifact contains only the final 20-run measured output at clean commit `7875013f1a2d29d1e297bbcbddcb5818527559c7` (binary hash in `environment.txt`); the earlier `20261231T213044Z` artifact at `fdfe7c7` is historical/superseded and must not be cited for the final code.

## Artifact contents

- `raw/results.jsonl`, `raw/progress.log`, `raw/time.txt` — raw JSONL records (582 lines), harness stderr (empty) and `/usr/bin/time -l` output.
- `config.json`, `fixture-manifest.json`, `environment.txt` — knobs, fixture hashes/counts, commit/build/host/PostgreSQL settings and host load.
- `source/` — verbatim copies of the measured harness, storage/engine integration modules, redaction policy module and migrations 0022 + 0023 at `7875013f1a2d29d1e297bbcbddcb5818527559c7`.
- `summary.json`, `summary.md` — aggregates, per-run values, percentiles, checks, variance note, limitations.
- `SHA256SUMS` — SHA-256 of every artifact file except itself (15 files), computed last.

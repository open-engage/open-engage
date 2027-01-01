> **SUPERSEDED / HISTORICAL — do not cite for the final INT-001 code.**
> Measured at commit `fdfe7c7f0595ad167228bde7a8441e4128b00435` (migration head 22), before the
> independent-review fixes in `6b5546f`, `0653cd5`, and `7875013`. Raw data and source snapshots are
> unchanged; only this notice and the corresponding `SHA256SUMS` entries were updated.
> Superseded artifact: `benchmarks/results/INT-001/20270101T051128Z/` at commit
> `7875013f1a2d29d1e297bbcbddcb5818527559c7` (migration head 23).
> Current artifact: `benchmarks/results/INT-001/20270101T065928Z/` at commit
> `a2be6222bc94349b60d9387c295c6569eeed38cb` (migration head 23).
> Correction: this historical README states `shared_buffers=16MB`; the observed PostgreSQL 18
> default was `shared_buffers=128MB` (the current artifact records the observed settings).

# INT-001 — Unified side-effect ledger claim/attempt benchmark

- **Task:** INT-001
- **Run:** `20261231T213044Z`
- **Evidence label:** **Measured (this goal)** for latency/throughput inputs from `raw/results.jsonl` and `raw/time.txt`; throughput and per-intent values are **Calculated** from measured latencies. See `summary.json` for machine-readable aggregates.
- **Commit:** `fdfe7c7f0595ad167228bde7a8441e4128b00435` on branch `desxz/int-001-side-effect-ledger`, clean source tree at run time (`working_tree_status=""`); artifact files were untracked until the follow-up docs commit.
- **Harness:** `crates/engine/examples/side_effect_ledger_bench.rs` (release build, binary `sha256 007897ff77a7fd40e73c78279358d9a3624ae6ab4b51e30db763202867f7902b`, size 5,933,856 bytes; source copy under `source/`).
- **PostgreSQL:** PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64 in disposable Docker container `oe-pg18-int001-w` (`postgres:18`, loopback `127.0.0.1:55482->5432`, no CPU/memory limits), default settings (`shared_buffers=16MB`, `work_mem=4MB`, `fsync=on`, `synchronous_commit=on`, `wal_compression=off`).

## Question / hypothesis

How fast can the INT-001 ledger claim pending intents (provider-scoped `SKIP LOCKED` batch) and execute an accepted attempt end-to-end through `tick` (claim + `mark_in_flight` + fenced `record_attempt_result`/receipt persistence) on a disposable PostgreSQL 18 database, with an in-process immediate fake adapter (no network/provider latency)?

## Method

- 7 independent runs, each against a fresh `TestDb::fresh` database (unique `oe_test_<uuid>`, migrated through the active chain to head 22, dropped with `DROP DATABASE ... WITH (FORCE)` on explicit teardown). One untimed full-config warm-up run preceded the measured run and is excluded from raw results.
- Deterministic fixture generator `int-001-fixture-v1` (seed 9001, scope `int-001-benchmark`, provider `bench_provider`): per run 500 claim-phase intents + 500 attempt-phase intents; payload is a synthetic deterministic JSON object whose PostgreSQL `jsonb::text` size is 506–510 bytes (`body` 432 ASCII chars). Per-run fixture SHA-256 and dedupe scheme are in `fixture-manifest.json`.
- **Claim phase:** 5 samples per run of `claim_due_for_provider(provider, limit=100, lease_ttl=60s)`; each sample returns exactly 100 distinct rows verified as `status=claimed`, `fencing_token=1`, `attempts=1`, lease present. Claim latency excludes pool acquisition and stdout emission; per-run claim wall throughput includes loop/emission overhead.
- **Attempt phase:** 20 ticks per run of `tick(&pool, adapter, LedgerConfig{batch_size:25, lease_ttl:60s})` draining 500 pending intents. Each tick does provider-scoped claim + per-intent `mark_in_flight` + in-process immediate `Accepted` adapter call (outside DB connection) + fenced `record_attempt_result` with synchronous receipt. Harness asserts every tick reports `claimed==accepted`, zero stale/retry/failed/unknown/processed, 500 adapter calls with unique intent/attempt/idempotency keys, 500 accepted intents, 500 attempt rows and 500 receipts before publishing.
- Single sequential client, tokio `current_thread`, pool max 20 (`OPENENGAGE_DB_MAX_CONNECTIONS` unset), no `RUST_LOG`, no fixture overrides.
- Sampling caveat (nearest-rank, no interpolation): claim n=35 (5/run × 7); attempt tick n=140 (20/run × 7). p95/p99 for claim are rank 34/35 and 35/35; p99 for attempt tick is rank 139/140.
- Reproduce:

```sh
OPENENGAGE_PG18_CONTAINER=oe-pg18-int001-w OPENENGAGE_PG18_PORT=55482 bench/postgres18/disposable.sh up
CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=0 cargo build -p open-engage-engine --example side_effect_ledger_bench --release --offline
# untimed warm-up run (excluded from raw)
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55482/postgres \
OPENENGAGE_LEDGER_BENCH_RUNS=1 target/release/examples/side_effect_ledger_bench > /dev/null
# measured run
/usr/bin/time -l sh -c 'OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55482/postgres \
OPENENGAGE_LEDGER_BENCH_RUNS=7 target/release/examples/side_effect_ledger_bench > raw/results.jsonl 2> raw/progress.log' 2> raw/time.txt
```

## Results (Measured (this goal), throughput Calculated)

Sample-level nearest-rank percentiles:

| Operation | n | min | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Claim batch (100 intents) latency ms | 35 | 4.13 | 5.34 | 11.47 | 16.06 | 16.06 |
| Attempt tick batch (25 intents) latency ms | 140 | 43.59 | 94.24 | 162.84 | 194.25 | 236.43 |
| Calculated per-intent attempt latency ms (tick ms / 25) | 140 | 1.74 | 3.77 | 6.51 | 7.77 | 9.46 |

Per-run values (median / min / max of per-run medians or calculated wall throughput):

| Series | median | min | max | run spread |
| --- | ---: | ---: | ---: | ---: |
| Claim batch median latency ms | 5.24 | 4.47 | 7.69 | 71.9% |
| Claim phase throughput intents/s (wall) | 17384 | 9862 | 19948 | 102.3% |
| Attempt tick median batch latency ms | 105.13 | 46.12 | 118.87 | 157.7% |
| Attempt phase throughput intents/s (wall) | 218.9 | 194.0 | 504.4 | 160.0% |

- **Calculated throughput at p50 (formula: intents / p50 latency):** claim 18709 intents/s (100 / 5.34 ms); attempt batch 265 intents/s (25 / 94.24 ms). Sample-level calculated-throughput percentiles (claim p50 18709/s, p95 23333/s; attempt tick p50 262/s, p95 555/s) and all per-run values are in `summary.json`.
- **Correctness:** all 7 runs passed; `final.complete=true`; final line count 205 (1 meta, 7 setup, 7 fixture, 35 claim, 140 attempt_tick, 7 run_summary, 7 teardown, 1 final); all claim/tick samples `ok=true`; zero stale/retry/failed/unknown/processed outcomes; payload SQL jsonb bytes 506–510; each run verified 500 accepted intents, 500 attempt rows, 500 receipts and 500 distinct adapter calls.
- **Setup/fixture (separate from timed samples):** migration setup median 200.34 ms (min 189.17–max 290.02); fixture seed median 1298.77 ms (min 925.83–max 2372.21).
- **Process:** `time -l` real 26.09 s, maximum resident set size 10715136 bytes.

## Variance note (methodology §4)

All four per-run series exceed the 20% guideline on this shared Apple M1 development host: claim median latency 71.9%, claim throughput 102.3%, attempt tick median latency 157.7%, attempt throughput 160.0%. Per-run results are bimodal (e.g. attempt throughput runs 1 and 7 ≈393/504 intents/s vs runs 2–6 ≈194–281 intents/s; claim latency median 4.47–7.69 ms). The run count was raised from 5 to 7 after an untimed warm-up; the spread remained. No outlier was removed and `raw/results.jsonl` is unchanged. Sample-level medians (n=35 claim, n=140 tick) are reported alongside full per-run values; numbers are measurements on this environment, not capacity targets or service-level guarantees.

## Verdict

The INT-001 ledger claim and accepted-attempt persistence path is functional and fully checked on disposable PostgreSQL 18. On this host, claim batches of 100 intents complete in `5.34` ms p50 (`11.47` ms p95; median per-run wall throughput `17384` intents/s), and a 25-intent tick iteration completes in `94.24` ms p50 (`162.84` ms p95; calculated `3.77` ms per intent p50; median per-run wall throughput `218.9` intents/s) with an immediate in-process adapter. Variance is high and disclosed; these are not capacity commitments.

## Limitations / threats to validity

- Single shared development machine (Apple M1, 8 logical CPUs, 16 GiB RAM), Docker loopback, no CPU/memory limits, default PostgreSQL settings, release build; co-tenant/host scheduling produced the disclosed bimodal spread.
- In-process fake adapter returns immediate `Accepted` with no network/provider latency; measurements cover ledger claim, `mark_in_flight`, fenced outcome commit, attempt row and synchronous receipt persistence only (including synchronous DB writes, pool acquires and harness JSON emission outside per-sample latency).
- Synthetic deterministic JSON payload (SQL jsonb text 506–510 bytes), not real provider payloads; only the accepted happy path is timed. Retry backoff, ambiguous/unknown handling, dispositions/replay, lease expiry/reclaim, duplicate callbacks, stale fencing rejection and concurrent claims/dispositions are covered by `crates/engine/tests/side_effect_ledger.rs`, not by latency numbers here.
- No mixed workload, concurrent workers/queues, provider rate limits, EXPLAIN plans, WAL/disk growth or crash injection were benchmarked.
- The first measured run (5 runs) and warm-up run are not published; this artifact contains only the final 7-run measured output at clean commit `fdfe7c7f0595ad167228bde7a8441e4128b00435` (binary hash in `environment.txt`).

## Artifact contents

- `raw/results.jsonl`, `raw/progress.log`, `raw/time.txt` — raw JSONL records (205 lines), harness stderr (empty) and `/usr/bin/time -l` output.
- `config.json`, `fixture-manifest.json`, `environment.txt` — knobs, fixture hashes/counts, commit/build/host/PostgreSQL settings.
- `source/` — verbatim copies of the measured harness, storage/engine integration modules and migration 0022 at `fdfe7c7f0595ad167228bde7a8441e4128b00435`.
- `summary.json`, `summary.md` — aggregates, per-run values, percentiles, checks, variance note, limitations.
- `SHA256SUMS` — SHA-256 of every artifact file except itself, computed last.

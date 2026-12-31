# WF-001 workflow runtime bounded claim/tick benchmark

- **Question:** How fast does the WF-001 runtime claim a bounded batch of running runs and execute one bounded worker tick (claim + deterministic replay + history append + state transition) on PostgreSQL 18, and what is the claim-batch latency by batch size?
- **Task:** WF-001 — durable workflow runtime (versioning, history, deterministic replay).
- **Date (UTC):** 2026-12-31T21:42:10Z (run id `20261231T214210Z`).
- **Status:** complete; all correctness checks passed; **Measured (this goal)** — not a capacity or SLO guarantee.

## Result (Measured, this goal)

Harness: `crates/engine/examples/workflow_runtime_benchmark.rs` at source commit
`c7a8ba616c5d5fc9a56aba28345b8433de1791a7` (clean tree), debug build, shared Apple M1
(16 GiB, 8 logical CPUs), local Docker loopback PostgreSQL 18.7 (default settings). 7
independent `TestDb::fresh` runs per batch size x 5 samples/run (n=35 samples per series),
seed 9001, 21 fresh databases, 105 claim samples, 105 ticks, 1,715 completed runs, 3,430
history events appended; all samples verified.

| Batch | Claim latency ms (run-median median; min–max; spread) | Claim samples p50 / p95 / max ms | Tick latency ms (run-median median; min–max; spread) | Tick samples p50 / p95 / max ms | Tick throughput runs/s (run-median median; min–max) |
| ---: | --- | --- | --- | --- | --- |
| 1 | 0.361 (0.354–0.451; 26.9%) | 0.366 / 1.067 / 1.140 | 8.428 (8.258–9.193; 11.1%) | 8.938 / 13.070 / 27.912 | 118.65 (108.78–121.09) |
| 16 | 0.728 (0.708–0.806; 13.5%) | 0.728 / 1.736 / 2.080 | 33.703 (32.051–41.523; 28.1%) | 34.520 / 68.119 / 115.139 | 474.73 (385.33–499.21) |
| 32 | 1.074 (1.019–1.276; 24.0%) | 1.083 / 1.768 / 1.790 | 60.382 (55.094–77.622; 37.3%) | 61.665 / 80.972 / 83.692 | 529.96 (412.26–580.82) |

Fresh-database migration setup (excluded from timed samples): n=21, median 266.890 ms
(min 253.919–max 370.647, p95 310.961). Process wall time 18.40 s (includes setup and
teardown), max RSS 12,697,600 bytes.

## Method

- Each sample starts `batch_size` complete-step runs via `WorkflowRuntime::start` (fixture
  preparation untimed), measures one `claim_runs` transaction that is rolled back
  (`claim_batch` latency), then times one `tick_with_budget(batch_size)` that claims and
  completes the batch. The tick series includes the idle phases of the worker loop
  (task-lease reclaim, run-lease reclaim, claim+advance, pending signals, due timers,
  activities, dead activities, task lag query).
- Fixture: one `generic` definition revision 1 with a single `complete` step (checksum
  `852c3c0534260ad126bf566cbdc2d810b3c728f00d16eea8c59ff1d54776a35b`), deterministic run
  UUIDs from `(seed, batch_size, run, sample, item)`, fresh `TestDb::fresh` (migrated to
  head 22) per run, teardown on success and failure.
- Correctness before publishing: every tick asserts `runs_claimed == runs_advanced ==
  batch_size`, metrics `runs_completed` delta `== batch_size`, `history_events_appended`
  delta `== 2 * batch_size`, every run `completed`, and every run history exactly
  `[RunStarted, NodeEntered, RunCompleted]`. All 105 claim and 105 tick samples passed.
- Statistics: nearest-rank percentiles; per-run median of 5 samples, then median/min/max
  across 7 independent runs. No outliers removed. Spread = (max - median)/median across
  per-run medians.

## Caveats / threats to validity

- Debug build (release not built), single shared Apple M1 host with possible concurrent
  agent/build activity, Docker Desktop loopback networking; not isolated CPU/DB.
- Synthetic complete-step workload only: no activities, timers, signals, retries/backoff,
  multi-step graphs, signals dedupe or mixed workload. Results do not cover those paths
  or capacity/SLO claims.
- Spread exceeds the methodology 20% guideline for claim batch 1 (26.9% on a 0.36 ms
  median, absolute ~0.10 ms), claim batch 32 (24.0%, ~0.26 ms), tick batch 16 (28.1%) and
  tick batch 32 (37.3%, ~22.5 ms). Raw samples unchanged; co-tenant noise is disclosed,
  not corrected. Tick sample n=35 per batch size; p95 is rank 34 of 35; p99/p99.9 are not
  measured.
- Setup migration time is reported separately and includes `TestDb::fresh` database
  creation + full migration chain.

## Reproduce

```sh
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55481/postgres \
OPENENGAGE_WORKFLOW_BENCH_RUNS=7 OPENENGAGE_WORKFLOW_BENCH_SAMPLES=5 \
CARGO_TARGET_DIR=/Users/muratgun/orca/workspaces/open-engage/melusine/target \
cargo run -p open-engage-engine --example workflow_runtime_benchmark --offline
```

## Artifact layout

- `README.md` — this file.
- `environment.txt` — commit, build profile, binary/lock hashes, host/OS/CPU/RAM, PostgreSQL
  version/settings, process timing, command.
- `config.json` — harness knobs, runtime config, workload definition.
- `fixture-manifest.json` — deterministic fixture definition/counts/checks and raw hash.
- `summary.json` / `summary.md` — exact aggregates, per-run medians, caveats.
- `raw/results.jsonl` — one JSON record per setup/fixture/claim_batch/tick/meta/final event.
- `raw/progress.log`, `raw/time.txt` — harness progress and `/usr/bin/time -l`.
- `source/workflow_runtime_benchmark.rs` — harness source copy at the commit.
- `SHA256SUMS` — hashes of every file above, generated last.

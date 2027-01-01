# WF-001 workflow runtime bounded claim/tick benchmark

- **Question:** How fast does the WF-001 runtime claim a bounded batch of running runs and execute one bounded worker tick (claim + deterministic replay + history append + state transition) on PostgreSQL 18, and what is the claim/tick latency distribution by batch size?
- **Task:** WF-001 — durable workflow runtime (versioning, history, deterministic replay).
- **Date (UTC):** 2027-01-01T06:08:57Z (run id `20270101T060857Z`).
- **Status:** complete; all correctness checks passed; **Measured (this goal)** — not a capacity or SLO guarantee. Supersedes `20261231T214210Z` (old artifact retained unchanged; see lineage note below).

## Result (Measured, this goal)

Harness: `crates/engine/examples/workflow_runtime_benchmark.rs` at source commit `9758ac3e08ec96fc9c682e37188264cfb680670a` (clean tree), debug build, shared Apple M1 (16 GiB, 8 logical CPUs), local Docker loopback PostgreSQL 18.7 (default settings). 20 independent `TestDb::fresh` runs per batch size x 20 samples/run (n=400 samples per series), seed 9001, 60 fresh databases, 1,200 claim samples, 1,200 ticks, 19,600 completed runs, 39,200 history events appended; all samples verified.

| Batch | Claim latency ms (run-median median; min–max; spread) | Claim samples p50 / p95 / p99 / p99.9 / max ms (n=400) | Tick latency ms (run-median median; min–max; spread) | Tick samples p50 / p95 / p99 / p99.9 / max ms (n=400) | Tick throughput runs/s (run-median median; min–max) |
| ---: | --- | --- | --- | --- | --- |
| 1 | 0.302 (0.238–0.647; 135.3%) | 0.314 / 1.171 / 1.620 / not measured / 2.619 | 8.318 (6.344–19.766; 161.4%) | 9.039 / 19.741 / 40.058 / not measured / 158.457 | 121.21 (50.59–157.63) |
| 16 | 0.927 (0.793–1.209; 45.0%) | 0.931 / 1.687 / 2.248 / not measured / 3.604 | 51.051 (47.061–115.540; 134.1%) | 53.367 / 269.484 / 502.652 / not measured / 681.225 | 313.60 (138.48–339.98) |
| 32 | 1.305 (1.175–1.423; 18.9%) | 1.296 / 1.893 / 3.493 / not measured / 7.017 | 95.498 (84.814–109.803; 26.2%) | 96.098 / 362.776 / 631.800 / not measured / 1103.941 | 335.39 (291.44–377.32) |

Fresh-database migration setup (excluded from timed samples): n=60, median 299.595 ms (min 267.541–max 621.338, p95 440.474 ms). Process wall time 201.27 s (includes setup and teardown), max RSS 14,237,696 bytes.

## Method

- Each sample starts `batch_size` complete-step runs via `WorkflowRuntime::start` (fixture preparation untimed), measures one `claim_runs` transaction that is rolled back (`claim_batch` latency), then times one `tick_with_budget(batch_size)` that claims and completes the batch. The tick series includes the idle phases of the worker loop (task-lease reclaim, run-lease reclaim, claim+advance, pending signals, due timers, activities, dead-task sweep, gauges/task-lag queries).
- Fixture: one `generic` definition revision 1 with a single `complete` step (checksum `852c3c0534260ad126bf566cbdc2d810b3c728f00d16eea8c59ff1d54776a35b`), deterministic run UUIDs from `(seed, batch_size, run, sample, item)`, fresh `TestDb::fresh` (migrated to head 22) per run, teardown on success and failure.
- Correctness before publishing: every claim sample asserts all `batch_size` runs were claimed; every tick asserts `runs_claimed == runs_advanced == batch_size`, metrics `runs_completed` delta `== batch_size`, `history_events_appended` delta `== 2 * batch_size`, every run `completed`, and every run history exactly `[RunStarted, NodeEntered, RunCompleted]`. All 1,200 claim and 1,200 tick samples passed.
- Statistics: nearest-rank percentiles over all 400 samples per series (`p50`/`p95`/`p99`/`max`, no interpolation, no outlier removal). Per-run median of 20 samples, then median/min/max across 20 independent runs. Spread = `(max - min) / median` across per-run medians. p99 is measured at n=400 (rank 396); **p99.9 is not measured (n=400 < 1000)** per methodology and is shown as `not measured` rather than invented.

## Caveats / threats to validity

- Debug build (release not built), single shared Apple M1 host with co-tenant agent/build activity (1,439,092 involuntary context switches in `raw/time.txt`), Docker Desktop loopback networking; not isolated CPU/DB.
- Synthetic complete-step workload only: no activities, timers, signals, retries/backoff, multi-step graphs, mixed workload or capacity/SLO claims.
- Variance waiver: spread exceeds the methodology 20% guideline for claim_batch_latency_ms batch_size=1 (135.3%), tick_latency_ms batch_size=1 (161.4%), tick_throughput_runs_per_sec batch_size=1 (88.3%), claim_batch_latency_ms batch_size=16 (45.0%), tick_latency_ms batch_size=16 (134.1%), tick_throughput_runs_per_sec batch_size=16 (64.3%), tick_latency_ms batch_size=32 (26.2%), tick_throughput_runs_per_sec batch_size=32 (25.6%). The harness caps runs and samples at 20 each; this run already used the maximum (20 x 20 = n=400 per series/batch). Raw samples are unchanged and no outliers were removed or runs cherry-picked; co-tenant noise is disclosed rather than corrected. The old artifact had a different formula text than its values; this run uses the corrected `(max - min) / median` formula throughout.
- p99.9 is not measured with n=400 samples (< 1,000 required); the tick sample maximum is reported for context.
- Setup migration time is reported separately and includes `TestDb::fresh` database creation + full migration chain.

## Lineage / superseded artifact

`benchmarks/results/WF-001/20261231T214210Z` is kept unchanged for audit. It is superseded by this run: its README/summary text described spread as `(max - median) / median` while its computed values used `(max - min) / median`, and it had only n=35 samples per series with no p99. This rerun corrects the formula, increases to the harness maximum n=400 samples per series (p99 measured; p99.9 still not measured), and discloses the >20% spread waiver.

## Reproduce

```sh
OPENENGAGE_TEST_DATABASE_URL=postgres://openengage:oe_test_pass@127.0.0.1:55481/postgres \
OPENENGAGE_WORKFLOW_BENCH_RUNS=20 OPENENGAGE_WORKFLOW_BENCH_SAMPLES=20 \
CARGO_TARGET_DIR=/Users/muratgun/orca/workspaces/open-engage/melusine/target \
cargo run -p open-engage-engine --example workflow_runtime_benchmark --offline
```

## Artifact layout

- `README.md` — this file.
- `environment.txt` — commit, build profile, binary/lock hashes, host/OS/CPU/RAM, PostgreSQL version/settings, process timing, command.
- `config.json` — harness knobs, runtime config, workload definition.
- `fixture-manifest.json` — deterministic fixture definition/counts/checks and raw hash.
- `summary.json` / `summary.md` — exact aggregates, per-run medians, percentiles, caveats, variance waiver.
- `raw/results.jsonl` — one JSON record per setup/fixture/claim_batch/tick/meta/final event.
- `raw/progress.log`, `raw/time.txt` — harness progress and `/usr/bin/time -l`.
- `source/workflow_runtime_benchmark.rs` — harness source copy at the commit.
- `SHA256SUMS` — hashes of every file above, generated last.

# Experimental results and protocols (EXP-001..EXP-008)

Status: **EXP-001, EXP-002, EXP-003, EXP-004, EXP-007 and EXP-008 are completed and reported (Measured (this goal)); EXP-003 quiet-host run `20261231T192823Z` satisfies methodology §4 on all 12 `total_ms` variants (max 14.03%) and recommends per-column chunks under the pre-registered rule (wide projection ~17–18% slower; storage +0.55%; owner decision pending); EXP-004's clean run `20261231T181339Z` passes 435/435 checks (19/19 tests, 5/5 fault scenarios) and records 2× compaction headroom sufficient / 1.3× insufficient, with an explicit >20% row-log WAL variance waiver (`row_log_1m_reference` 23.24% spread; run 3 checkpoint/autovacuum noise disclosed); EXP-008 is a provisional 3-run single-host baseline with synthetic `drill.*` tables and >20% spread; EXP-001 measures Python bindings only and its latency is provisional per methodology §4 run-to-run variance; its Rust integration gate remains open; EXP-005..EXP-006 have implemented harnesses under `experiments/` but measurement is deferred (code-first pass; no numbers fabricated).**
Date: 2026-12-31. Repository state at blueprint: HEAD `4606307`; EXP-001 run base `073eec6` on branch `desxz/exp-001-analytics-bakeoff`; EXP-002 was measured on base commit `1bb213e`; EXP-007 was measured on base commit `30a248e`; EXP-008 was measured on base commit `db6a90a` on branch `desxz/exp-008-backup-restore-drill` with isolated harness/artifacts; EXP-003 was measured on branch `desxz/exp-003-block-vs-columns` (run `20261231T192823Z` on final harness `e137f38`, base `db6a90a`) with superseded prior runs kept under `benchmarks/results/EXP-003/`; EXP-004 was measured on branch `desxz/exp-004-wal-amplification` (run `20261231T181339Z`, base `30a248e`) with a failed attempt disclosed under `benchmarks/results/EXP-004/` (see [EXP-001 evidence](../evidence/EXP-001.md), [EXP-002 evidence](../evidence/EXP-002.md), [EXP-003 evidence](../evidence/EXP-003.md), [EXP-004 evidence](../evidence/EXP-004.md), [EXP-007 evidence](../evidence/EXP-007.md), [EXP-008 evidence](../evidence/EXP-008.md)).

Only EXP-001, EXP-002, EXP-003, EXP-004, EXP-007 and EXP-008 were executed on 2026-12-31; no numbers in the remaining
result templates are real. EXP-004's authoritative published run `benchmarks/results/EXP-004/20261231T181339Z/`
is **Measured (this goal)**; its first attempt (`20261231T172626Z`) failed before the null-slot digest fix and is
disclosed, not cited, in [EXP-004 evidence](../evidence/EXP-004.md). EXP-003's authoritative published run `benchmarks/results/EXP-003/20261231T192823Z/`
is **Measured (this goal)** on a quiet host with §4 satisfied on all 12 `total_ms` variants; the prior
pre-fix `20261231T183205Z` and noisy `20261231T185750Z` runs are kept unchanged and marked superseded
in evidence. EXP-008's published run `benchmarks/results/EXP-008/20261231T182911Z/`
is **Measured (this goal)** but is a provisional 3-run single-host baseline with synthetic
`drill.*` tables and >20% run spread (see its limitations). EXP-001's published run under
`benchmarks/results/EXP-001/20261231T162427Z/` is **Measured (this goal)** and it measures
Python bindings, not Rust binaries/FFI (see its limitations). Historical measurements
quoted as context are labelled **Measured (historical)** and come from the archived
2026-12-30 capacity plan. Each experiment follows
[`methodology.md`](methodology.md) (disposable PostgreSQL via `TestDb::fresh`, ≥5 runs,
nearest-rank percentiles with sample-size caveat, correctness checks before timing, raw
artifacts under `benchmarks/results/<EXP-ID>/`). Task IDs are in
`implementation/TASK_GRAPH.yaml`; these experiments are milestone M01 and depend on
`BASE-001`.

## 1. Experiment register and decision gates

| ID | Question | Status | Task | Decision gate (ADR) | Primary decision impact |
| --- | --- | --- | --- | --- | --- |
| EXP-001 | DataFusion vs DuckDB embedded analytics engine | **Measured (this goal) 2026-12-31 — Python-binding harness; latency provisional (methodology §4 variance); Rust integration gate open** ([artifacts](../../../benchmarks/results/EXP-001/20261231T162427Z/README.md)) | EXP-001 | ADR-008 (**Provisional DataFusion retained; Rust integration gate open**) | Analytics engine choice, ANA-001 crate/FFI shape, reversal cost |
| EXP-002 | Parquet+Zstd vs Arrow IPC vs row-log compression/size/CPU | **Completed — Measured (this goal)** ([evidence](../evidence/EXP-002.md); [artifact](../../../benchmarks/results/EXP-002/20261231T152428Z/README.md)) | EXP-002 | ADR-004 (codec/size calibrated by experiment) | Block format defaults (Zstd level, row group, block size), format viability |
| EXP-003 | Whole block BYTEA vs separate column chunks | **Completed — Measured (this goal)** ([evidence](../evidence/EXP-003.md); [artifact](../../../benchmarks/results/EXP-003/20261231T192823Z/README.md)) | EXP-003 | ADR-004 (column-chunk experiment measured: per-column chunks meet the pre-registered rule; §4 satisfied on quiet-host run; wide-projection slowdown and storage trade-offs recorded; owner decision pending) | Block retrieval layout; per-column chunks recommended under measured rule (narrow p50 2.35–5.65× lower, transfer 15.76–25.90× less; wide p50 ~17–18% slower; storage +0.55%) |
| EXP-004 | Row log vs block WAL/physical storage bytes per event | **Completed — Measured (this goal)** ([evidence](../evidence/EXP-004.md); [artifact](../../../benchmarks/results/EXP-004/20261231T181339Z/README.md)) | EXP-004 | ADR-003, ADR-018 | Capacity/storage models; compaction headroom (2× sufficient / 1.3× insufficient); WAL budgets |
| EXP-005 | Tantivy segments stored in PostgreSQL (size/freshness/merge) | **Harness implemented (`experiments/EXP-005/run.py`); measurement deferred (code-first pass; no numbers fabricated)** | EXP-005 | ADR-010 | Provisional: build SRCH-002 behind flags; re-run before lifting gate |
| EXP-006 | Roaring bitmap segmentation memory/update/query | **Harness implemented (`experiments/EXP-006/run.py`); measurement deferred (code-first pass; no numbers fabricated)** | EXP-006 | ADR-011 | Provisional: SQL/columnar default; bitmap optional behind experiment gate (SEG-003) |
| EXP-007 | Durable checkpoint commit-order concurrency/fault prototype | **Completed — Measured (this goal)** ([evidence](../evidence/EXP-007.md); [artifact](../../../benchmarks/results/EXP-007/20261231T165716Z/README.md)) | EXP-007 | ADR-007 (hybrid protocol measured) | Checkpoint protocol choice for DUR-001/002 (INV-C2) |
| EXP-008 | Backup, PITR and restore drill baseline | **Completed — Measured (this goal) 2026-12-31; provisional (3 runs, >20% spread, synthetic `drill.*` tables, single-host local archive)** ([evidence](../evidence/EXP-008.md); [artifact](../../../benchmarks/results/EXP-008/20261231T182911Z/README.md)) | EXP-008 | ADR-018, INV-R3, R-24 | Disposable single-host RPO/RTO baseline, LIFE-004 drill harness, OPS-001 runbook; production block/manifest restore re-run after M02/M03 |

**Gate rule:** the dependent ADR remains provisional/recommended-with-experiment until the
experiment report is published with raw artifacts. If an experiment is inconclusive, the
fallback named in its acceptance rule is used and the ADR is updated explicitly; no
architectural commitment is made on synthetic expectations (R-01, R-02, R-16, R-17).

## 2. EXP-001 — DataFusion vs DuckDB analytics engine bake-off

- **Status:** **Measured (this goal)** — 2026-12-31, run `20261231T162427Z`; Python-binding
  harness only; latency numbers provisional per methodology §4 run-to-run variance; Rust
  integration criteria unmeasured.
- **Gate:** ADR-008 (**Provisional DataFusion retained; Rust integration gate open**); task
  `EXP-001`; downstream `ANA-001`.
- **Hypothesis:** both embedded engines compute identical results over the same Parquet
  fixture; DataFusion's shared Arrow/Parquet representation, custom `TableProvider`, async
  streaming, memory pools and cancellation justify its integration cost, unless DuckDB is
  materially faster/simpler on the representative workload.
- **Variants:** executed DataFusion Python 56.0.0 (pyo3 ABI3 wheel) vs DuckDB Python 1.5.2
  (embedded C++ library); planned Rust/C FFI release builds were not executed.
- **Dataset:** executed deterministic Parquet fixture generated by
  `experiments/EXP-001/exp001/fixture.py`: 1,000,000 events, seed `20261201`, 24-hour span
  anchored `2026-12-01T00:00:00Z`, 100,000 profiles, sparse/typical/verbose payloads
  50,010/849,621/100,369 at 256/1024/4096 B, zstd, row group 65,536 (16 row groups), file
  43,992,212 bytes, sha256 `e517e880810c0944a86831a2ab51753df03dde2a2f0055bfffc65e527f7824c0`.
  Six identical-SQL queries: `projection_narrow`, `predicate_range`, `predicate_equality`,
  `aggregation_group_by`, `sort_limit`, `narrow_filtered_aggregate`. The planned 10M-event
  variant, PostgreSQL `BYTEA` block retrieval, custom `TableProvider`/profile join table were
  not executed.
- **Controls:** same host (Apple M1, 8 logical CPUs, 16 GiB RAM, macOS 26.6.2 arm64),
  Python 3.12.13, prebuilt wheels, same Parquet bytes, same SQL text/result assertions, warm
  OS page cache after warmup, concurrency 1, no explicit per-query memory limit/spill
  forcing, fixture generation excluded from timings (7.519 s), cargo/rustc quiet for 30 s
  checked before fixture/parity/pushdown stages (acquired after 30.92 s waiting; not
  immediately before latency workers; archived quiet check has no timestamp), engine
  versions/licenses recorded. Cold cache and concurrency 1/4/16 runs were not executed.
- **Metrics:** measured query latency p50/p95 (nearest-rank, n=20; p99 not measured),
  per-query and engine-wide process peak-so-far RSS (`ru_maxrss` high-water mark; not
  isolated per-query memory), pushdown plans/DataFusion row-group pruning/DuckDB scan-node
  filters and profile bytes read (no DuckDB row-group skip counters), DuckDB `interrupt()`
  cancellation, Python package/wheel/native footprint, licenses. Planning time, spill bytes,
  clean Rust build time, Rust binary size, Rust dependency count/audit, concurrent
  throughput, integration LOC/complexity were not measured.
- **Correctness checks:** all six queries produce identical canonical results/hashes across
  both engines and match an independent pyarrow reference; projection/predicate pushdown
  asserted, DataFusion row-group pruning asserted, and DuckDB scan-node filters plus bytes
  read below file size asserted (bytes-read/plan evidence; no DuckDB row-group skip
  counters); DuckDB interrupt stops work and leaves the connection usable; DataFusion
  cancellation API absence recorded honestly. Memory limit enforcement was not tested (no
  limit applied).
- **Acceptance / decision rule:** both engines must pass correctness. Choose DataFusion if it
  is within 1.5× DuckDB latency on the aggregate/narrow queries, or wins on integration
  criteria (shared Arrow/Parquet with storage, custom PG-backed `TableProvider`, bounded
  memory + cancellation, single Rust binary, Apache-2.0) without tail regressions; choose
  DuckDB if DataFusion is >2× slower or cannot meet memory/pushdown/cancellation gates and
  DuckDB integration passes the same limits. Record reversal cost in ADR-008 either way.
  Measured rule facts (provisional latency): parity PASS; aggregate/narrow max DF/DuckDB
  ratio p50 **1.46×** (within 1.5× = true), p95 **1.98×** (within 1.5× = false), any >2× =
  false; integration criteria unmeasured. Median-of-per-run sensitivity: aggregate/narrow
  max ratio p50 **1.457×** (within 1.5× = true), p95 **1.503×** (within 1.5× = false).
  Latency numbers are provisional per methodology §4 (run-to-run variance exceeds 20% on
  several pairs; no extra runs were fabricated). Pre-registered >2× fallback trigger not
  met; ADR-008 retains DataFusion provisionally behind the open Rust integration gate and
  records DuckDB as measured fallback.
- **Expected decision impact:** partially resolves `OQ-04`; sets ANA-001 implementation and
  whether an engine-swap adapter must remain longer. Keep engine behind a trait so reversal
  is bounded.
- **Threats:** fixture shape, cache warmness, query set not covering DataFusion-specific
  strengths (streaming/spill), Python bindings not Rust/FFI, single host, one run ID; note
  all in limitations. Full environment/config/commands and raw plans:
  [`benchmarks/results/EXP-001/20261231T162427Z/`](../../../benchmarks/results/EXP-001/20261231T162427Z/README.md)
  and [`docs/engineering/evidence/EXP-001.md`](../evidence/EXP-001.md).

Raw results — **Measured (this goal)** run `20261231T162427Z` (nearest-rank p50/p95, n=20 timed samples per query per engine; p99 not measured; latency numbers provisional per methodology §4 variance; Peak RSS is process peak-so-far after-query `ru_maxrss` high-water mark, not isolated per-query memory; spill/build not measured; Binary is the prebuilt Python wheel size, not a Rust release binary):

| Variant | Query class | p50 (ms) | p95 (ms) | p99 (ms) | Peak RSS (MB) | Spill (MB) | Build (s) | Binary (MB) | Correctness |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| DataFusion 56.0.0 (Python) | projection_narrow | 10.348 | 15.431 | not measured | 199.28 | not measured | not measured | wheel 41.15 | PASS (hash + reference) |
| DataFusion 56.0.0 (Python) | predicate_range | 2.398 | 2.701 | not measured | 205.58 | not measured | not measured | wheel 41.15 | PASS (hash + reference) |
| DataFusion 56.0.0 (Python) | predicate_equality | 2.781 | 3.081 | not measured | 205.83 | not measured | not measured | wheel 41.15 | PASS (hash + reference) |
| DataFusion 56.0.0 (Python) | aggregation_group_by | 9.326 | 9.931 | not measured | 237.94 | not measured | not measured | wheel 41.15 | PASS (hash + reference) |
| DataFusion 56.0.0 (Python) | sort_limit | 6.770 | 8.007 | not measured | 261.41 | not measured | not measured | wheel 41.15 | PASS (hash + reference) |
| DataFusion 56.0.0 (Python) | narrow_filtered_aggregate | 4.723 | 5.298 | not measured | 273.09 | not measured | not measured | wheel 41.15 | PASS (hash + reference) |
| DuckDB 1.5.2 (Python) | projection_narrow | 7.104 | 7.791 | not measured | 100.72 | not measured | not measured | wheel 13.57 | PASS (hash + reference) |
| DuckDB 1.5.2 (Python) | predicate_range | 2.048 | 2.236 | not measured | 101.75 | not measured | not measured | wheel 13.57 | PASS (hash + reference) |
| DuckDB 1.5.2 (Python) | predicate_equality | 2.104 | 2.825 | not measured | 102.36 | not measured | not measured | wheel 13.57 | PASS (hash + reference) |
| DuckDB 1.5.2 (Python) | aggregation_group_by | 6.644 | 7.246 | not measured | 107.50 | not measured | not measured | wheel 13.57 | PASS (hash + reference) |
| DuckDB 1.5.2 (Python) | sort_limit | 14.089 | 15.469 | not measured | 120.31 | not measured | not measured | wheel 13.57 | PASS (hash + reference) |
| DuckDB 1.5.2 (Python) | narrow_filtered_aggregate | 3.645 | 3.910 | not measured | 120.69 | not measured | not measured | wheel 13.57 | PASS (hash + reference) |

Engine-wide peak process RSS (per-worker `ru_maxrss` high-water mark/process peak-so-far, 5 runs; baseline is current process RSS sampled before queries): DataFusion baseline 62.5 MB → peak **273.1 MB** (run peaks 265.9 / 273.1 / 269.7 / 267.9 / 266.7 MB); DuckDB baseline 45.4 MB → peak **120.7 MB** (run peaks 115.0 / 120.7 / 115.3 / 116.4 / 114.9 MB). No memory limit/spill forcing was applied; spill bytes not measured. DataFusion/DuckDB latency ratios (p50/p95): `projection_narrow` 1.46×/1.98×, `predicate_range` 1.17×/1.21×, `predicate_equality` 1.32×/1.09×, `aggregation_group_by` 1.40×/1.37×, `sort_limit` 0.48×/0.52×, `narrow_filtered_aggregate` 1.29×/1.35×.

Follow-up variance/sensitivity (derived from the same immutable per-run raw records; no extra runs): per-run p50 spread (max−min / median) >20% for DataFusion `projection_narrow` 52.9% and DuckDB `predicate_equality` 34.8%; per-run p95 spread >20% for DataFusion `projection_narrow` 95.8%, `sort_limit` 22.5%, `narrow_filtered_aggregate` 28.1% and DuckDB `predicate_range` 35.4%, `predicate_equality` 50.5% (per-run p95 with 4 timed samples equals that run's maximum, so it is coarse). Methodology §4 requires more runs or noise reduction before publishing; latency numbers are **provisional**. Sensitivity using median-of-per-run values: aggregate/narrow max ratio p50 1.457× (within 1.5× = true), p95 1.503× (within 1.5× = false). Timing scope asymmetry: DuckDB timer includes Python `fetchall()` row conversion; DataFusion timer stops after `collect()` and excludes Python row conversion. Per-run values/medians and median-of-per-run ratios are in `summary.json`/`summary.md`.

Python binding footprint (prebuilt PyPI wheels, **not** Rust release binaries; clean build time not measured):

| Package | Version | Wheel (MB) | Installed dist (MB) | Native files (MB) | License |
| --- | --- | ---: | ---: | ---: | --- |
| datafusion | 56.0.0 | 41.15 | 115.12 | 112.93 | Apache-2.0 classifier |
| duckdb | 1.5.2 | 13.57 | 39.06 | 38.03 | MIT |
| pyarrow | 24.0.0 | 33.36 | 121.73 | 108.12 | Apache-2.0 |

`Cargo.lock` contains datafusion/duckdb crates: `False`; Rust release binary size, clean Rust build time, Rust crate dependency/license audit and FFI integration cost not measured.

Pushdown evidence (DataFusion total row groups 16; DuckDB profile bytes read vs 43,992,212 file bytes):

| Query | DF projection | DF predicate | DF row groups matched/pruned | DuckDB projection | DuckDB predicate | DuckDB bytes read |
| --- | --- | --- | ---: | --- | --- | ---: |
| projection_narrow | True | True | 16 / 0 | True | True | 29,452 |
| predicate_range | True | True | 2 / 14 | True | True | 2,560 |
| predicate_equality | True | True | 16 / 0 | True | True | 17,181 |
| aggregation_group_by | True | False | 16 / 0 | True | False | 36,893 |
| sort_limit | True | True | 16 / 0 | True | False | 56,605 |
| narrow_filtered_aggregate | True | True | 5 / 11 | True | True | 17,640 |

DataFusion row-group pruning uses Parquet min/max statistics metrics; DuckDB plans/profile show scan-node filters for filtered queries and profiling bytes read below file size, but DuckDB row-group skipping counters are not exposed by `EXPLAIN ANALYZE` and bytes read can also drop from column projection alone. Archived raw/summary `row_group_pruning_evidence` is a legacy bytes-read proxy (`total_bytes_read < file_size`), not direct row-group-pruning proof; the future harness asserts `scan_filters_present` + `bytes_read_below_file_size` and emits `filtered_scan_bytes_read_evidence`. Session properties JSON was not referenced by any query plan on either engine.

Cancellation: DuckDB `DuckDBPyConnection.interrupt()` from another thread **supported/interrupted true**, stop latency **13.459 ms**, error `InterruptException: INTERRUPT Error: Interrupted!`, connection usable after (post-check rows=1,000,000). DataFusion Python 56.0.0 **supported false / no cancellation or timeout API** (`probed_api_matches: []`), usable after a failed query (rows=1,000,000); Rust-level DataFusion cancellation unverified.

Limitations (also in run `summary.md`/`README.md` and evidence doc):

- Single host: Apple M1 development laptop (8 logical CPUs, 16 GiB RAM), macOS 26.6.2; not server-class hardware; one run ID.
- Python bindings measured (DataFusion Python 56.0.0 pyo3 wheel, DuckDB Python 1.5.2 embedded C++ library), not Rust release binaries, Rust FFI, or the workspace Cargo build.
- Fixture is 1,000,000 events in one local Parquet file; the 10M-event variant, PostgreSQL `BYTEA` block retrieval, custom `TableProvider` and profile join were not measured.
- Queries execute warm-cache on the OS page cache; cold-cache and concurrency 1/4/16 runs were not measured; no explicit per-query memory limit/spill forcing was applied.
- Latency statistics: 5 independent worker runs × (1 warmup + 4 timed samples) = 20 timed samples per query per engine; p50/p95 are nearest-rank (n=20; p95 rank 19); p99 not measured. **Provisional:** per-run p50 spread >20% for DataFusion `projection_narrow` 52.9% and DuckDB `predicate_equality` 34.8%; per-run p95 spread >20% for DataFusion `projection_narrow` 95.8%, `sort_limit` 22.5%, `narrow_filtered_aggregate` 28.1% and DuckDB `predicate_range` 35.4%, `predicate_equality` 50.5%. Methodology §4 requires more runs or noise reduction before publishing; no extra runs were fabricated; median-of-per-run sensitivity max aggregate/narrow ratio p50 1.457×, p95 1.503×.
- Timing scope asymmetry and RSS/quiet caveats: DuckDB timer includes Python `fetchall()` row conversion while DataFusion timer stops after `collect()` and excludes Python conversion; RSS is per-worker `ru_maxrss` process peak-so-far high-water mark, not isolated per-query memory (baseline is current process RSS sampled before queries); quiet window was checked before fixture/parity/pushdown stages, not immediately before latency workers, and archived quiet check has no timestamp.
- DataFusion Python 56.0.0 exposes no query cancellation/timeout API; cancellation measured only for DuckDB `interrupt()`. Rust-level DataFusion cancellation is unverified.
- Footprint measured is the Python wheel/installed package footprint; Rust release binary size, clean Rust build time, dependency/license audit of Rust crates and FFI integration cost were not measured.
- DuckDB pushdown is evidenced by EXPLAIN scan-node filters plus profiling bytes read below file size; bytes read can also drop from column projection alone and row-group skipping counters are not exposed by DuckDB `EXPLAIN ANALYZE` (bytes-read/plan evidence, not direct row-group-pruning proof; archived `row_group_pruning_evidence` is a legacy bytes-read proxy).
- Synthetic fixture/payload compressibility may differ from production; integration criteria (Rust single binary, PG-backed `TableProvider`, memory pools/spill, hybrid profile joins, concurrency) remain unverified.

**Follow-up polish provenance (no benchmark rerun):** The measured run used the pre-polish harness (baseline commit `6bafa08`). Derived report files in `benchmarks/results/EXP-001/20261231T162427Z/` (`README.md`, `config.json`, `commands.txt`, `summary.json`, `summary.md`) were refreshed from immutable raw artifacts and `SHA256SUMS` regenerated; `raw/**`, `query-plans/**`, `fixture-manifest.json`, `environment.txt` and `summary.csv` are byte-identical. See run README/summary provenance and `docs/engineering/evidence/EXP-001.md` §Provenance. Portable reproduction commands are in `commands.txt`; `config.json` `source_sha256` retains pre-polish harness hashes.

## 3. EXP-002 — Parquet+Zstd vs Arrow IPC vs row log (size, CPU, compression)

- **Status:** **Completed — Measured (this goal)**. Evidence: [EXP-002.md](../evidence/EXP-002.md);
  artifact: [README.md](../../../benchmarks/results/EXP-002/20261231T152428Z/README.md).
  **241/244 checks passed** after excluding the retracted invalid `parquet_zstd3_rg131072`
  variant (see errata below); 236 required checks with **0 required failures** and 8 info
  checks, including 3 non-required fixed-row-group block-target misses documented below.
- **Gate:** ADR-004 (codec/size calibrated by experiment); task `EXP-002`; downstream
  `FMT-002`, `EXP-003`/`EXP-004`.
- **Hypothesis:** Parquet+Zstd over canonical event columns compresses 512 B JSON event
  payloads materially better than the row-log baseline (historical **Measured (historical)**
  1,124 B/event vs 512 B raw payload) at acceptable encode/decode CPU, with mature pruning.
- **Variants (executed, valid results):** (a) row log/JSONB baseline on disposable PostgreSQL 18
  (direct COPY into fresh schema matching `events.events` columns/checks/PK + 2 secondary
  B-tree indexes, fillfactor=100; not the Rust engine); (b) Parquet + Zstd levels **1/3/6/9**,
  fixed 65,536-row row groups, dictionary on/off, page checksums on, target block sizes
  64 MiB vs 256 MiB uncompressed including calibrated fixed-row-group configs (hand-picked
  16,384/4,096 rows); (c) Arrow IPC uncompressed and Zstd level 3; custom binary format
  rejected. The run-time harness also emitted a `parquet_zstd3_rg131072` variant, but its
  raw rows are 65,536-row duplicates and are retracted/excluded (see errata).
- **Dataset:** deterministic canonical-JSON fixture (seed `20261231`, clock anchor
  `2026-12-31T00:00:00Z`): sparse 256 B, reference 512 B, typical 1,024 B, verbose 4,096 B,
  with promoted property columns and an unpromoted JSON property blob (`raw/fixture-manifest.json`).
- **Controls:** single Apple M1 host/process, single-threaded codec pool (Arrow cpu/io threads=1,
  Parquet `use_threads=False`), fixture construction excluded from timed work, file-only
  comparison separate from PostgreSQL storage, same deterministic event rows encoded/decoded;
  5 independent timing runs per configuration at N=100,000; full streaming scale at N=1,000,000
  (single run per variant/distribution); row baseline N=50,000 ×5.
- **Metrics:** raw/compressed bytes per event, compression ratio, total PostgreSQL bytes
  (heap/TOAST + indexes for row baseline), Zstd level vs ratio and CPU, encode/decode CPU
  µs/event and MB/s, block sizes/write/read latency, row-group pruning effectiveness, memory
  peak, temporary disk peak, output determinism.
- **Correctness checks:** round-trip decode equals canonical logical event set; schema
  fields/types preserved (JSON numbers/strings); external SHA-256 matches; page checksum
  verification on; row-group stats correct; malformed/corrupt input fails loudly.
- **Acceptance / decision rule:** publish bytes/event and CPU tables for all payloads.
  Adopt Parquet+Zstd defaults that maximize size reduction without violating a stated
  encode budget (proposed: ≥2× lower total bytes/event than row baseline on reference payloads
  and encode ≤100 µs/event single-threaded). If Parquet+Zstd does not beat row storage
  economically on representative payloads, record that in ADR-004 and revisit block claims
  (R-01) before FMT-002 is built. **Outcome: met** (reference ratio 11.58×; encode 1.73 µs/event).
- **Expected decision impact:** sets FMT-002 codec defaults (Zstd level, row group size,
  block target size) and feeds EXP-003/EXP-004 and capacity/storage-cost models.
- **Threats:** synthetic payload compressibility; JSON property distribution differs in
  production; single-machine CPU not representative of server class; PyArrow build not Rust.

### Measured (this goal) results

Default Parquet+Zstd level 3 / 65,536-row row groups at N=1,000,000 vs row-log/JSONB at
N=50,000 (artifact path `benchmarks/results/EXP-002/20261231T152428Z/`):

| Distribution | Raw payload B/ev | Parquet zstd3 (1M) B/ev | Row-log total (50k) B/ev | Row/Parquet ratio | Parquet encode µs/ev (100k median) | Decode µs/ev (100k median, incl SHA-256) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sparse | 256 | 48.0 | 717.9 | 14.96× | 0.87 | 0.38 |
| reference | 512 | 91.0 | 1053.7 | 11.58× | 1.73 | 0.57 |
| typical | 1024 | 150.0 | 1874.3 | 12.50× | 1.88 | 0.81 |
| verbose | 4096 | 494.9 | 2290.0 | 4.63× | 5.84 | 2.65 |

Acceptance: reference row-log/Parquet ratio **11.58×** ≥2× (`true`) and default encode
**1.73 µs/event** ≤100 µs (`true`); verdict `Parquet+Zstd default beats row-log on size by >=2x
and stays within the 100us encode budget`. Row-log/Parquet size reductions are 93.32% / 91.36%
/ 92.00% / 78.39% for sparse/reference/typical/verbose.

Timing matrix, N=100,000 ×5 runs (medians; decode includes external SHA-256 verification; full
four-distribution matrix and min–max are in the artifact):

| Variant | Reference B/ev | Ref encode µs/ev | Ref decode µs/ev | Verbose B/ev | Verbose encode µs/ev | Verbose decode µs/ev |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| parquet_zstd3_rg65536 | 91.4 | 1.73 | 0.57 | 495.4 | 5.84 | 2.65 |
| parquet_zstd1_rg65536 | 92.8 | 1.34 | 0.58 | 502.6 | 5.76 | 2.82 |
| parquet_zstd6_rg65536 | 84.8 | 4.04 | 0.52 | 466.6 | 20.37 | 2.26 |
| parquet_zstd9_rg65536 | 78.2 | 6.83 | 0.56 | 421.6 | 32.34 | 1.99 |
| parquet_zstd3_rg65536_nodict | 86.5 | 1.43 | 0.59 | 490.5 | 5.83 | 2.45 |
| ipc_uncompressed | 635.0 | 0.07 | 0.32 | 4219.0 | 0.36 | 1.83 |
| ipc_zstd3 | 91.5 | 1.05 | 0.42 | 487.7 | 5.24 | 2.01 |

Full streaming scale, N=1,000,000 (single run; compressed B/ev):

| Variant | sparse | reference | typical | verbose |
| --- | ---: | ---: | ---: | ---: |
| parquet_zstd3_rg65536 | 48.0 | 91.0 | 150.0 | 494.9 |
| parquet_zstd1_rg65536 | 53.0 | 92.5 | 153.5 | 502.3 |
| parquet_zstd6_rg65536 | 43.2 | 84.6 | 142.0 | 466.4 |
| ipc_zstd3 | 49.2 | 91.3 | 149.1 | 487.5 |
| ipc_uncompressed | 379.0 | 635.0 | 1147.0 | 4219.0 |

Default full encode/decode µs/ev: sparse 0.93/0.49, reference 1.41/0.59, typical 2.26/0.84,
verbose 6.09/2.79. Level 9 was measured at 100k only (B/ev 41.9/78.2/129.2/421.6). Full
`ipc_uncompressed` uses a discarding counting sink (no ~4.2 GB verbose file), so its encode
time is not a valid CPU measurement; derived summary stores null timing fields and reports
render `—`. Its 100k round-trip was verified.
Levels 1/6 and IPC uncompressed are size/hash-only at 1M (round-trip/determinism verified
at 100k ×5); zstd3/65k and IPC zstd3 are stream round-trip verified at 1M.

Block splitting, N=1,000,000 (targets are uncompressed Arrow row-group bytes; encode excludes
fixture generation/SHA computation and includes block file write; decode includes SHA verify):

| Distribution | Variant | Row-group rows | Target | Blocks | B/ev | Max uncompressed MiB | Target met | Encode µs/ev | Decode µs/ev | Overhead vs single file |
| --- | --- | ---: | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| sparse | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 8 | 48.0 | 47.38 | yes | 0.90 | 0.39 | 13 KiB (+0.03%) |
| sparse | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 2 | 48.0 | 236.86 | yes | 0.96 | 0.58 | 2 KiB (+0.00%) |
| reference | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 15 | 91.0 | 49.96 | yes | 2.84 | 0.75 | 26 KiB (+0.03%) |
| reference | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 3 | 91.0 | 238.12 | yes | 1.52 | 0.76 | 4 KiB (+0.00%) |
| typical | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 16 | 150.0 | 71.69 | **NO** | 2.84 | 0.92 | 28 KiB (+0.02%) |
| typical | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 5 | 150.0 | 233.62 | yes | 2.14 | 0.92 | 7 KiB (+0.01%) |
| verbose | parquet_zstd3_rg65536_block64MiB | 65536 | 64 MiB | 16 | 494.9 | 263.69 | **NO** | 6.77 | 2.76 | 28 KiB (+0.01%) |
| verbose | parquet_zstd3_rg65536_block256MiB | 65536 | 256 MiB | 16 | 494.9 | 263.69 | **NO** | 6.34 | 3.01 | 28 KiB (+0.01%) |
| typical | parquet_zstd3_rg16384_block64MiB | 16384 | 64 MiB | 21 | 151.6 | 53.77 | yes | 2.24 | 0.85 | 1588 KiB (+1.08%) |
| verbose | parquet_zstd3_rg4096_block64MiB | 4096 | 64 MiB | 82 | 501.2 | 49.44 | yes | 6.68 | 2.80 | 6187 KiB (+1.28%) |
| verbose | parquet_zstd3_rg16384_block256MiB | 16384 | 256 MiB | 21 | 496.8 | 197.77 | yes | 6.83 | 3.28 | 1864 KiB (+0.39%) |

Exact failed checks (all `stage=blocks`, `check=block_target_met`, `required=false`,
`row_group_selection=fixed_65536_rows`): typical fixed rg65,536/64 MiB max 75,172,522 B
(71.69 MiB); verbose fixed rg65,536/64 MiB max 276,499,114 B (263.69 MiB); verbose fixed
rg65,536/256 MiB max 276,499,114 B (263.69 MiB). These are expected consequences of a fixed
row-group size exceeding the target at larger payloads, not harness bugs or noise; every
required calibrated fixed-row-group target check passed. Full records: `raw/checks.jsonl`,
`raw/blocks.jsonl`.

**Errata (2026-12-31 review):** the `parquet_zstd3_rg131072` artifact rows are **retracted and
excluded** from all tables and claims above. The run-time Parquet writer passed batches smaller
than `row_group_size` to `write_batch`, so requested 131,072-row groups were written as
65,536-row groups; every raw `rg131072` timing/full row duplicates `parquet_zstd3_rg65536`
(identical encoded bytes and SHA-256 across all four distributions), and 24 raw measurement rows
plus 24 raw checks are excluded. Raw files, `config.json` and `environment.txt` remain immutable
run records (with legacy labels/fields and host metadata); derived `summary.json`/reports carry
the errata. The `adaptive_to_fit_target` block label is corrected to `calibrated_fixed_rows`
(hand-picked fixed row-group sizes, not runtime selection); `cleanup.no_datasets_committed` was
dropped as unverified; counting-sink `ipc_uncompressed` full encode timing is null/`—`. Derived
checks are **241/244 passed, 236 required, 8 info, 0 required failures** (3 info target misses).
The valid measurements were not rerun; runtime harness hash `7ca61be1…` differs from committed
harness hash `e608e0bc…` after post-run fixes. Full provenance and verification:
[EXP-002.md](../evidence/EXP-002.md).

Row-group pruning, default Parquet at 1M (16 row groups; single filtered read per predicate):

| Distribution | Stats check | `occurred_at ==` groups | Filtered rows | Filtered read ms | `occurred_at >=` groups | `event_type ==` groups |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| sparse | pass | 1 / 16 | 1 | 314.2 | 9 / 16 | 16 / 16 |
| reference | pass | 1 / 16 | 1 | 33.6 | 9 / 16 | 16 / 16 |
| typical | pass | 1 / 16 | 1 | 56.1 | 9 / 16 | 16 / 16 |
| verbose | pass | 1 / 16 | 1 | 190.6 | 9 / 16 | 16 / 16 |

Row-log/JSONB baseline, PostgreSQL 18.7, N=50,000 ×5 (medians; direct COPY, not Rust engine):

| Distribution | Total B/ev | Heap+TOAST B/ev | Index B/ev | Encode µs/ev | Insert net µs/ev | Scan net µs/ev | Round-trip |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| sparse | 717.9 | 484.3 | 233.6 | 19.7 | 24.9 | 2.1 | pass |
| reference | 1053.7 | 820.0 | 233.6 | 56.3 | 88.2 | 4.6 | pass |
| typical | 1874.3 | 1640.7 | 233.6 | 31.8 | 38.8 | 7.3 | pass |
| verbose | 2290.0 | 2056.4 | 233.6 | 85.4 | 113.2 | 25.8 | pass |

Measured limitations: synthetic fixture compressibility (R-19); Apple M1/PyArrow 24.0.0, not
Rust `arrow`/`parquet` or server-class CPU; single host/process and n=5 timing (p95=max, no
p99 claim); 1M single-run size/hash-only variants as noted; row baseline direct SQL/COPY at
50k excluding partitioning/dedupe/signals/consumers/WAL/TOAST tuning and engine bloat, with
noisy per-run CPU; fixed rg65,536 overshoots block targets for typical/verbose; page-checksum
overhead not isolated; co-tenant containers ran on the same Docker VM; no `BYTEA`/TOAST block
storage or DataFusion/DuckDB integration (EXP-003/EXP-004/EXP-001). Full list in
[EXP-002.md](../evidence/EXP-002.md).

### Proposed defaults and decision gate outcome

- **Parquet + Zstd level 3** as the proposed durable-block default: reference 1M size 91.0 B/ev
  vs 92.5 (level 1), 84.6 (level 6), with 100k encode 1.73 µs/ev vs 1.34/4.04; level 9 reaches
  78.2 B/ev at 6.83 µs/ev (100k). Levels 6/9 should be opt-in for storage-sensitive workloads;
  level 1 is a latency fallback at ~1–2% size cost.
- **Row groups/block sizing:** use a **64 MiB** uncompressed target with row groups calibrated
  to payload/column size — 65,536 rows works for sparse/reference, ~16,384 for ~1 KB typical and
  ~4,096 for ~4 KB verbose. A **256 MiB** target works with 65,536 rows for sparse/reference/
  typical and needs calibrated fixed-row-group sizing for verbose (16,384 rows → 197.77 MiB max). Do **not**
  assume fixed rg65,536 meets a hard 64 MiB target for all payload classes. EXP-004 measured
  WAL, PostgreSQL block storage, compaction and promoted-column cost at fixed 65,536-row
  blocks (16 blocks/1M); it did not re-sweep block/row-group target sizes, and EXP-003
  measured whole-block vs per-column chunks (recommends per-column chunks pending owner
  decision), so final row-group/block/layout policy is still pending.
- **Integrity:** keep Parquet page checksums enabled and external SHA-256 mandatory on read.
- **Arrow IPC:** compressed IPC Zstd 3 is close in size (reference 91.5 vs 91.4 B/ev at 100k;
  verbose 487.7 vs 495.4) and faster in this harness, but has no row-group pruning/statistics
  and no internal checksum; it remains in-memory/streaming only, not the durable format.
- **Gate:** EXP-002 supplies measured format/codec/size evidence and proposed defaults for
  ADR-004/FMT-002; EXP-004 measured WAL, PostgreSQL block storage, compaction and promoted
  duplication at fixed 65,536-row blocks. EXP-003 measured whole-block vs column chunks
  (recommends per-column chunks; owner OQ-06 decision pending); final block/row-group sizing
  and OQ-05 owner decision remain pending before ADR-004 defaults are final.

## 4. EXP-003 — Whole-block BYTEA retrieval vs separate column chunks

- **Status:** **Completed — Measured (this goal)** — 2026-12-31, authoritative quiet-host run `20261231T192823Z`; §4 variance satisfied on all 12 `total_ms` variants (2.23–14.03%); 147/147 checks, 26/26 tests. Evidence: [EXP-003.md](../evidence/EXP-003.md); artifact: [README](../../../benchmarks/results/EXP-003/20261231T192823Z/README.md). Prior runs `20261231T183205Z` (pre-fix, two >20% variants) and `20261231T185750Z` (post-fix noisy host, 11/12 >20%) are kept unchanged and marked superseded.
- **Gate:** ADR-004 (column-chunk split measured; owner/ADR-004 decision pending; EXP-004 WAL/compaction measured separately — 2× headroom sufficient, 1.3× insufficient, row-log WAL variance waiver disclosed); task `EXP-003`; downstream `FMT-002`/`FMT-003`/`STO-002`/`STO-003`/`STO-004` block-layout decision (no production layout change in this experiment).
- **Hypothesis outcome:** whole-block retrieval is **not** fast enough for narrow projections: per-column chunks reduce narrow transfer 15.76×/25.90× and narrow p50 latency 2.35–5.65× across both datasets and both narrow query classes, meeting the pre-registered decision rule (`adopt per-column chunks`). The trade-off is real: chunked wide projection is ~17–18% slower (32 single-column Parquet files vs 2 whole-block files, +0.29–0.47% bytes), wide memory is higher, and storage/bookkeeping is ~+0.55% PostgreSQL bytes with 64 chunk rows vs 4 block rows.
- **Dataset/variants/controls:** deterministic FMT-002-v1-shaped fixture seed `20261231` (16 columns, `properties` `Utf8` last; reference 512 B and typical 1024 B payloads × 2 blocks × 100,000 rows = 400,000 events; 65,536-row row groups; Zstd level 3; dictionary; statistics + PyArrow page checksums); fresh PostgreSQL 18.7 schema/reload per run; 5 independent runs × 11 timed samples per variant after one untimed warmup, alternated layout order; whole-block `BYTEA` (`STORAGE EXTERNAL`) vs 64 single-column valid Parquet chunk files (`chunk_rows` 64 + `chunked_blocks` 4) with shared manifest; loopback binary COPY wire; query classes `narrow_projection`, `narrow_filtered_aggregate` (client-side window filter/sum), and `wide_projection`; no outlier exclusion; host load/co-tenant and post-run environment append disclosed in evidence.
- **Measured headline (median of run medians; p50/p95 nearest-rank over 55 pooled samples):**

| Dataset | Layout | Query class | Bytes fetched | p50 ms | p95 ms | Median ms (run-median min–max) |
| --- | --- | --- | ---: | ---: | ---: | --- |
| reference | whole_block | narrow_projection | 18,303,122 | 22.08 | 25.41 | 21.67 (21.48–24.52) |
| reference | column_chunks | narrow_projection | 1,161,292 | 6.32 | 7.11 | 6.33 (6.17–6.75) |
| reference | whole_block | narrow_filtered_aggregate | 18,303,122 | 27.14 | 29.05 | 26.69 (26.36–28.94) |
| reference | column_chunks | narrow_filtered_aggregate | 1,161,292 | 11.53 | 13.11 | 11.45 (11.30–12.29) |
| reference | whole_block | wide_projection | 18,303,122 | 82.29 | 87.19 | 82.39 (81.40–84.83) |
| reference | column_chunks | wide_projection | 18,389,265 | 97.35 | 107.09 | 96.91 (95.50–100.81) |
| typical | whole_block | narrow_projection | 30,066,773 | 35.18 | 37.13 | 35.18 (34.84–35.63) |
| typical | column_chunks | narrow_projection | 1,160,740 | 6.22 | 6.55 | 6.23 (5.93–6.26) |
| typical | whole_block | narrow_filtered_aggregate | 30,066,773 | 40.85 | 46.85 | 40.10 (38.94–42.38) |
| typical | column_chunks | narrow_filtered_aggregate | 1,160,740 | 11.50 | 11.96 | 11.41 (11.37–11.68) |
| typical | whole_block | wide_projection | 30,066,773 | 125.63 | 131.14 | 126.20 (123.39–127.26) |
| typical | column_chunks | wide_projection | 30,152,687 | 147.53 | 185.20 | 147.58 (145.61–151.09) |

- **Decision facts:** narrow p50 whole/chunked ratios are **3.49×** (reference projection), **2.35×** (reference aggregate), **5.65×** (typical projection), **3.55×** (typical aggregate); transfer ratios **15.76×** / **25.90×**; p95 ratios 3.57/2.22/5.67/3.92. Wide p50 ratios 0.85/0.85 (chunked 18.3%/17.4% slower). Storage: encoded 48,369,895 vs 48,541,952 B (+0.36%), PostgreSQL total 50,257,920 vs 50,536,448 B (+0.55%), TOAST +0.43%; 4 vs 64 chunk rows; manifest 32,768 B unchanged. Narrow peak RSS lower for chunks; wide higher (reference 405.6 vs 363.8 MiB, typical 594.0 vs 576.6 MiB including Python/PyArrow baseline). Phase medians are in evidence (narrow win is transport 9.19–17.87 vs 1.12–1.20 ms plus checksum 7.62–12.52 vs 0.51 ms; decode comparable).
- **Variance/correctness:** all 12 `total_ms` spread values 2.23–14.03% (<20%), no waiver; minor phase-only spreads >20% on small absolute values (parse 29.0%/20.1%, transport 21.6% on whole/reference/narrow) are disclosed in summary/evidence. 147/147 checks passed (130 correctness, 15 failure-injection, 2 psql cross-checks; 4 whole + 64 chunk rows matched server-side SHA/size); 26/26 tests (20 unit + 6 PG); no silent fallbacks; checksum verification before decode; tamper/deleted-chunk/missing-chunk failures roll back cleanly.
- **Threats/limits:** synthetic PyArrow 24.0.0 fixture/harness, not Rust `parquet` 60.3.0; no FMT-003 manifest or STO-002/003/004 store; warm cache; no cold-cache/WAL/compaction/rewrite/erasure/concurrency measurements; single host with co-tenant `oe-pg18-exp004`; whole-response in-memory client and full-table decode, no row-group pruning; chunked chunks are separate valid Parquet files with per-file overhead; `environment.txt` host-load lines appended post-run and SHA recomputed; wide-projection slowdown and +16× rows/checksums are real adoption trade-offs.
- **Decision input (not an owner decision):** EXP-003 meets the pre-registered rule for per-column chunks; ADR-004/OQ-06 owner approval is still required before adopting a new block layout/version, and EXP-004 measured the compaction WAL/headroom trade-off (2× headroom sufficient, 1.3× insufficient; wide-projection slowdown and +0.55% storage apply to chunks). STO-002/003/004 specs currently assume whole-block rows and need a chunk-layout path or explicit version gate if adopted.

## 5. EXP-004 — Row log vs block WAL, physical storage and amplification

- **Status:** **Completed — Measured (this goal)**. Evidence: [EXP-004.md](../evidence/EXP-004.md);
  artifact: [README.md](../../../benchmarks/results/EXP-004/20261231T181339Z/README.md).
  **435/435 checks passed**, `required_failed=0`; **19/19 harness tests** passed (3 PG-gated
  integration tests included in the run artifact); 5/5 fault scenarios passed. Clean run
  `20261231T181339Z` on base commit `30a248e`, PostgreSQL 18.7, 5 fresh-DB runs per
  main/cross-distribution/compaction configuration; raw files and `SHA256SUMS` are locked.
  Attempt 1 (`20261231T172626Z`) failed before the null-slot digest fix and is disclosed
  only, never cited; see [ATTEMPT-1-FAILED.md](../../../benchmarks/results/EXP-004/20261231T172626Z/ATTEMPT-1-FAILED.md).
- **Gate:** ADR-003, ADR-018; task `EXP-004`; downstream FMT-002, STO-003, capacity and
  storage-cost models; risk R-01/R-03. **Outcome:** block-direct and hybrid steady-state
  storage/WAL materially beat measured direct row-log; compaction peak requires 2× headroom
  (1.3× insufficient); measured coefficients are published in `capacity-model.md` and
  `storage-cost-model.md`. Final FMT-002 defaults remain pending the `OQ-05` owner decision and the `OQ-06` owner decision on EXP-003's per-column-chunk recommendation.
- **Dataset and controls:** deterministic EXP-002 canonical-JSON fixture (seed `20261231`,
  clock anchor `2026-12-31T00:00:00+00:00`): sparse 256 B, reference 512 B, typical 1,024 B,
  verbose 4,096 B; synthetic, no PII/secrets. Fresh disposable database per run, `CHECKPOINT`
  before each run, `fsync=on`, `synchronous_commit=on`, `pg_stat_wal` and LSN deltas plus
  checkpoint/IO/autovacuum counters recorded; fixture construction excluded from DB path
  timing; n=5 medians/ranges (nearest-rank p95 = max, not tail latency).

### Measured (this goal) results

Headline (median, min–max; 1,000,000 events, reference payload):

| Path | Events | WAL B/event (median, min–max) | WAL B/commit | DB B/event | Compressed B/event | Peak vs pre | Peak vs steady | Write amp. | Loss/dup |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Row log (`row_log_1m_reference`) | 1,000,000 | 1853.3 (1451.1–1881.7) | 463329 (362765–470420) | 1055.5 | — | 1.00× | 1.00× | 4.58 | 0 (checks pass) |
| Block direct (`block_direct_external_1m_reference`) | 1,000,000 | 97.3 (97.3–97.5) | 5720842 (5720842–5737880) | 94.6 | 91.0 | 1.00× | 1.00× | 0.30 | 0 (checks pass) |
| Hybrid seal (`hybrid_seal_1m_reference`) | 1,000,000 | 3198.5 (3155.1–3198.9) | 792286 (781557–792405) | 94.6 | 91.0 | 1.09× | 11.26× | 5.19 | 0 (checks pass) |

- **Calculated (from measured medians):** block-direct uses **19.06× less WAL** and
  **11.16× less DB bytes** per event than the measured direct row-log reference; block DB
  growth 94.6 B/event vs 91.0 B/event compressed (+3.53 B/event PostgreSQL overhead).
  `block_direct_extended_1m_reference` (TOAST `EXTENDED` sensitivity) matched the same
  medians (WAL 97.3, DB 94.6, compressed 91.0); `EXTERNAL` is primary.
- Hybrid phase WAL B/event: ingest 1913.0, seal 97.2, cleanup 946.2, maintenance 204.7;
  job WAL 3198.5 (write amp. 5.19), total including maintenance 3403.1. Seal visibility
  latency 41.09 s (encode+insert+verify+manifest); seal total 154.35 s
  (ingest+encode+insert+verify+manifest+cleanup); wall including maintenance 157.42 s.
- Cross-distribution 100,000 events ×5 (medians):

  | Distribution | Row-log WAL B/ev | Row-log DB B/ev | Block WAL B/ev | Block DB B/ev | Block compressed B/ev |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | sparse | 839.8 | 714.2 | 52.6 | 51.0 | 48.4 |
  | reference | 1157.9 | 1051.4 | 98.5 | 95.7 | 91.4 |
  | typical | 1784.3 | 1873.9 | 161.4 | 156.8 | 150.4 |
  | verbose | 2191.5 | 2281.0 | 529.4 | 514.7 | 495.4 |

- Historical comparison (**Calculated** deltas; historical [H] values are context, not this
  goal's results):

  | Metric | Historical [H] | Measured (this goal) | Delta | Source/note |
  | --- | ---: | ---: | ---: | --- |
  | Row-log DB B/event | 1,124.0 | 1055.5 | −6.10% | Historical [H] includes signals/dedupe; path-shape only |
  | BASE-001 row-log DB B/event | 1,153.8 | 1055.5 | −8.52% | BASE-001 artifact |
  | BASE-001 row-log WAL B/event | 3,375.2 | 1853.3 | −45.09% | BASE-001 artifact; direct COPY vs engine path |
  | Block compressed B/event | 91.0 | 91.0 | +0.03% | EXP-002 reference 64 MiB blocks (15 blocks/1M) |
  | Block DB B/event | 91.0 | 94.6 | +3.91% | EXP-002 compressed baseline misses PostgreSQL storage overhead |
  | Hybrid steady DB B/event | 1,124.0 | 94.6 | −91.58% | Historical row baseline vs measured hybrid steady blocks |

- Compaction and temporary peak (**Measured (this goal)**, 5 runs each; `read_amp =
  bytes_read / logical_uncompressed_input_bytes`, `write_amp = (bytes_written + job_wal) /
  logical_uncompressed_input_bytes`; maintenance `VACUUM`/`VACUUM FULL`/`TRUNCATE` WAL
  recorded separately):

  | Job | Rows | Read amp. | Write amp. | Peak vs pre | Peak vs steady | Job WAL B/ev | Maintenance WAL B/ev | Seal visibility s | Seal total s |
  | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
  | `hybrid_seal` | 1,000,000 | — | 5.186 | 1.09× | 11.26× | 3198.5 | 204.7 | 41.09 | 154.35 |
  | `level_merge` (2×65,536 L0 → 1×131,072 L1) | 131,072 | 0.144 | 0.301 | 1.60× | 1.60× | 99.8 | 98.4 | 5.91 | 6.31 |
  | `late_reseal` (45,000 + 45 late) | 45,045 | 0.146 | 0.304 | 1.34× | 1.35× | 100.9 | 100.8 | 2.23 | 2.50 |

  - Late re-seal job WAL per late event: **101,016.96 B** (45 late events). Daily
    1M-row/1,000-late extrapolation is **Modelled** only: 55.66 s, 101,016,956 B WAL
    (scale 22.22× from the hourly window; not a separate daily measurement).
  - **Promoted columns** (deterministic size-only 1M-row block encoding; **Measured (this
    goal)**, not query performance): with promoted 91.04446 B/ev, without 89.326257 B/ev,
    overhead **1.718203 B/ev (1.92%)**, 16 blocks.
  - **Headroom:** level-merge `peak_vs_pre` median 1.600× (range 1.600–1.601×), late re-seal
    1.339× (1.338–1.339×), hybrid 1.089× pre but **11.262× steady** (row log and blocks
    co-reside before cleanup). Max observed `peak_vs_pre` 1.601×;
    `compaction_1_3_2x_headroom_sufficient=true` (key name refers to the 1.3–2× rule range):
    **2× headroom is sufficient; 1.3× is insufficient** for the measured merge peak
    (median requirement 1.600×), and hybrid co-residency needs separate headroom on a
    shared volume.

### Limitations and deviations

- Row-log baseline is direct `COPY` in one `psql` session into a non-partitioned
  `events.events`-shaped table (9 columns, checks, PK, two B-tree indexes, fillfactor 100);
  excludes dedupe/signals/consumers/triggers and the Rust ingest engine. Historical [H]
  1,124 B/event includes signals, so deltas are path-shape context, not like-for-like.
- Hybrid seal encodes identical canonical fixture events after verifying row-log count/digest
  rather than reconstructing 16-column canonical events from legacy row-log columns; level
  merge and late re-seal read block bytes/late IDs and verify content genuinely from
  PostgreSQL.
- Blocks are 65,536 rows (16 blocks/1M) versus EXP-002 64 MiB blocks (15 blocks/1M); no
  block/row-group target sweep. Level merge is one merge step; cascaded multi-level merges,
  concurrent ingest/query/compaction, block-aware erasure cost and restore/PITR (`EXP-008`)
  are unmeasured.
- **Variance disclosure / accepted methodology deviation (methodology §4):**
  `row_log_1m_reference` WAL median is **1,853.316 B/event** (min **1,451.059**, max
  **1,881.682**) → spread **23.24%** `(max−min)/median`, above the §4 **20%** rule. `r3`
  (`run_index` 3) had 2 `checkpoint_requested` / 1 checkpoint done vs 3/2, 45,296 WAL FPI
  vs 99,884–104,581, 157.9 s ingest wall vs 121.9–127.9 s, and 4 autovacuum jobs vs 2–3.
  Excluding r3, spread is **2.00%** (median 1,864.517); the all-5 median 1,853.316 shifts
  only −0.60% from the non-r3 median, and the worst-case cross-run row-log/block-direct
  WAL ratio is still **14.88×** (1,451.059 / 97.544 B/event). All 5 runs are retained (no
  silent outlier removal). **Owner-visible accepted waiver:** no additional full rerun
  for this goal; the noise source is documented checkpoint/autovacuum/host timing and
  r3's lower row-log WAL only understates row-log cost. Future capacity work should
  control checkpoint timing or use more runs on a quiet host.
- WAL varies with checkpoint timing/autovacuum; `track_io_timing=off` so `pg_stat_io` time
  fields are 0 (checkpointer times and CPU reported); single host with co-tenant containers
  (`oe-pg18-ing001`, `oe-pg18-srch001`), no quiet-host latency claim; p95=max for n=5.
  `synchronous_commit=off` not measured per OQ-11. Fault injection covers 1k-row protocol/
  crash boundaries, not PITR.
- Full evidence, digest-fix/attempt-1 details, verification commands, source hashes
  (`8b994691…` harness; reused EXP-002 `29525aea…`) and artifact `SHA256SUMS`
  (`9b3484e4…`) are in [EXP-004.md](../evidence/EXP-004.md) and the artifact README.

## 6. EXP-005 — Tantivy segments stored in PostgreSQL

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-010; task `EXP-005`; downstream `SRCH-002`, `SRCH-003`, `OQ-07`, R-16.
- **Hypothesis:** building immutable Tantivy segments over configured event fields and
  storing them as `BYTEA` in PostgreSQL gives useful lexical/prefix/fuzzy search with
  acceptable index bytes/event, build/merge cost and freshness; otherwise columnar
  scans/promoted columns are sufficient.
- **Variants:** configured field sets (small: event type + a few identifier/name fields;
  medium: plus selected properties/promoted columns; never all properties by default);
  segment sizes 10k/100k/1M docs; incremental small segments + merge; baseline PostgreSQL
  filter/JSONB and columnar scan (EXP-001 engine / SQL) on the same fixture.
- **Dataset:** 1M+ events over 100k+ profiles with realistic term cardinalities, repeated
  event types, prefix/typo queries, selective and broad filters; fixed deterministic seed.
- **Controls:** same host/PG/block fixture, release build, cache states recorded, query set
  pinned, result correctness checked against reference scan; erasure/tombstone scenario
  included.
- **Metrics:** index bytes/event and ratio to raw bytes, build CPU/time per 1M docs, merge
  time and write amplification, query p50/p95/p99, ingestion→searchable freshness lag,
  `BYTEA` fetch/load time, memory, rebuild time from blocks, tombstone/erasure rewrite cost.
- **Correctness checks:** search results match reference predicate results; deleted/erased
  subjects absent; rebuild deterministic; corrupt segment detected; per-tenant isolation.
- **Acceptance / decision rule:** proceed with Tantivy segments only if index bytes/event
  fit an agreed budget (propose ≤10% of raw event bytes for default fields) and p95 query
  latency materially beats SQL/columnar scans on configured full-text queries, with merge
  and freshness acceptable; otherwise descope SRCH-002/003 to columnar/promoted scans and
  update ADR-010. Default remains: index only configured fields, rebuildable from blocks.
- **Expected decision impact:** search architecture scope, storage-cost model search term,
  OQ-07 product decision.
- **Threats:** synthetic vocabulary/cardinality, single-node cache effects; no PII fields
  indexed.

Raw results template (empty — pending execution):

| Field set / segment size | Index B/event | Build s/1M | Merge cost | p95 query (ms) | Freshness lag (ms) | Erasure rewrite pass |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| _pending_ | — | — | — | — | — | — |

## 7. EXP-006 — Roaring bitmap segmentation memory/update/query cost

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-011; task `EXP-006`; downstream `SEG-003`, `OQ-08`, R-17.
- **Hypothesis:** Roaring bitmaps over stable customer IDs speed up high-selectivity
  predicate intersections at large profile counts compared with SQL/columnar evaluation,
  but memory and incremental update/serialization costs make them unsuitable as a universal
  index; the planner should use them only for measured workloads.
- **Variants:** bitmap indexes per predicate bucket (attribute equality/set, event-count
  window, recent-activity) and segment intersection; baseline SQL (current evaluator) and
  columnar scan (EXP-001/SEG-002 path); cardinalities 100k, 1M, 10M profiles; intersection
  of 2–5 predicates; dirty-user incremental update batches and identity merge updates.
- **Controls:** same profile/event fixture, same query set, release build, memory limit
  recorded, cold/warm and serialized vs in-memory bitmap measured separately.
- **Metrics:** memory bytes per bitmap/cardinality, serialized bytes, build time per 1M
  IDs, update time per dirty user/event batch, intersection p50/p95/p99, compare to SQL/
  columnar latency, merge/unmerge update amplification, compaction cost, rebuild time.
- **Correctness checks:** bitmap membership equals reference evaluation over the fixture
  including late events, identity merges/unmerges, rolling-window expiry; stale/erased
  users absent; deterministic serialization.
- **Acceptance / decision rule:** planner may adopt bitmap strategy by default only for
  predicate classes/cardinalities where it beats SQL/columnar on p95 and update cost stays
  within worker budget; otherwise keep SQL/columnar default and make bitmaps opt-in/
  measurement-gated (SEG-003 may be deferred).
- **Expected decision impact:** SEG-003 scope, planner defaults, segmentation memory budget.
- **Threats:** sparse tenants and low-cardinality predicates may show different results;
  synthetic dirty-user distribution.

Raw results template (empty — pending execution):

| Cardinality | Predicate set | Bitmap memory (MB) | Build (s) | Update (ms/batch) | Intersect p95 (ms) | SQL p95 (ms) | Columnar p95 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| _pending_ | _pending_ | — | — | — | — | — | — |

## 8. EXP-007 — Durable checkpoint commit-order concurrency and fault prototype

- **Status:** **Completed — Measured (this goal)**. Evidence: [EXP-007.md](../evidence/EXP-007.md);
  artifact: [README.md](../../../benchmarks/results/EXP-007/20261231T165716Z/README.md).
  **585/585 checks passed** (all required), **0 required failures**; 23 scenarios × 5 runs
  (base seed `20261231`, effective seeds `20261231`–`20261235`) on PostgreSQL 18.7
  (`oe-pg18-exp007`, `synchronous_commit=on`, fresh schema per scenario). Verdict: **PASS**.
- **Gate:** ADR-007; task `EXP-007`; downstream `DUR-001`, `DUR-002`; invariant INV-C2.
- **Hypothesis (confirmed):** a bare sequence cursor can skip committed work when transactions
  commit out of allocation order; row-state claims (outbox state transitions, `FOR UPDATE SKIP
  LOCKED` with leases/fencing) and a snapshot-horizon watermark
  (`pg_snapshot_xmin(pg_current_snapshot())` below oldest active transaction) avoid skips.
- **Variants (measured):** (a) naive sequence cursor and naive xid cursor (negative controls);
  (b) row-state claim protocol (`exp007.tasks`, `FOR UPDATE SKIP LOCKED`, 150 ms leases,
  fencing token validated in the completion statement); (c) snapshot-horizon watermark
  protocol (`REPEATABLE READ` snapshot, `pg_snapshot_xmin(pg_current_snapshot())` horizon,
  `producer_xid = txid_current()`, idempotent projections with `ON CONFLICT DO NOTHING` and
  apply-attempt logging, checkpoint compare-and-swap); (d) combined per ADR-007 (row-state
  for queues, horizon-safe watermark for ordered streams).
- **Workload (measured):** real concurrent PostgreSQL connections (stdlib PG v3 wire client)
  with producer transactions held open and committed in deterministic interleaved orders;
  consumer claims/processing and checkpoint passes; short DB-clock sleeps only to expire
  150 ms leases; abrupt TCP socket close for worker crash simulation; stale-worker attempts;
  multi-threaded concurrent consumers/workers; real transaction abort and long-transaction
  horizon pinning. No PostgreSQL mocks.
- **Controls (measured):** disposable PG 18 container label verified as `disposable-pg18`,
  deterministic scheduling seeds, fresh `exp007` schema per scenario, 5 runs per scenario
  (23 scenarios → 115 scenario runs; 585 checks), container removed after the run.
- **Not measured (limitations):** correctness/interleaving prototype only; claim
  latency/throughput, checkpoint lag (ms), lock-wait/deadlock counters and recovery time were
  not measured; no timing claims are made. Crashes are simulated by abrupt socket close; PostgreSQL
  server restart, primary failover, network partition and xid wraparound/freeze are untested.
  Fresh single-node cluster; `txid_current()` epoch-extended bigint (production must monitor
  horizon/oldest xmin and wrap); external side effects modelled with local idempotent
  projections (ADR-013 out of scope); single host with co-tenant containers; deterministic
  schedules are not exhaustive; no PII or production secrets.

Measured results (this goal):

| Protocol | Scenarios | Runs | Skipped committed | Duplicate effects | Stale-worker rejections | Failed runs | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| bare_sequence_cursor | 2 | 10 | 10 | 0 | 0 | 0 | anomaly demonstrated (negative control) |
| bare_xid_cursor | 1 | 5 | 5 | 0 | 0 | 0 | anomaly demonstrated (negative control) |
| row_state_claims | 10 | 50 | 0 | 0 | 20 | 0 | pass |
| snapshot_horizon | 10 | 50 | 0 | 0 | 20 | 0 | pass |

- **Naive controls:** both bare sequence and bare xid cursors skipped committed `e1` in all 5
  runs when a lower-sequence/lower-xid producer committed after the higher one; the three-tx
  sequence control committed `e2`, `e3`, then `e1` and processed only `e2`, `e3`
  (`anomaly_demonstrated=true`; skipped totals 10 sequence + 5 xid).
- **Protocol A (row-state claims):** late/three-tx commit-drain orders followed commit
  visibility (`[2,1]`, `[3,2,1]`, seeded permutation `[2,1,4,5,3]`) with zero skipped;
  `SKIP LOCKED` claimed task 2 while task 1 was row-locked then claimed task 1 after release;
  4 concurrent workers processed 8 seeded tasks exactly once (no duplicate claims/effects);
  expired lease reclaim issued a new fencing token and rejected stale workers (10 rejections
  across 5 runs); crash before completion commit rolled back (5 stale rejections), crash after
  claim reclaimed after expiry (5 stale rejections), crash after commit persisted one effect;
  a long-running unrelated transaction did not block task processing. Duplicate effects 0.
- **Protocol B (snapshot-horizon watermark):** Concurrent pass 1 with an active producer
  selected nothing and advanced the checkpoint only to the pinned horizon (observed xip
  contained the horizon); after the late commit pass 2 processed `[1,2]` in sequence order.
  Three-tx late commits processed batches `[[],[],[1,2,3],[]]`; aborted late transaction was
  never projected; a long transaction (`xid 3282`) pinned the horizon while committed event
  `xid 3283` waited (`processed_during_stall=0`) and was processed after release; concurrent
  workers produced exactly one winner while the others were rejected by `40001`/zero-row CAS
  (20 stale rejections total: 5 concurrent fencing + 5 CAS predicate + 10 multi-worker
  refresh); crash before commit rolled back effects and checkpoint atomically; replayed
  committed effect logged `inserted=false` with one projection and zero duplicate effects;
  seeded 5-producer interleavings processed `[1..5]` in sequence order with zero skipped.
- **Acceptance / decision rule:** met — both protocols passed all interleavings/faults with
  zero skipped committed work and zero duplicate effects; naive sequence/xid cursors
  demonstrated the anomaly; ADR-007 records the measured hybrid recommendation (row-state
  claims for queues/outbox/tasks; snapshot-horizon watermark for ordered streams; bare
  sequence/xid cursors rejected).
- **Expected decision impact:** durable execution primitives and checkpoint API; ADR-007 moves
  from "proven by concurrency test" to measured evidence; DUR-001/002 implement the hybrid.
- **Threats:** deterministic Python-level interleaving covers scheduled races, not every
  timing; fault injection is socket-level only. Raw detail: `raw/scenarios.jsonl`,
  `raw/checks.jsonl`, `summary.json`, `summary.md`.

## 9. EXP-008 — Backup, PITR and restore drill baseline

- **Status:** **Measured (this goal) — provisional** — 2026-12-31, run `20261231T182911Z`; 3 independent drills on disposable PostgreSQL 18.7, seed `20261231`; PASS (73/73 checks); evidence: [EXP-008.md](../evidence/EXP-008.md); artifact: [README](../../../benchmarks/results/EXP-008/20261231T182911Z/README.md).
- **Gate:** ADR-018, INV-R3, risk R-24; task `EXP-008`; downstream `LIFE-004`, `OPS-001`.
- **Scope basis:** real migrations `0001..0017` plus synthetic `drill.*` tables (not the production block/manifest schema; `FMT-003`/`STO-002` pending), single-host local container archive/backup, uncompressed `pg_basebackup -X stream -c fast --manifest-checksums=SHA256`, `wal_compression=off`, WAL segment 16 MiB, local archive with 17 segments / 285.2 MB per run, explicit WAL switches (`archive_timeout=0`). No offsite/encryption/vault key destruction/OQ-18, bit-rot, disk-full, failover, `/readyz`, or mid-transaction target was exercised. Timestamp-target PITR was not executed (validation-only); only LSN-target PITR ran.
- **Hypothesis:** a documented `pg_basebackup`/WAL-archive PITR procedure (and logical backup comparison) can restore a populated Open-Engage database to a point after an acknowledged commit, pass data/invariant verification and resume consumers without losing work or duplicating provider side effects beyond documented bounds; restore time and gaps are measurable.
- **Variants executed:** (a) physical base backup + WAL archive PITR to good LSN (bad transaction excluded); (b) base backup + WAL archive replay to latest archived WAL (bad transaction included); (c) logical `pg_dump -Fc`/`pg_restore` snapshot (no PITR). Failure injection: 8/8 invalid restore targets rejected per run, archive-gap preflight detected a removed segment, and a real missing-WAL restore failed loudly/non-queryable (PG18 `pg_ctl -w start` returned 0 before archive recovery failed; harness detects postmaster exit and records `effective_failure_code=1`).
- **Dataset:** synthetic traffic fixture with known event IDs/checksums, dedupe, delivery ledger, audit chain, profiles seeded in real tables and synthetic `drill.*` block/manifest/consumer checkpoint state; 156.7 MB dataset. Not exercised: consents/signals/outbox/ambiguous ledger/vault/erasure canary/`/readyz`/mid-tx target; keys were not included in the backup.
- **Measured results (median of 3 drills; min–max in evidence):** see table below. Achieved RPO = 0 acknowledged commits lost to the target LSN (applies to acknowledged commits whose WAL was archived to the target; `archive_timeout=0` uses explicit switches). The 3-run spread exceeds 20% for PITR/latest RTO and throughput (no percentile/tail/SLA claim).
- **Correctness checks:** 73/73 checks passed across runs (ordered logical digests, audit chain, block payload checksums, manifest hash/state invariants, consumer checkpoint/resume `new_rows=20`, PITR/latest marker + canary proofs); 14/14 harness unit tests passed. Runbook/harness captured under `experiments/EXP-008/`.
- **Acceptance / decision rule:** procedure executed on disposable PostgreSQL; restore time/RPO/RTO and gaps published with limitations; runbook captured. Any restore failure or unexplained invariant break blocks readiness and records a risk. Production block/manifest restore and erasure/key-destruction replay remain required before production RTO/RPO claims.
- **Expected decision impact:** baseline RPO/RTO documentation, backup/retention economics, restore drill harness (LIFE-004), operator upgrade/rollback runbooks.
- **Threats/limits:** single-host restore differs from cross-region/disaster; logical dump timing differs from physical PITR; synthetic `drill.*` tables differ from production block/manifest schema; uncompressed local archive with non-atomic `cp`; 3 runs on a shared host with co-tenant containers; backup storage not yet in cost model.

Measured results (run `20261231T182911Z`, 3 drills):

| Method | Dataset size | Backup time | Backup size | Restore time (RTO) | Recovery point (RPO) | Verification | Gaps |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| PITR to good LSN | 156.7 MB | 4.094 s (3.802–4.338) | 185.3 MB | 2.355 s (1.732–2.585) | 0 acknowledged commits lost; bad txn excluded | 73/73 checks pass; `pg_verifybackup` 0.154 s | single-host local archive, synthetic `drill.*` tables, no offsite/encryption, 3 runs >20% spread |
| Latest WAL replay | 156.7 MB | 4.094 s | 185.3 MB | 1.512 s (1.322–3.580) | archive end; bad txn included | 73/73 checks pass | same; RTO 149% spread |
| Logical `pg_dump -Fc`/`pg_restore` | 156.7 MB | 1.372 s (1.225–1.465) | 15.6 MB | 3.269 s (3.109–3.804) | snapshot only, no PITR | 73/73 checks pass | snapshot only, no PITR; 21% spread |

## 10. Decision gate summary

| ADR | Current status | Experiment(s) | What must be recorded before status changes |
| --- | --- | --- | --- |
| ADR-003 hybrid log+blocks | Recommended (EXP-004 measured) | EXP-004 | Measured WAL/bytes-per-event and compaction amplification recorded (435/435 checks; 2× headroom sufficient, 1.3× insufficient; row-log WAL variance waiver disclosed); final block/row-group/promoted defaults pending OQ-05, EXP-003 per-column-chunk owner decision and full-schema calibration |
| ADR-004 Parquet+Zstd block format | Recommended (EXP-002, EXP-003 and EXP-004 measured; owner decision on column chunks pending) | EXP-002, EXP-003, EXP-004 | EXP-002 Zstd level/row group/block size, EXP-004 WAL/block-storage/promoted costs (reference 94.6 DB B/ev, promoted +1.92%) measured at 65,536-row blocks; EXP-003 quiet-host run satisfies §4 and recommends per-column chunks under the pre-registered rule (wide projection ~17–18% slower; +0.55% storage; new layout/version needs owner approval); final sizing/OQ-05 owner decision pending |
| ADR-007 durable consumption | Recommended (EXP-007 measured: hybrid row-state claims + snapshot-horizon) | EXP-007 | Protocol measured with concurrent commit-order + fault tests; wraparound/failover follow-ups recorded in ADR-007 |
| ADR-008 DataFusion | **Provisional DataFusion retained after EXP-001 (Python-binding harness; latency provisional per methodology §4 variance); Rust integration gate open** | EXP-001 (measured 2026-12-31) | Rust integration spike: single-binary build/compile, PG BYTEA `TableProvider`/pushdown, memory pools/spill limits, cancellation/timeout, hybrid joins, concurrency, license audit; final owner approval |
| ADR-010 search architecture | Recommended (index size/freshness measured) | EXP-005 | Index bytes/event, merge/freshness; build or descope Tantivy |
| ADR-011 segmentation planner | Recommended (bitmap experiment-gated) | EXP-006 | Bitmap memory/update/query vs SQL/columnar; planner defaults |
| ADR-018 storage lifecycle | Recommended (EXP-004 and EXP-008 measured; EXP-008 provisional) | EXP-004, EXP-008 | Measured WAL/bytes-per-event and compaction headroom (2× sufficient / 1.3× insufficient; row-log WAL variance waiver disclosed); EXP-008 baseline restore drill/RPO-RTO recorded on synthetic disposable PG (3 runs, >20% spread); re-run restore drill after M02/M03 with production block/manifest bytes and search segments; production erasure rewrite and concurrent compaction remain unmeasured |

Except the EXP-001, EXP-002, EXP-003, EXP-004, EXP-007 and EXP-008 **Measured (this goal)** results above, all
other numbers in this document are **Assumption** placeholders (thresholds proposed for the
experiment task) and **not Measured**; they must not be quoted as results.

# Experimental results and protocols (EXP-001..EXP-008)

Status: **EXP-002 is completed and reported (Measured (this goal)); EXP-001 and EXP-003..EXP-008 are "Not run in this research goal (experiment required)".**
Date: 2026-12-31. Repository state at blueprint: HEAD `4606307`; EXP-002 was measured on base commit `1bb213e` with the isolated harness/artifact (see [EXP-002 evidence](../evidence/EXP-002.md)).

No experiment other than EXP-002 was executed while writing this blueprint; no numbers in the
remaining result templates are real. Historical measurements quoted as context are labelled **Measured
(historical)** and come from the archived 2026-12-30 capacity plan. Each experiment follows
[`methodology.md`](methodology.md) (disposable PostgreSQL via `TestDb::fresh`, ≥5 runs,
nearest-rank percentiles with sample-size caveat, correctness checks before timing, raw
artifacts under `benchmarks/results/<EXP-ID>/`). Task IDs are in
`implementation/TASK_GRAPH.yaml`; these experiments are milestone M01 and depend on
`BASE-001`.

## 1. Experiment register and decision gates

| ID | Question | Status | Task | Decision gate (ADR) | Primary decision impact |
| --- | --- | --- | --- | --- | --- |
| EXP-001 | DataFusion vs DuckDB embedded analytics engine | **Not run in this research goal (experiment required)** | EXP-001 | ADR-008 (**Experiment required**) | Analytics engine choice, ANA-001 crate/FFI shape, reversal cost |
| EXP-002 | Parquet+Zstd vs Arrow IPC vs row-log compression/size/CPU | **Completed — Measured (this goal)** ([evidence](../evidence/EXP-002.md); [artifact](../../../benchmarks/results/EXP-002/20261231T152428Z/README.md)) | EXP-002 | ADR-004 (codec/size calibrated by experiment) | Block format defaults (Zstd level, row group, block size), format viability |
| EXP-003 | Whole block BYTEA vs separate column chunks | **Not run in this research goal (experiment required)** | EXP-003 | ADR-004 storage layout note | Block retrieval layout; whether chunking complexity is justified |
| EXP-004 | Row log vs block WAL/physical storage bytes per event | **Not run in this research goal (experiment required)** | EXP-004 | ADR-003, ADR-018 | Capacity/storage models; compaction headroom; WAL budgets |
| EXP-005 | Tantivy segments stored in PostgreSQL (size/freshness/merge) | **Not run in this research goal (experiment required)** | EXP-005 | ADR-010 | Whether Tantivy search is built or descoped (SRCH-002/003) |
| EXP-006 | Roaring bitmap segmentation memory/update/query | **Not run in this research goal (experiment required)** | EXP-006 | ADR-011 | Whether/when planner uses bitmaps (SEG-003 experiment-gated) |
| EXP-007 | Durable checkpoint commit-order concurrency/fault prototype | **Not run in this research goal (experiment required)** | EXP-007 | ADR-007 | Checkpoint protocol choice for DUR-001/002 (INV-C2) |
| EXP-008 | Backup, PITR and restore drill baseline | **Not run in this research goal (experiment required)** | EXP-008 | ADR-018, INV-R3, R-24 | RPO/RTO evidence, LIFE-004 drill harness, OPS-001 runbook |

**Gate rule:** the dependent ADR remains provisional/recommended-with-experiment until the
experiment report is published with raw artifacts. If an experiment is inconclusive, the
fallback named in its acceptance rule is used and the ADR is updated explicitly; no
architectural commitment is made on synthetic expectations (R-01, R-02, R-16, R-17).

## 2. EXP-001 — DataFusion vs DuckDB analytics engine bake-off

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-008 (**Experiment required**, provisional DataFusion); task `EXP-001`;
  downstream `ANA-001`.
- **Hypothesis:** both embedded engines compute identical results over the same
  PostgreSQL-stored Parquet blocks; DataFusion's shared Arrow/Parquet representation, custom
  `TableProvider`, async streaming, memory pools and cancellation justify its integration
  cost, unless DuckDB is materially faster/simpler on the representative workload.
- **Variants:** DataFusion (Rust, current crate version pinned in experiment only) vs DuckDB
  (embedded via its Rust binding/C FFI), both behind the same minimal query trait.
- **Dataset:** identical Parquet fixture produced by EXP-002 harness: 1M and 10M events
  (512 B reference plus sparse/verbose payloads), promoted columns, row groups sized per
  EXP-002; tables for profile join; predicate/projection queries covering
  aggregation (`GROUP BY type`), filtered scan, distinct users, funnels/session-like
  sequence, top-N, narrow column projection, and join with PostgreSQL profile table.
- **Controls:** same host, release builds, same memory limit (e.g., 512 MB/query),
  concurrency 1/4/16, cold and warm cache separated, same Parquet bytes, same result
  assertions, engine versions and licenses recorded.
- **Metrics:** query latency p50/p95/p99 (nearest-rank, ≥100 samples for p99), planning
  time, peak RSS and spill bytes, rows/row-groups scanned (pushdown proof), cancellation
  latency, concurrent throughput, binary size, clean build time, dependency count/license,
  integration LOC/complexity.
- **Correctness checks:** identical result sets (types/order where defined) to a reference
  SQL result; pushdown verified by counters; memory limit enforced; cancellation stops work.
- **Acceptance / decision rule:** both engines pass correctness. Choose DataFusion if it is
  within 1.5× DuckDB latency on the aggregate/narrow queries, or wins on integration
  criteria (shared Arrow/Parquet with storage, custom PG-backed `TableProvider`, bounded
  memory + cancellation, single Rust binary, Apache-2.0) without tail regressions; choose
  DuckDB if DataFusion is >2× slower or cannot meet memory/pushdown/cancellation gates and
  DuckDB integration passes the same limits. Record reversal cost in ADR-008 either way.
- **Expected decision impact:** resolves `OQ-04`; sets ANA-001 implementation and whether an
  engine-swap adapter must remain longer. Keep engine behind a trait so reversal is bounded.
- **Threats:** fixture shape, cache warmness, query set not covering DataFusion-specific
  strengths (streaming/spill); note all in limitations.

Raw results template (empty — pending execution):

| Variant | Query class | p50 (ms) | p95 (ms) | p99 (ms) | Peak RSS (MB) | Spill (MB) | Build (s) | Binary (MB) | Correctness |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| _pending_ | _pending_ | — | — | — | — | — | — | — | — |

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
  assume fixed rg65,536 meets a hard 64 MiB target for all payload classes; EXP-004 should
  calibrate the final row-group/block policy, TOAST interaction, WAL and promoted-column cost.
- **Integrity:** keep Parquet page checksums enabled and external SHA-256 mandatory on read.
- **Arrow IPC:** compressed IPC Zstd 3 is close in size (reference 91.5 vs 91.4 B/ev at 100k;
  verbose 487.7 vs 495.4) and faster in this harness, but has no row-group pruning/statistics
  and no internal checksum; it remains in-memory/streaming only, not the durable format.
- **Gate:** EXP-002 supplies measured format/codec/size evidence and proposed defaults for
  ADR-004/FMT-002; EXP-003 (whole-block vs column chunks) and EXP-004 (WAL, TOAST, promoted
  duplication, final calibration) remain pending before ADR-004 defaults are final.

## 4. EXP-003 — Whole-block BYTEA retrieval vs separate column chunks

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-004 (column-chunk split evaluated); task `EXP-003`; downstream `FMT-002`,
  `STO-004`.
- **Hypothesis:** fetching a whole Parquet block from PostgreSQL and projecting/filtering at
  decode is fast enough for narrow analytical queries; separate per-column-chunk rows only
  pay off when narrow projections are common and block transfer dominates.
- **Variants:** (a) single `BYTEA` per block, retrieve full bytes and decode only projected
  columns (Parquet column projection); (b) block split into separate column-chunk rows
  (e.g., envelope, properties, promoted column groups) in PostgreSQL, fetch only needed
  chunks; (c) optional: whole block stored with SQL-visible chunk metadata.
- **Dataset:** EXP-002 Parquet blocks (1M+ rows, row groups/block sizes from EXP-002) stored
  in PostgreSQL; query set: narrow (1 promoted column, selective filter), medium (3
  columns), wide (all columns/properties), aggregate-only, point/time-window scan.
- **Controls:** same PostgreSQL instance/settings, `shared_buffers`/cache state recorded,
  same block bytes, same result assertions, release build, concurrency 1/4/16.
- **Metrics:** bytes fetched from PostgreSQL per query, TOAST/DB bytes overhead per block,
  query p50/p95/p99, decode CPU, blocks/chunks read, queries/s, compression ratio impact of
  splitting, write/compaction complexity (row count, WAL per block), cache locality.
- **Correctness checks:** same query results across layouts; block checksums; chunk
  reassembly equals full block; missing chunk fails loudly; schema evolution still works.
- **Acceptance / decision rule:** keep whole-block BYTEA unless narrow queries are >2×
  slower or transfer >4× the needed column bytes and separate chunks reduce latency
  materially while keeping format/compaction complexity acceptable and within one block
  format version. Record explicit trade-off in ADR-004/FMT-002.
- **Expected decision impact:** FMT-002 block table layout, STO-004 reader interface,
  compaction write amplification (R-03).
- **Threats:** page cache warmth, single-node loopback hides network/storage latency.

Raw results template (empty — pending execution):

| Layout | Query class | Bytes fetched/query | p50 (ms) | p95 (ms) | DB bytes/block | Decode CPU (ms) | Correctness |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| _pending_ | _pending_ | — | — | — | — | — | — |

## 5. EXP-004 — Row log vs block WAL, physical storage and amplification

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-003, ADR-018; task `EXP-004`; downstream FMT-002, STO-003, capacity and
  storage-cost models; risk R-01/R-03.
- **Hypothesis:** row-per-event insert + indexes + dedupe/signals produces high WAL and
  database bytes/event; sealing closed windows into Parquet blocks preserves logical events
  with lower steady-state bytes/event, while compaction adds temporary read/write
  amplification and WAL that must be budgeted.
- **Variants:** (a) row log baseline ingest (fresh DB, batches ≤250, `synchronous_commit=on`,
  `fsync=on`); (b) block write/compaction path (write block row + manifest, verify checksum,
  delete source log rows only after manifest commit) at bounded batch sizes; (c) compaction
  levels/size-tier merge and late-event re-seal; measure temporary peak.
- **Dataset:** deterministic 1M+ event synthetic fixture with the same payload distributions
  as EXP-002; known recurring identities to isolate storage path; optional consumer-driven
  variant (signals/dirty rows consumed) reported separately; window sizes hourly/daily.
- **Controls:** identical PostgreSQL settings and storage; record `pg_wal_lsn_diff` and
  `pg_stat_wal` before/after; vacuum/checkpoint state reset via fresh DB; measure `fsync`/
  `synchronous_commit` unchanged; record checkpoint activity and autovacuum; separate
  ingest timing from fixture construction.
- **Metrics:** WAL bytes per accepted event and per commit; DB size growth per event (heap,
  TOAST, indexes, block BYTEA, manifest); bytes/event row vs block vs level-merged; WAL
  per block write/compaction; compaction write/read amplification; temporary disk peak
  ratio; CPU/IO time; seal latency; late-event re-seal cost; recovery after crash points.
- **Correctness checks:** INV-D2/D3: block readable only after manifest commit; crash at
  each transition leaves old or new state; row counts + canonical content checksums equal
  before/after compaction; no loss/dup; log delete only after block visibility; checksum
  corruption detected.
- **Acceptance / decision rule:** publish measured WAL/event and primary bytes/event for
  row and block paths with run ranges. Feed measured coefficients into
  `capacity-model.md`/`storage-cost-model.md` and replace modelled assumptions where
  measured; verify headroom 1.3–2× is sufficient for compaction peak or state the measured
  requirement. If block path does not reduce total bytes/WAL meaningfully, revisit ADR-004
  claims.
- **Expected decision impact:** quantitative storage/WAL model, compaction batch/level
  defaults, headroom provisioning, durability-latency trade-offs.
- **Threats:** synthetic consumers included/excluded changes bytes/event; WAL varies with
  checkpoint timing; single storage device.

Raw results template (empty — pending execution):

| Path | Events | WAL B/event | WAL B/commit | DB B/event | Peak disk ratio | Compaction amp. | Loss/dup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| _pending_ | — | — | — | — | — | — | — |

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

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-007; task `EXP-007`; downstream `DUR-001`, `DUR-002`; invariant INV-C2.
- **Hypothesis:** a bare sequence cursor can skip committed work when transactions commit
  out of allocation order; row-state claims (outbox state transitions, `FOR UPDATE SKIP
  LOCKED` with leases/fencing) and a snapshot-horizon watermark
  (`pg_snapshot_xmin(pg_current_snapshot())` below oldest active transaction) avoid skips.
- **Variants:** (a) naive sequence cursor (negative control); (b) row-state claim protocol;
  (c) snapshot-horizon watermark protocol; (d) combined per ADR-007 (row-state for queues,
  horizon-safe watermark for ordered streams).
- **Workload:** concurrent producer transactions allocate `ingest_seq`/insert outbox rows
  in deliberately interleaved commit orders (Tx A allocates lower, commits after Tx B);
  consumer claims/processes and checkpoints; crash/fault injection before/after commit,
  lease expiry, stale worker attempt, restart; multiple consumers.
- **Controls:** disposable PG 18 with `synchronous_commit=on`, deterministic scheduling
  seeds, per-run fresh DB, min 5 runs per fault scenario, iterations/samples recorded.
- **Metrics:** skipped committed events (must be 0), duplicate processing count (idempotent
  effect verified), checkpoint lag, claim latency/throughput, lock waits/deadlocks, stale
  worker rejected count, recovery time after crash, test determinism.
- **Correctness checks:** INV-C2 (no skip/past-uncommitted), INV-R2 (fencing token check in
  same statement/tx), exactly-once *effect* where idempotent keys exist; naive variant
  actually demonstrates the anomaly (otherwise test is too weak).
- **Acceptance / decision rule:** chosen protocol(s) pass all interleavings/faults with zero
  skipped work and zero double-effect beyond documented at-least-once; protocol and test
  design recorded in ADR-007; DUR-001/002 implement it.
- **Expected decision impact:** durable execution primitives and checkpoint API; moves
  ADR-007 from "proven by concurrency test" to proven.
- **Threats:** test harness may not reproduce real PostgreSQL snapshot timing; fault
  injection implementation must be reviewed.

Raw results template (empty — pending execution):

| Protocol | Interleavings | Skipped committed | Duplicate effects | Stale-worker rejected | Checkpoint lag (ms) | Fault reruns pass |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| _pending_ | — | — | — | — | — | — |

## 9. EXP-008 — Backup, PITR and restore drill baseline

- **Status:** Not run in this research goal (experiment required).
- **Gate:** ADR-018, INV-R3, risk R-24; task `EXP-008`; downstream `LIFE-004`, `OPS-001`.
- **Hypothesis:** a documented `pg_basebackup`/WAL-archive PITR procedure (and logical
  backup comparison) can restore a populated Open-Engage database to a point after an
  acknowledged commit, pass data/invariant verification and resume consumers without losing
  work or duplicating provider side effects beyond documented bounds; restore time and gaps
  are measurable.
- **Variants:** (a) `pg_dump`/restore; (b) physical base backup + WAL archive PITR to target
  timestamp/LSN; repeat when blocks/manifests exist (after M02/M03) with block bytes,
  manifest states and search segments included.
- **Dataset:** synthetic traffic fixture with known event IDs/checksums, profiles,
  consents, dedupe, signals/outbox, delivery ledger with ambiguous/unknown-outcome rows,
  audit chain, encrypted vault; keys (`APP_KEY`, `OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`)
  kept outside the backup as required; target point = after commit before HTTP response,
  and mid-transaction.
- **Controls:** disposable PostgreSQL 18 + separate backup target; recorded backup/WAL
  archive settings, compression, WAL segment size, retention; repeat median of 3 drills.
- **Metrics:** backup duration/size, restore duration (RTO in seconds and GB/s), achieved
  recovery point (RPO), verification pass (row counts/checksums, manifest states, audit
  verify, vault key destruction evidence, no canary PII), consumer resume + duplicate
  side-effect analysis, WAL archive gaps, commands/steps/gotchas.
- **Correctness checks:** restore smoke includes `/readyz`, count/checksum comparison,
  audit chain verification, erasure canary, signal/outbox no-loss and no blind retry of
  ambiguous sends; RPO for acknowledged commits verified at primary durability setting.
- **Acceptance / decision rule:** procedure executed on disposable PostgreSQL; restore
  time/RPO/RTO and gaps published with limitations; runbook captured for OPS-001/LIFE-004.
  Any restore failure or unexplained invariant break blocks readiness and records a risk.
- **Expected decision impact:** RPO/RTO documentation, backup/retention economics, restore
  drill harness (LIFE-004), operator upgrade/rollback runbooks.
- **Threats:** single-host restore differs from cross-region/disaster; logical dump timing
  differs from physical PITR; backup storage not yet in cost model measured.

Raw results template (empty — pending execution):

| Method | Dataset size | Backup time | Backup size | Restore time (RTO) | Recovery point (RPO) | Verification | Gaps |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| _pending_ | — | — | — | — | — | — | — |

## 10. Decision gate summary

| ADR | Current status | Experiment(s) | What must be recorded before status changes |
| --- | --- | --- | --- |
| ADR-003 hybrid log+blocks | Recommended | EXP-004 | Measured WAL/bytes-per-event and compaction amplification confirm benefit/limits |
| ADR-004 Parquet+Zstd block format | Recommended (EXP-002 measured; EXP-003 pending) | EXP-002, EXP-003 | EXP-002 Zstd level/row group/block size measured/proposed; EXP-003 retrieval layout pending |
| ADR-007 durable consumption | Recommended | EXP-007 | Protocol proven with concurrent commit-order + fault tests |
| ADR-008 DataFusion | **Experiment required** | EXP-001 | Engine choice, latency/memory/build evidence, reversal cost |
| ADR-010 search architecture | Recommended (index size/freshness measured) | EXP-005 | Index bytes/event, merge/freshness; build or descope Tantivy |
| ADR-011 segmentation planner | Recommended (bitmap experiment-gated) | EXP-006 | Bitmap memory/update/query vs SQL/columnar; planner defaults |
| ADR-018 storage lifecycle | Recommended | EXP-004, EXP-008 | Headroom/amplification measured; restore drill + RPO/RTO evidence |

All other numbers in this document are **Assumption** placeholders (thresholds proposed for
the experiment task) and **not Measured**; they must not be quoted as results.

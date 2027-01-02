> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-008: Embedded analytics engine — DataFusion provisional behind an experiment gate

- **Decision ID / Title:** ADR-008 — Embedded Apache DataFusion as the analytical engine over Parquet blocks and PostgreSQL tables
- **Status:** Provisional direction retained after EXP-001 measured 2026-12-31 (Python-binding harness; latency numbers provisional per methodology §4 run-to-run variance); Rust integration gate and final owner approval pending
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The repository contains no Arrow, Parquet, DataFusion or DuckDB dependency; dashboard and analytics queries execute SQL over JSONB event partitions and relational tables in PostgreSQL [V: `CURRENT_STATE.md` §6; `TECHNICAL_DEBT.md` TD-11]. ADR-003/004 introduce immutable Parquet blocks in PostgreSQL and a columnar event history. Those blocks require an execution layer that can scan projected columns, push down predicates, join with PostgreSQL relational state (profiles, consent, segments) and enforce memory/cancellation bounds inside the same Rust process.

The engine choice is consequential but not yet measured. DataFusion is the provisional recommendation; DuckDB is a credible embedded alternative; PostgreSQL-native execution and other libraries remain comparison points. Choosing an engine "because Rust" is not sufficient evidence.

## Problem

Which embedded analytical engine should execute historical analytics, projections/rebuilds, segmentation scans and exploration over Parquet blocks plus PostgreSQL tables, with predictable memory, cancellation, pushdown, Rust integration and no mandatory external service?

## Requirements / constraints

- **Embedded, no mandatory service:** runs in the Rust process using PostgreSQL as the only durable store (ADR-001).
- **Shared Arrow/Parquet representation with storage:** read Parquet blocks in `BYTEA` natively with projection and predicate/row-group pushdown (ADR-004).
- **Custom PostgreSQL-stored block access:** a `TableProvider`-style integration can fetch blocks/manifests from PostgreSQL and expose them as Arrow streams.
- **Bounded resources:** per-query memory pools/limits, spill where supported, cancellation, timeouts, streaming batches (INV-R1, INV-R4).
- **Hybrid planning:** combine block scans with PostgreSQL relational reads and projections/rollups; scalar/aggregation/window/join support sufficient for analytics and segmentation.
- **Rust-native or low-friction embedding with acceptable build/licensing:** Apache-2.0-compatible, single binary, acceptable build complexity.
- **Experiment-gated:** `EXP-001` compares DataFusion and DuckDB on the same Parquet fixture and workloads before the choice is final.
- **Contained blast radius:** engine sits behind a trait so replacement does not touch storage format, dashboard contracts or projections definitions.

## Alternatives

1. **Apache DataFusion (provisional recommendation).** Rust-native Arrow execution, SQL planner/optimizer, Parquet reader with pruning, custom `TableProvider`/catalog hooks, memory pools, spill and cancellation, async streaming, Apache-2.0 licensing. Risks: API evolution, integration effort for PostgreSQL block scanning/pushdown, correctness/performance of custom planner paths.
2. **DuckDB (C FFI embedded).** Mature embedded analytical database with excellent Parquet support and SQL surface, small operational footprint; C++ build via bundled library, FFI ownership/bridging, memory/cancellation control from Rust and hybrid PostgreSQL integration need careful measurement.
3. **PostgreSQL-native execution only.** No new engine dependency and full relational integration; scans Parquet only with difficulty (no native reader), keeps JSONB/row costs and lacks columnar pruning for block history; suitable for small/hot workloads and relational queries but not wide historical scans.
4. **Polars / Arrow compute libraries.** Fast Rust columnar primitives and lazy frames, but less complete SQL planning/execution for broad analytics/segmentation semantics, joins/windows and hybrid pushdown; would require building more planner surface.
5. **External OLAP service (ClickHouse, warehouse).** Strong large-scale analytics, but adds mandatory infrastructure, duplicated ingestion/storage, consistency/erasure/tenant concerns; rejected as mandatory default (ADR-023), possible optional tier later.

## Research evidence

- Apache DataFusion user/library documentation (SQL, DataFrame, Parquet, custom table providers, memory/cancellation configuration): https://datafusion.apache.org/ and https://datafusion.apache.org/user-guide/.
- Apache Arrow columnar format and Parquet format used by both candidates: https://arrow.apache.org/docs/format/Columnar.html, https://parquet.apache.org/docs/file-format/.
- DuckDB documentation (embedded operation, Parquet, extensions, C API): https://duckdb.org/docs/.
- Repository evidence: `CURRENT_STATE.md` §6; `TECHNICAL_DEBT.md` TD-11, TD-14; `ARCHITECTURE.md` §9.
- Workstream notes: `docs/engineering/research/analytics-engines.md`, `docs/engineering/research/storage-formats.md`, `docs/engineering/research/compression.md`, `docs/engineering/specifications/analytics-engine.md`.

## Experimental evidence

**Measured (this goal) — EXP-001, 2026-12-31, run `20261231T162427Z`.** Artifacts: `benchmarks/results/EXP-001/20261231T162427Z/` (historical artifact or harness removed; not current evidence); completion evidence: [`docs/engineering/evidence/EXP-001.md`](../evidence/EXP-001.md). Environment: Apple M1 (8 logical CPUs, 16 GiB RAM), macOS 26.6.2 arm64, Python 3.12.13; DataFusion Python 56.0.0, DuckDB Python 1.5.2, pyarrow 24.0.0 (Python bindings, not Rust release binaries). Fixture: deterministic 1,000,000-event Parquet, zstd, 65,536-row groups, 43,992,212 bytes, sha256 `e517e880810c0944a86831a2ab51753df03dde2a2f0055bfffc65e527f7824c0`; six identical-SQL queries (projection, range/equality predicates, group-by, sort/limit, filtered aggregate). Protocol: 5 independent worker runs × (1 warmup + 4 timed samples) = 20 samples/query/engine, nearest-rank p50/p95 (p99 not measured), warm OS cache, concurrency 1, no explicit memory limit; cargo/rustc quiet for 30 s checked before fixture/parity/pushdown stages (not immediately before latency workers; archived quiet check has no timestamp). Latency numbers are provisional per the variance disclosure below. Derived report files were refreshed in a follow-up polish commit without a benchmark rerun; raw artifacts remain byte-identical (see run README/summary provenance).

- **Parity:** PASS — all six queries produced identical canonical results/hashes across both engines and matched the independent pyarrow reference (`raw/parity.jsonl`).
- **Latency (p50 / p95 ms, DataFusion vs DuckDB; provisional — see variance below):** `projection_narrow` 10.348/15.431 vs 7.104/7.791 (1.46×/1.98×); `predicate_range` 2.398/2.701 vs 2.048/2.236 (1.17×/1.21×); `predicate_equality` 2.781/3.081 vs 2.104/2.825 (1.32×/1.09×); `aggregation_group_by` 9.326/9.931 vs 6.644/7.246 (1.40×/1.37×); `sort_limit` 6.770/8.007 vs 14.089/15.469 (0.48×/0.52×); `narrow_filtered_aggregate` 4.723/5.298 vs 3.645/3.910 (1.29×/1.35×). DuckDB was faster on five of six queries; DataFusion won `sort_limit`. Timing scope is asymmetric: the DuckDB timer includes Python `fetchall()` row conversion while the DataFusion timer stops after `collect()` and excludes Python row conversion.
- **Decision-rule facts:** aggregate/narrow max ratio p50 **1.46×** (within 1.5× = true), p95 **1.98×** (within 1.5× = false), any >2× = false; all-query max p50 1.46× / p95 1.98×. Median-of-per-run sensitivity: aggregate/narrow max ratio p50 **1.457×** (within 1.5× = true), p95 **1.503×** (within 1.5× = false). The pre-registered >2× DuckDB fallback trigger was **not** met, but p95 exceeded 1.5× and integration criteria were not measured; latency numbers are provisional per methodology §4.
- **Memory:** process peak-so-far RSS (`ru_maxrss` high-water mark, not isolated per-query memory; baseline current process RSS sampled before queries) DataFusion **273.1 MB** (baseline 62.5 MB) vs DuckDB **120.7 MB** (baseline 45.4 MB); no memory limit/spill forcing was applied and spill bytes were not measured.
- **Pushdown:** projection pushdown observed for all six queries on both engines; predicate pushdown observed for every filtered query. DataFusion row-group statistics pruned `predicate_range` 16 → 2 (14 pruned) and `narrow_filtered_aggregate` 16 → 5 (11 pruned). DuckDB plans/profile show scan-node filters for filtered queries and profiling bytes read (of 43,992,212 file bytes): projection 29,452; range 2,560; equality 17,181; group-by 36,893; sort 56,605; filtered aggregate 17,640; however, bytes read can also drop from column projection alone and DuckDB exposes no row-group skip counters, so this is bytes-read/plan evidence, not direct row-group-pruning proof (archived raw/summary `row_group_pruning_evidence` is a legacy bytes-read proxy).
- **Variance (provisional, methodology §4):** per-run p50 spread exceeds 20% for DataFusion `projection_narrow` 52.9% and DuckDB `predicate_equality` 34.8%; per-run p95 spread exceeds 20% for DataFusion `projection_narrow` 95.8%, `sort_limit` 22.5%, `narrow_filtered_aggregate` 28.1% and DuckDB `predicate_range` 35.4%, `predicate_equality` 50.5% (per-run p95 with 4 timed samples equals that run's maximum, so it is coarse). Methodology §4 requires increasing runs or fixing the source of noise before publishing; latency numbers are provisional pending more runs and no extra runs were fabricated.
- **Cancellation:** DuckDB `interrupt()` stopped an in-flight query in **13.459 ms** and the connection remained usable; DataFusion Python 56.0.0 exposes **no** cancellation/timeout API (`probed_api_matches: []`) and remained usable after a failed query. Rust-level DataFusion cancellation is unverified.
- **Footprint (Python binding wheels, prebuilt — not Rust release binaries):** DataFusion wheel 41.15 MB / installed 115.12 MB / native 112.93 MB (Apache-2.0 classifier); DuckDB wheel 13.57 MB / installed 39.06 MB / native 38.03 MB (MIT); pyarrow 24.0.0 installed 121.73 MB (Apache-2.0). Clean build time `null` (prebuilt wheels); Rust release binary size/build time and crate dependency/license audit were not measured; `Cargo.lock` contains no datafusion/duckdb crates.
- **Limitations:** Python-binding harness only; single M1 laptop; 1M events only; warm cache; concurrency 1; no PostgreSQL BYTEA block retrieval, custom `TableProvider`, profile join, 10M variant, cold-cache or spill-limit run; n=20 so p99 not measured; synthetic fixture; timing-scope asymmetry (DuckDB timer includes Python `fetchall()`, DataFusion excludes Python row conversion); RSS is process peak-so-far `ru_maxrss` not isolated per-query memory; quiet window checked before fixture/parity/pushdown without timestamp; latency provisional due to run-to-run variance; derived report files refreshed without rerun (raw byte-identical). Full list in the run `summary.md`/`README.md` and `docs/engineering/evidence/EXP-001.md`.

## Recommendation and selected approach (provisional; Rust integration gate open)

**Recommendation (2026-12-31, based on EXP-001 Measured (this goal) with provisional latency):** Retain **Apache DataFusion** as the provisional analytical engine behind the `AnalyticsEngine` trait, **conditional on a bounded Rust integration gate**. Before ADR-008 becomes final and `ANA-001` commits the crate/FFI shape, prove: (1) single Rust binary packaging, clean release build time/size and dependency/license audit; (2) PostgreSQL BYTEA-block `TableProvider` with correct projection/predicate/row-group pushdown and hybrid relational/profile joins; (3) memory-pool limits/spill and resource-error behavior under forced pressure; (4) cancellation/timeout propagation from API to operators; (5) concurrent workload throughput and parity. If DataFusion fails a gate, or aggregate/narrow latency regresses beyond 2× DuckDB without an offsetting integration advantage, switch the adapter to **DuckDB** — the measured fallback: faster on 5/6 queries, lower RSS and package footprint, working `interrupt()` API, MIT-licensed, while slower than DataFusion on `sort_limit`; DataFusion p95 is 1.98× DuckDB by ratio-of-medians (1.503× median-of-per-run, still just over 1.5×) and latency is provisional pending run-to-run variance reduction. The Python-binding measurements alone do not close OQ-04.

Embed **Apache DataFusion** as the analytical execution layer, isolated behind an engine trait:

- **Data path:** DataFusion scans projected columns from immutable Parquet blocks fetched via a custom table provider reading `events.event_blocks`/manifest snapshots from PostgreSQL; it reads PostgreSQL relational tables via SQL and combines them in one logical plan where appropriate.
- **Pushdown:** manifest/block statistics prune windows/blocks; Parquet row-group statistics and column projection prune inside blocks; filters push toward scans where semantics are safe. PostgreSQL predicates/indexes remain the choice for selective relational lookups.
- **Memory and cancellation:** each query runs with an explicit memory pool/budget, batch size and spill policy; cancellation tokens propagate from API timeout/client disconnect to operators and block decoding. Exceeding budget fails loudly with a resource error, never OOM or partial zero results.
- **Execution:** SQL/DataFrame plans cover funnels, cohorts, retention, sessionization, behavioral analytics, sequence matching, attribution, time-series aggregation and historical exploration; specialized operators are added only with measured need. Projections/rebuilds and segmentation large scans reuse the same engine when the planner selects columnar execution (ADR-009, ADR-011).
- **Snapshot consistency:** a query pins a manifest snapshot and a PostgreSQL snapshot (or documented read-committed semantics per workload) so blocks and relational reads correspond to a coherent view; late/unsealed windows are read from the log or marked as not-yet-covered via freshness metadata.
- **Boundary:** no DataFusion types leak into wire contracts, domain types or projection definitions. A thin `AnalyticsEngine` trait exposes execute/plan/cancel/metrics; if `EXP-001` favours DuckDB, an adapter can implement the same trait while storage format, definitions and callers remain.

## Rejected approaches and why

- **External OLAP as mandatory default:** adds infrastructure and duplicate state; not justified before embedded limits are measured.
- **PostgreSQL-native only:** cannot efficiently scan Parquet blocks; keeps wide JSONB/row scans as the analytical cost.
- **DataFusion chosen on "Rust-native" alone:** language affinity is necessary, not sufficient; `EXP-001` measures integration cost, memory control, cancellation and query performance against DuckDB.
- **DuckDB rejected outright:** it is a credible embedded alternative and may win the experiment; it is not rejected, only not the provisional pick because of FFI/memory/cancellation/hybrid-integration unknowns.
- **Polars/Arrow compute as full engine:** would require building/owning broad SQL planning and segmentation semantics that mature engines already provide.

## Correctness implications

Engine SQL/type semantics must be pinned and tested against expected results, especially numeric types/decimals, timestamps/time zones, null ordering and division. A query must pin a block-manifest snapshot so concurrent compaction cannot mix generations or double-count. Projection freshness/watermarks are explicit; errors and unsupported queries fail loudly (INV-R4). Analytics results never serve consent/eligibility decisions (ADR-009/013). If the custom table provider cannot prove pushdown correctness, it falls back to full decode rather than returning wrong pruned data.

## Performance implications

Vectorized columnar execution, projection and row-group pruning reduce I/O and decode work versus JSONB heap scans. Whole-block retrieval, JSON property decoding and promoted-column coverage influence scan speed (`EXP-002`/`EXP-003`). Query memory pools and spill trade throughput for bounded resource use; concurrent analytics competes with ingest/compaction for PostgreSQL I/O and must be admission-controlled (ADR-014). Engine startup/compile/binary size and async integration are part of `EXP-001`; no speedup is claimed in advance.

## Storage implications

The engine adds no canonical storage: blocks, manifests and projections remain in PostgreSQL. Spill files are temporary and bounded by disk quota/cleanup. Query results are streamed or materialized only when required by a caller/projection job. An engine-specific cache must be treated as derived/invalidated by manifest/version, never as durable state. Choosing an engine with better memory/spill behavior can reduce temporary disk pressure, but measurements come from `EXP-001`.

## Operational implications

Analytics runs in a role-selectable process with bounded pools and concurrency (ADR-014). Operators monitor query latency, memory limits hit, spill bytes, cancellations, failures and block-read throughput. Unsupported SQL/types produce explicit errors. Deployment packaging includes the engine library in the single binary; build toolchain complexity (especially C/C++ FFI if DuckDB wins) is an operational/build decision recorded with `EXP-001` evidence. No separate analytics cluster is operated by default.

## Migration implications

Dashboard/analytics call sites move behind an analytics/query adapter; legacy SQL over JSONB remains the fallback while parity tests compare result envelopes and rounding tolerances. The engine choice can change before/after cutover without touching canonical storage. Projections and segmentation planner call the trait, enabling dual-run/shadow comparisons against legacy results. Legacy trigger rollup replacement follows ADR-009; removal only after parity and freshness behaviour are accepted (ADR-022).

## Risks

- **R-02:** DataFusion Rust integration cost/correctness may exceed estimates or DuckDB may be simpler/faster; EXP-001 measured Python bindings (DuckDB faster on 5/6 queries, lower memory/footprint, working `interrupt()`; DataFusion p95 1.98× ratio-of-medians / 1.503× median-of-per-run; latency provisional due to run-to-run variance >20% on several pairs; Rust integration unverified); the Rust integration gate and trait isolation mitigate.
- **R-01:** block format/decode performance assumptions underpin engine gains; `EXP-002`/`EXP-003`.
- **R-14:** query memory/CPU exhaustion; memory pools, spill, cancellation, admission and timeouts.
- **R-19:** synthetic benchmark extrapolation; publish fixtures, hardware and limitations.
- **R-23:** engine build/dependencies must not pull in a hidden service or incompatible license.

## Reversal strategy

**Reversal cost (measured and bounded):** If DataFusion fails the integration gate or later causes operational/correctness problems, implement the DuckDB adapter behind the existing `AnalyticsEngine` trait and route queries to it; no storage or contract migration is required. Canonical Parquet blocks and manifests remain in PostgreSQL (`BYTEA`), the block format/version, projection/rollup definitions, segmentation plans, wire/dashboard result envelopes and legacy SQL path are unchanged. Implementation work is limited to: (a) DuckDB C/C++ embedding and Rust FFI ownership/packaging (MIT license, no data change); (b) PostgreSQL block fetch/materialization into DuckDB scans on the same Parquet bytes, including hybrid relational/profile joins; (c) `interrupt()`/timeout and memory-limit/spill configuration; (d) parity, pushdown and cancellation tests over the existing fixture; (e) dependency/license audit and build/single-binary packaging. The trait boundary also allows per-workload routing or reverting to PostgreSQL-native SQL for small/hot workloads. No canonical data is rewritten and no dual-write is needed; the main cost is the adapter/FFI build and re-verification, not data migration.

## Remaining uncertainty / open questions

- **OQ-04 / `EXP-001`:** Partially resolved by EXP-001 (2026-12-31 Python-binding harness: parity PASS, DataFusion within 1.5× on p50 but not p95, no >2× regression; median-of-per-run sensitivity p50 1.457× / p95 1.503×; latency provisional per methodology §4 because run-to-run variance exceeds 20% on several pairs; DuckDB faster 5/6, lower RSS/footprint, working `interrupt()`; DataFusion Python cancellation unavailable; derived report files refreshed without rerun). Final resolution requires the Rust integration gate above (hybrid PostgreSQL `TableProvider`/joins, memory pools/spill, cancellation/timeout, single-binary build, concurrency).
- Exact custom table-provider design for pushdown into PostgreSQL-stored block bytes.
- Snapshot consistency model for mixed block + PostgreSQL + live-log queries.
- Default memory/spill budgets and concurrency limits (depend on OQ-03 hardware tiers).
- Whether any optional external OLAP tier is ever warranted (OQ-10 / ADR-023).

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §9, §13, §14
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-R1, INV-R4, INV-D2
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-008
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-01, R-02, R-14, R-19, R-23
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-04
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-004](ADR-004-parquet-block-format-zstd.md), [ADR-009](ADR-009-projection-rollup-framework.md), [ADR-011](ADR-011-segmentation-planner.md), [ADR-014](ADR-014-resource-management-roles.md)
- Specifications: `docs/engineering/specifications/analytics-engine.md`, `specifications/storage-format.md`, `specifications/segmentation-engine.md`
- Experiment record: `docs/engineering/benchmarks/experimental-results.md` (`EXP-001` measured 2026-12-31; artifacts `benchmarks/results/EXP-001/20261231T162427Z/`; evidence `docs/engineering/evidence/EXP-001.md`)

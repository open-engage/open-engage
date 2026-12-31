# ADR-008: Embedded analytics engine — DataFusion provisional behind an experiment gate

- **Decision ID / Title:** ADR-008 — Embedded Apache DataFusion as the analytical engine over Parquet blocks and PostgreSQL tables
- **Status:** Owner-approved as provisional direction; experiment required (`EXP-001`) — 2026-12-31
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

None executed in this research goal. **`EXP-001` is required** and is the status gate for this ADR. Build an isolated harness reading the same Parquet fixture (from `EXP-002`/`EXP-004`) through each candidate and compare: query latency across scan/aggregate/join/window/segmentation-like workloads, memory use and spill under limits, cancellation responsiveness, binary/build complexity and compile time, license, error behaviour, and hybrid PostgreSQL-block/provider integration. Publish fixtures, commands and raw results in `docs/engineering/benchmarks/experimental-results.md`. Do not claim a winner before that data exists.

## Selected approach (provisional pending EXP-001)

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

- **R-02:** DataFusion integration cost/correctness may exceed estimates or DuckDB may be simpler/faster; `EXP-001` and trait isolation mitigate.
- **R-01:** block format/decode performance assumptions underpin engine gains; `EXP-002`/`EXP-003`.
- **R-14:** query memory/CPU exhaustion; memory pools, spill, cancellation, admission and timeouts.
- **R-19:** synthetic benchmark extrapolation; publish fixtures, hardware and limitations.
- **R-23:** engine build/dependencies must not pull in a hidden service or incompatible license.

## Reversal strategy

The engine is behind an `AnalyticsEngine` trait and an isolated experiment harness. Canonical storage is Parquet/PostgreSQL, not engine-specific. If DataFusion fails `EXP-001` or later causes operational/correctness problems, implement/switch the DuckDB (or PostgreSQL-native fallback) adapter for affected workloads while keeping projections, segmentation plans, block format and dashboard contracts. Feature flags can route queries per workload; legacy SQL path remains during migration.

## Remaining uncertainty / open questions

- **OQ-04 / `EXP-001`:** DataFusion versus DuckDB outcome, including hybrid PostgreSQL integration and memory/cancellation behaviour.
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
- Experiment record: `docs/engineering/benchmarks/experimental-results.md` (`EXP-001` required; results pending)

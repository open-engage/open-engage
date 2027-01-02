> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-016: Modular monolith repository architecture with incremental new crates

- **Decision ID / Title:** ADR-016 — Modular monolith crate architecture (formats/analytics/search/durable; dependency direction; pure adapters; role binaries)
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The Rust workspace currently has `crates/{domain,contracts,storage,engine,migrators,connectors,testkit}`, `apps/openengage` and `sdks/server-rust` [V: `CURRENT_STATE.md` §1, §3]. All SQL is confined to `storage` (and `migrators` for DDL), and `domain` is pure [V: `crate` module docs]. However `storage` is roughly 56k lines including tests with very large modules, `engine` imports `storage` directly, and `apps/openengage` owns HTTP, Inertia, CLI and all worker ticks in one process [V: `CURRENT_STATE.md` §3; `TECHNICAL_DEBT.md` TD-20, TD-21]. There are no `formats`, `analytics`, `search` or `durable` crates yet [V: `CURRENT_STATE.md` §6].

The target adds canonical Parquet blocks, DataFusion analytics, Tantivy segments, projection/rollup jobs, a unified durable runtime and block-aware lifecycle. Adding these directly into existing large modules would concentrate unrelated responsibilities and make compile/test isolation and ownership difficult. Splitting into microservices or extracting crates prematurely would add distributed-systems/coordination cost and slow migration.

## Problem

What repository/crate boundaries, dependency directions and runtime binary structure should organize the new subsystems so they can be developed, tested and migrated incrementally with strong isolation of formats and runtime primitives, without a big-bang restructure or premature microservices/crate explosion?

## Requirements / constraints

- **Modular monolith:** one codebase/release artifact family, one canonical PostgreSQL database, shared domain/contracts; role-selectable binaries/flags (ADR-014), not network microservices.
- **New capability boundaries:** crates/modules for `formats` (canonical event encoding, Parquet block codec, checksums, schema evolution), `analytics` (DataFusion integration, projection definitions/refresh), `search` (Tantivy segment build/query/store integration), `durable` (outbox/task/lease/fencing/timer/idempotency/workflow primitives).
- **Dependency direction enforced:** `domain` ← `contracts` ← `storage` / `formats` / `durable` / `analytics` / `search` ← `engine` ← app; `domain` has no I/O/web/DB dependencies; no SQL outside `storage` and `migrators`; connectors/adapters stay pure (no storage access).
- **Role binaries:** one application binary/CLI supports role modes (`serve-api`, worker, compaction, analytics) sharing the same services/crates (ADR-014).
- **Incremental extraction:** add crates only when ownership, compile-time isolation or dependency rules are earned; modules inside existing crates are acceptable initially. Avoid premature crate split/microservices.
- **Testability:** traits at storage/analytics/search/runtime boundaries enable dual implementations, parity tests, fake/fixture adapters and fault injection without leaking SQL.
- **Preserve current quality gates:** Rust fmt/clippy/tests, dashboard/SDK checks and disposable PostgreSQL testkit remain; new boundaries add architectural dependency checks.

## Alternatives

1. **Keep current crate layout and add modules wherever convenient (status quo+).** Lowest immediate churn, but new block/analytics/search/runtime logic would land in `storage`/`engine`/app, compounding large-module coupling and making compile/test isolation and ownership difficult.
2. **Modular monolith with incremental new crates and enforced dependency direction (selected).** Gives formats/analytics/search/durable clear homes and traits for parity/swap, while allowing modules to start inside existing crates where extraction is premature.
3. **Extract all crates/modules upfront in a big refactor.** Clean target quickly on paper, but mixes behavior-preserving moves with new functionality, creates huge diffs, risks regressions and violates incremental migration discipline.
4. **Microservices per domain/subsystem.** Strong physical isolation/scaling, but adds network contracts, distributed transactions/eventual consistency, deployment/ops burden and duplicates durable runtime/database coordination; premature for the team/product.
5. **Single giant crate or plugin system.** Simplest dependency graph, but no compile-time boundaries/enforced SQL/adapters rules; plugin dynamic loading adds unnecessary complexity.

## Research evidence

- Modular monolith and dependency-inversion principles, plus workstream repository architecture notes in `docs/engineering/specifications/observability.md` (adjacent migration architecture) and `docs/engineering/research/distributed-systems.md`.
- Rust workspace/crate dependency and compile-time isolation practices (Cargo workspace documentation: https://doc.rust-lang.org/cargo/reference/workspaces.html; Rust module visibility: https://doc.rust-lang.org/reference/visibility-and-privacy.html).
- Apache Arrow/Parquet, DataFusion and Tantivy library integration boundaries described in their docs and ADR-004/008/010: https://arrow.apache.org/docs/format/Columnar.html, https://datafusion.apache.org/, https://docs.rs/tantivy/latest/tantivy/.
- Repository evidence: `CURRENT_STATE.md` §1–§3, §6; `TECHNICAL_DEBT.md` TD-11, TD-12, TD-13, TD-16, TD-20, TD-21; `RISK_REGISTER.md` R-18.

## Experimental evidence

None executed in this research goal. Build times, crate-boundary compile savings and trait/runtime overhead have not been measured; they should be tracked as engineering metrics after extraction. No performance/build-time improvement is claimed.

## Selected approach

Adopt a **modular monolith** organized as follows (target tree from `ARCHITECTURE.md` §17), implemented incrementally:

- **Pure core:** `domain` (IDs, event model types, rule AST, taxonomy; zero I/O); `contracts` (wire types, receipts, problem details, config, cross-language fixtures); `connectors` (provider/channel adapters, OAuth/webhook clients; pure, no storage).
- **Storage and format:** `storage` (PostgreSQL repositories, transaction/query boundaries; all SQL); `formats` (new: canonical event encoding/canonicalization, Parquet block codec, checksums, schema/format versioning, block readers/writers); `storage-blocks` as a new crate only if ownership warrants it, otherwise an initial `storage` module (block store/manifest/compaction I/O plus lifecycle queries); `migrators` (single ordered checksummed migration chain, ADR-017).
- **Runtime/derived capabilities:** `storage::durable` owns outbox, task lease/fencing, timers and checkpoint/watermark primitives used by current consumers; `journeys` owns customer journey execution on those primitives. There is no generic workflow runtime in the first-release product. `analytics` owns DataFusion integration and projection refresh; `search` owns Tantivy segment build/query and segment storage. Each starts minimal and grows with actual consumers; no placeholder APIs.
- **Use-cases:** `engine` (ingestion, identity, segments, journeys, delivery, connectors orchestration, security/erasure, imports, maintenance, projections orchestration) depends on domain/contracts and storage/durable/analytics/search traits/crates, not HTTP/Inertia.
- **Application/role binaries:** `apps/openengage` owns HTTP/Inertia, CLI and role mode assembly (`serve-api`, worker, compaction, analytics, all-in-one); thin handlers call engine use-cases. No SQL or analytics engine types in handlers.
- **Test/support:** `testkit` (disposable PostgreSQL, fixtures, fault-injection helpers); SDKs unchanged; `experiments/` isolated and excluded from the production workspace so benchmark/POC dependencies never leak into production builds.

Dependency rules are enforced by CI/code review and automated dependency/import checks where practical:

- `domain` depends on no I/O/crate that performs I/O.
- SQL lives only in `storage` and `migrators`; other crates call repositories/traits.
- `connectors` has no storage dependency.
- `formats` depends on Arrow/Parquet libraries and domain/contracts, not on `storage`, `engine` or app HTTP types.
- `analytics`/`search`/`durable` expose narrow traits/APIs so engines and storage formats are swappable (ADR-008/010/012) and do not depend on app/dashboard wire types.
- No cycles; `engine` never depends on `apps/openengage`.
- Extracting a new crate requires a clear owner/responsibility and dependency benefit; otherwise keep a module within the established crate until it earns extraction.

Role binaries share one build/packaging pipeline; process separation is deployment configuration (ADR-014), not separate repos/services. New crates may initially be thin wrappers/modules during transition, but public APIs are kept minimal and versioned internally.

## Rejected approaches and why

- **Big-bang workspace restructure:** large risky diff mixed with functional changes; delays value and breaks bisect/review; incremental extraction with traits is safer.
- **Microservices by default:** network/distributed transaction/ops overhead without measured independent scaling needs; role processes give most operational isolation.
- **Premature crate per subsystem/feature:** over-fragmentation creates boilerplate, cross-crate churn and long compile graphs; modules/ownership boundaries first, crates when justified.
- **Single monolithic crate:** loses dependency direction/SQL confinement enforcement and compile/test isolation for new engines/formats.
- **Adapters touching storage or SQL outside storage:** bypasses transaction boundaries, invariants and parity testability; prohibited.

## Correctness implications

Format codecs/canonicalization are isolated and property-tested; storage owns transactional boundaries and SQL so dedupe/outbox/manifest invariants commit atomically. Traits enable dual implementations (legacy vs new evaluator/store/engine) with differential tests and shadow reads (ADR-022). Dependency rules prevent engine/adapters from bypassing validation, consent or tenant scoping via direct SQL. Pure domain types make deterministic workflows/canonicalization easier to test. Boundaries must not fragment a transaction across services; a use-case transaction is coordinated within engine/storage, never via distributed transactions.

## Performance implications

Crate boundaries do not imply network or serialization boundaries; same-process calls/traits keep overhead near zero relative to PostgreSQL/analytics work. Smaller crates can improve compile parallelism and incremental builds, though too many crates can increase link/build graph overhead. Traits used for engine/storage swappability may introduce dynamic dispatch in hot loops; implementations can use generics/static dispatch or concrete paths where measured, keeping trait objects at subsystem boundaries (query/engine/store), not per row. Analytics/compaction running in role processes isolates resource contention (ADR-014).

## Storage implications

Storage/schema ownership remains centralized in `storage` and `migrators`; new crates do not invent parallel schemas. `formats` owns block byte encoding/checksums; block-state/manifest queries stay in storage-blocks/storage so transactional visibility is consistent. Derived analytics/search/durable tables have clearly owned repositories and lifecycle registration (erasure/retention) with storage. Migrations remain a single chain. Experiments' storage artifacts stay outside production workspace/storage.

## Operational implications

One release artifact family (binary/CLI) still deploys as all-in-one or role processes; fewer moving parts than microservices. Crate ownership clarifies code review and on-call boundaries. Build/CI must enforce dependency rules and run testkit/PostgreSQL tests. New heavy libraries (DataFusion/Tantivy/Parquet) affect binary size/compile toolchain; license/SBOM checks apply (ADR-020). Observability spans can cross crate boundaries without network hops.

## Migration implications

Migrations proceed incrementally: add a crate/module alongside existing code, introduce a trait/adapter with legacy and new implementations, shadow/dual-read, switch behind flags, then delete legacy code. Avoid moving files and changing behavior in the same task; each extraction has parity tests. Existing `engine`→`storage` coupling is reduced gradually as traits earn their place, not rewritten upfront. CI dependency rules start as warnings/allowlists and tighten as legacy modules are drained (ADR-022).

## Risks

- **R-18:** too many new crates/subsystems implemented inconsistently; small tasks, minimal APIs, incremental extraction, avoid premature split.
- **R-10:** refactoring/migration regression; preserve behavior with parity tests and separate moves from behavior changes.
- **R-21:** new dependencies/license issues from engines/formats/search; license policy and source records.
- **R-14:** heavy libraries leaking unbounded resources; resource-management contracts (ADR-014).
- Trait abstraction overuse can complicate code; keep boundaries at meaningful seams and concrete internally.

## Reversal strategy

A crate split is a compile-time/organization choice, not a runtime service boundary; modules/crates can be merged back or moved if boundaries prove wrong. Traits at storage/engine/analytics/search/runtime boundaries allow swapping implementations and removing a new crate's use via feature flag. No data format or API contract depends on crate layout. Experiments remain isolated so removing an option leaves production workspace clean. Incremental extraction records rollback through the adapter/flag path rather than reverting entire histories.

## Remaining uncertainty / open questions

- **OQ-16:** deployment/packaging expectations for role-separated processes and crate/binary boundaries.
- Exact timing/naming of `storage-blocks` versus keeping block I/O as a `storage` module.
- Which traits deserve abstraction versus concrete calls (avoid over-abstraction).
- Tooling/CI enforcement for dependency direction/SQL confinement across Rust crates.
- Ownership/team boundaries and code-review responsibilities.
- Whether any optional deployment eventually justifies a separate service (would need a new ADR).

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §1, §13, §17
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-016
- [TECHNICAL_DEBT.md](../TECHNICAL_DEBT.md) TD-11, TD-12, TD-13, TD-16, TD-20, TD-21
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-10, R-14, R-18, R-21
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-16
- Related ADRs: [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-010](ADR-010-search-architecture.md), [ADR-012](ADR-012-durable-workflow-execution.md), [ADR-014](ADR-014-resource-management-roles.md), [ADR-017](ADR-017-single-migration-chain.md), [ADR-022](ADR-022-migration-strategy.md)
- Specifications: `docs/engineering/specifications/observability.md`, `specifications/storage-engine.md`, `specifications/resource-management.md`, `specifications/segmentation-engine.md`
- Repository evidence: `Cargo.toml`, `crates/*`, `apps/openengage/src`, `docs/archive/engineering-research/specs/07-runtime-and-workspace.md`

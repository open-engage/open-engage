> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-010: Search architecture — PostgreSQL entity search plus columnar and embedded Tantivy historical search

- **Decision ID / Title:** ADR-010 — Workload-split search: transactional PostgreSQL search, columnar scans and configured Tantivy segments stored in PostgreSQL
- **Status:** Owner-approved 2026-12-31 (implementation contract); Tantivy sizing remains gated by `EXP-005`
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The repository has no search index: profile/event filtering uses SQL predicates, `LIKE` and JSONB queries [V: `CURRENT_STATE.md` §6; `TECHNICAL_DEBT.md` TD-13]. Entity lookups already rely on PostgreSQL indexes (profile IDs, email/phone hashes, segment/journey IDs). Dynamic event-property filtering is unindexed and expensive, and there is no lexical/prefix/fuzzy search over names, configured attributes or event text. Elasticsearch/OpenSearch/Quickwit clusters are not dependencies and must not become mandatory [V: `CURRENT_STATE.md` §2].

Search workloads differ sharply: transactional entity lookup needs authoritative, immediately consistent PostgreSQL reads; historical event/property exploration can scan columnar blocks with pruned columns; full-text/fuzzy search needs an inverted index. Indexing every arbitrary event property by default would explode storage and write amplification and conflict with storage economics.

## Problem

How should the platform provide transactional entity lookup, directory/attribute filtering, historical event exploration and configured full-text search while remaining embedded in the PostgreSQL-only default, tenant-isolated, erasure-aware, rebuildable and economical?

## Requirements / constraints

- **Workload split:** PostgreSQL B-tree (and optional trigram/GIN for justified attribute search) for transactional/entity search; columnar scans over Parquet blocks for historical event/dynamic property filters; configured Tantivy immutable segments for full-text/fuzzy/prefix search.
- **No mandatory search service:** embedded Tantivy segments stored in PostgreSQL `BYTEA` with a manifest; readers validate and cache locally; index is derived and rebuildable from canonical events.
- **No indexing all event properties by default:** only explicitly configured fields/event types are indexed; arbitrary dynamic properties remain available via columnar scans/promoted columns.
- **Tenant isolation and query limits:** per-tenant index scope, query term/memory/time limits, cancellation, freshness signalling, no cross-tenant reads.
- **Integrity and lifecycle:** immutable segments with checksums/manifests; incremental small segments and merge; erasure/retention propagate to segments; stale/corrupt index errors are explicit.
- **Experiment-gated:** `EXP-005` measures index bytes/event, merge/rebuild cost, freshness and search benefit versus columnar scans before defaults are fixed.
- **Preserve product contracts:** existing profile/dashboard search endpoints keep response shapes behind adapters; dashboard unchanged.

## Alternatives

1. **PostgreSQL only (status quo with more indexes).** Simple, transactional and authoritative; B-tree/trigram/GIN handle entity and some text/JSON filters. Weak for ranked lexical/fuzzy/prefix search over large historical event text and can inflate write amplification/JSONB GIN indexes.
2. **Workload split: PostgreSQL entity search + columnar scans + configured embedded Tantivy segments in PostgreSQL (selected).** Uses the right tool per access pattern, stays embedded and rebuildable, and keeps full-text scope explicit.
3. **External Elasticsearch/OpenSearch/Quickwit cluster.** Mature search at scale, but a mandatory stateful service, duplicate index/data, cluster operations, tenant/erasure/backup complexity and sync lag; rejected as default (ADR-023), optional tier only.
4. **Index every event property.** Fast arbitrary filtering in theory, but schema churn, sparse/high-cardinality fields, unbounded index size and write amplification; not default.
5. **Search index as source of truth / consent check.** Convenient for queries but stale, derived and non-transactional; violates correctness/consent invariants.

## Research evidence

- PostgreSQL indexes (B-tree, GIN, partial/expression indexes) and optional `pg_trgm` trigram matching: https://www.postgresql.org/docs/18/indexes.html and https://www.postgresql.org/docs/18/pgtrgm.html.
- Tantivy embedded Rust search library documentation and repository: https://docs.rs/tantivy/latest/tantivy/ and https://github.com/quickwit-oss/tantivy.
- Apache Parquet row-group statistics/column projection used for columnar filtering: https://parquet.apache.org/docs/file-format/.
- Repository evidence: `CURRENT_STATE.md` §6; `TECHNICAL_DEBT.md` TD-13; `PRODUCT_CAPABILITIES.md` F2; `OPEN_QUESTIONS.md` OQ-07/OQ-17.
- Workstream notes: `docs/engineering/research/search-engines.md`, `docs/engineering/research/storage-formats.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/specifications/search-engine.md`.

## Experimental evidence

None executed in this research goal. **`EXP-005` is required** before enabling Tantivy-based event/full-text search by default: measure segment bytes per event/profile, merge/compaction CPU and storage, build lag/freshness, query latency and quality (prefix/fuzzy/relevance) against columnar scans + PostgreSQL alternatives on representative configured fields. Publish fixtures and raw results in `benchmarks/experimental-results.md`. No index-size or speedup numbers are claimed.

## Selected approach

Adopt an explicit **search workload matrix**:

| Workload | Strategy |
| --- | --- |
| Entity lookup by internal ID, email/phone hash, segment/journey ID | PostgreSQL B-tree indexes; authoritative transactional read |
| Profile directory / attribute filtering | PostgreSQL B-tree on promoted/indexed customer attributes; `pg_trgm`/GIN only where justified and available (optional extension with fallback) |
| Full-text, prefix, fuzzy over names/attributes/event type or configured event text | Embedded Tantivy immutable segments built from canonical data; only configured fields/event types indexed |
| Historical event exploration / dynamic property filtering | Columnar Parquet block scans via analytics engine/planner with promoted property columns, row-group/zone-map pruning and projection; no full-text index by default |
| Segmentation predicates | Planner selects SQL/bitmap/columnar/projection (ADR-011); never via Tantivy |
| Consent/suppression/eligibility | Authoritative transactional tables only, never a search index |

- **Tantivy segment pipeline:** a builder consumes canonical events/profile changes through the outbox (ADR-007), builds immutable Tantivy segment files for configured fields, stores bytes in `search.segment_blocks` (`BYTEA`) with checksums/schema version and updates `search.segment_manifest` atomically. Readers fetch/validate the visible segment set from one snapshot, load a local cache (memory or secure temp file for mmap) keyed by segment checksum/version, and query it; freshness reflects the manifest watermark. Incremental updates produce small segments; background merge writes a replacement segment generation and retires old segments without mutating them.
- **Rebuildability and integrity:** every index definition (fields, tokenizers, event types, version) is explicit and versioned. Segments can be rebuilt from canonical log/blocks. Checksum/decode failure fails loudly and falls back to rebuild/columnar scan where the contract allows; no silent empty results.
- **Authorization and erasure:** search returns canonical entity/event IDs; results are re-resolved/authorized against PostgreSQL/current state before display or action. Erasure/retention triggers tombstone/rewrite affected segments (ADR-018) and re-check completion. Segments never hold raw PII beyond the same policy as canonical storage (PII lives in the vault; configured fields follow classification).
- **Tenant isolation and limits:** segment sets are scoped per tenant/deployment (separate manifests/keys); shared multi-tenant mode (ADR-019) includes tenant scope in segment identity and every query. Queries enforce term limits, memory/time budgets, cancellation and per-tenant concurrency/admission; results report index freshness/staleness. Columnar scans use the analytics resource pool.
- **No default all-property indexing:** operators explicitly enable fields/event types; enabling more fields is a measured/configurable decision, not automatic from payload shape.

## Rejected approaches and why

- **Mandatory external search service:** hidden cluster dependency, duplicated data and erasure/backup complexity; optional tier only per ADR-023.
- **Index every event property by default:** unbounded index size/write amplification, sparse fields and schema churn; defeats storage economics.
- **SQL `LIKE`/JSONB scans as the full-text strategy:** no ranked lexical search and expensive dynamic property filtering; remains only for small/transactional cases.
- **Tantivy as authoritative source or eligibility store:** stale/derived; authorization/consent must read authoritative state.
- **Indexing before `EXP-005`:** defaults would be based on assumption, risking unacceptable bytes/event and merge cost (R-16).

## Correctness implications

Transactional entity reads stay authoritative and immediately consistent in PostgreSQL. Search/columnar results are explicitly eventually consistent with freshness metadata; callers must handle stale/unavailable states. Authorization and current-state checks happen after index lookup so stale documents cannot grant access or override consent/erasure. Segment checksums and snapshot manifests prevent partial/corrupt reads. Erasure completeness covers segment bytes, caches and manifests, not only canonical blocks. No query returns zero results to mask an index error (INV-R4).

## Performance implications

PostgreSQL B-tree handles selective entity lookup with predictable latency; optional trigram/GIN indexes add write/space cost and need measurement. Columnar scans exploit projection and row-group pruning for dynamic property filters without an index. Tantivy provides fast lexical/fuzzy/prefix retrieval at the cost of segment build CPU, merge I/O and local cache loading; fetching whole segments from `BYTEA` adds transfer overhead. Query limits/cancellation prevent one tenant's expensive search from exhausting shared memory. Exact trade-offs are measured by `EXP-005` and analytics experiments.

## Storage implications

Search segments duplicate configured fields and postings as derived storage, plus manifest/checksum/cache metadata. Their bytes/event and merge amplification are unknown until `EXP-005`; budget assumes they are a significant fraction of canonical storage only after measurement. Segment generations temporarily double affected bytes during merge/erasure; retention must drop obsolete segments and not retain deleted documents. PostgreSQL `BYTEA`/TOAST interaction applies as with blocks. Not indexing all properties keeps index growth bounded to configured scope.

## Operational implications

Search builders/mergers run as bounded background workers with lag/freshness, segment size, merge and cache metrics. Operators configure indexed fields/event types, monitor rebuilds and quota breaches, and can disable full-text search to fall back to columnar scans/PG search without data loss. Cache invalidation follows manifest/checksum changes. No search cluster is installed or operated by default; optional external search integration must remain non-correctness-critical.

## Migration implications

First improve transactional profile/entity search in PostgreSQL (indexes/adapters) so existing profile/directory flows keep working. Add columnar historical exploration through the analytics/query adapter (ADR-008). Tantivy segments are introduced only after `EXP-005` and only for configured fields; existing SQL search endpoints remain behind compatibility adapters. Build backfill from canonical log/blocks, dual-run query comparisons, then switch per endpoint/flag. Legacy JSONB/LIKE query paths are removed only after parity and rollback gates (ADR-022).

## Risks

- **R-16:** Tantivy index size/rebuild/freshness unacceptable; gate on `EXP-005`, configure limited fields and fallback to columnar scans.
- **R-06:** erasure/retention missing search segments or caches; block-aware rewrite and completeness tests.
- **R-07 / R-14:** shared PostgreSQL I/O and search memory exhaustion; role budgets/admission/query limits.
- **R-11:** response drift in profile/directory search; compatibility adapters and fixtures.
- **R-23 / OQ-17:** `pg_trgm` or other extensions becoming hidden dependencies; default fallback without extensions.

## Reversal strategy

Tantivy search is a derived, rebuildable cache behind a search interface. It can be disabled per tenant/field with fallback to columnar scans or PostgreSQL search; segment tables can be dropped and rebuilt from canonical data. Transactional entity search remains in PostgreSQL regardless. Index definitions are versioned so a new analyzer/field set writes new segments alongside old ones until readers switch. Columnar scan fallback keeps the product usable without embeddings.

## Remaining uncertainty / open questions

- **OQ-07 / `EXP-005`:** which fields/event types warrant indexing, actual bytes/event, merge cost and freshness.
- **OQ-17:** whether `pg_trgm` or other extensions are allowed in supported optional tiers and what the no-extension fallback behaves like.
- Tenant isolation topology in shared multi-tenant mode (ADR-019) and per-tenant search quotas.
- Query language/relevance expectations and whether event-text search is required at all.
- Cache strategy (memory vs temp file) under host memory limits.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §8, §13, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-I2, INV-I3, INV-R1, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-010
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-06, R-07, R-11, R-14, R-16, R-23
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-07, OQ-17
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-009](ADR-009-projection-rollup-framework.md), [ADR-011](ADR-011-segmentation-planner.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/search-engine.md`, `specifications/storage-engine.md`, `specifications/security-model.md`
- Experiment record: `docs/engineering/benchmarks/experimental-results.md` (`EXP-005` pending)

> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-009: Declarative rebuildable projections and rollups

- **Decision ID / Title:** ADR-009 — Declarative rebuildable projections/rollups maintained asynchronously with freshness metadata
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

`analytics.event_volume_hourly` is maintained inside every ingest transaction by three statement-level triggers on `events.events` (insert, delete, update) calling `analytics.apply_event_volume_delta` [V: `docs/specs/02-database-schema.sql:2379-2525`; `CURRENT_STATE.md` §4]. Every write updates the same per-source/hour rollup row, creating lock contention, serialization and extra WAL that couple ingest latency to analytics maintenance [V: `TECHNICAL_DEBT.md` TD-02]. Other derived tables (`analytics.user_daily_features`, `analytics.segment_counts_daily`) are worker-maintained without a common definition, freshness or rebuild contract [V: `CURRENT_STATE.md` §4; `PRODUCT_CAPABILITIES.md` F1, F13].

Future analytics scans Parquet blocks and needs reusable aggregates for dashboards, funnels, segmentation helpers and storage lifecycle. Derived data must be cheap to rebuild from canonical events (ADR-002), must handle late events, and must never become an authoritative source for consent, eligibility or correctness-critical decisions.

## Problem

How should derived aggregates and read models be defined, computed, refreshed, invalidated, rebuilt, retained and erased in a uniform way while removing trigger maintenance from the ingest path and exposing freshness honestly to the dashboard and APIs?

## Requirements / constraints

- **Declarative definitions:** group keys, time buckets, measures, source event types/filters, refresh/rebuild policy and retention are data, versioned in migrations, not hand-written triggers.
- **Asynchronous maintenance:** updated by workers via outbox/tasks (ADR-007); ingest commits do not update analytics rollup rows or acquire their locks.
- **Freshness and watermarks:** each projection exposes a safe high-water mark, last update, lag/staleness and availability; readers fail loudly or show stale state, never substitute zero for an error (INV-R4).
- **Late-event upsert:** events arriving for an already processed bucket update the affected bucket idempotently, not by full-table rebuild by default.
- **Rebuildable:** any projection can be rebuilt from canonical log/blocks; definitions carry version/epoch so rebuilds are reproducible.
- **Retention and erasure:** projection rows expire with their policy; subject erasure removes/rewrites affected rows and records evidence across derived state.
- **Never used for consent/eligibility:** consent, suppression, send eligibility, billing/limit decisions and correctness-critical totals read authoritative transactional tables, not eventual projections.
- **Replace `analytics.event_volume_hourly`** behind a compatibility read adapter without changing dashboard contracts; preserve availability/error states.

## Alternatives

1. **Trigger-maintained rollups (current).** Always current in the writing transaction, but couples ingest to a hot aggregate row, amplifies WAL and serializes writes on popular buckets; delete/update triggers increase complexity. Not acceptable as the analytics default at scale.
2. **PostgreSQL materialized views with `REFRESH MATERIALIZED VIEW`.** Declarative SQL and easy full refresh, but refresh is coarse, blocks/locks or duplicates storage, has no incremental late-event upsert/freshness watermark contract, and scanning JSONB/table history may be expensive.
3. **Ad hoc worker queries per dashboard endpoint.** Flexible but duplicates definitions, offers no common freshness/rebuild/erasure semantics and makes parity/optimization hard.
4. **Declarative projection framework maintained asynchronously (selected).** Definition registry plus materialized targets, worker processing of dirty buckets, watermarks, rebuild jobs and lifecycle hooks.
5. **External OLAP materialized views.** Strong analytics scale, but adds a mandatory service/duplicate storage and erasure path; optional later (ADR-023).
6. **Compute everything on demand with no materialization.** Always fresh and simple, but repeated heavy scans hurt dashboard latency and resource budgets; keep as fallback for uncached/small workloads.

## Research evidence

- PostgreSQL materialized view refresh semantics and limitations: https://www.postgresql.org/docs/18/sql-refresh-materialized-view.html; trigger functions: https://www.postgresql.org/docs/18/trigger-definition.html.
- PostgreSQL MVCC/upsert semantics (`INSERT ... ON CONFLICT`) for idempotent bucket updates: https://www.postgresql.org/docs/18/sql-insert.html.
- Incremental/eventually consistent view maintenance and lambda-style rebuild concepts summarized in `docs/engineering/research/analytics-engines.md`, `docs/engineering/research/storage-economics.md`, `docs/engineering/specifications/analytics-engine.md`, `specifications/consistency-model.md`.
- Repository evidence: `docs/specs/02-database-schema.sql` (`analytics.event_volume_hourly`, triggers); `TECHNICAL_DEBT.md` TD-02, TD-14; `SYSTEM_INVARIANTS.md` INV-C4, INV-R4; `PRODUCT_CAPABILITIES.md` F1/F13.

## Experimental evidence

None executed in this research goal. Trigger vs asynchronous projection write amplification, freshness lag and storage overhead have not been measured; they must be evaluated with load/capacity benchmarks and the storage-cost model (`benchmarks/experimental-results.md`, `benchmarks/storage-cost-model.md`). No performance or storage savings are asserted here.

## Selected approach

Adopt a **projection framework** composed of definitions, materialized targets, incremental maintenance jobs and lifecycle integration:

- **Definitions:** versioned records describing projection ID, source event types/filters, group keys (for example tenant, event type, source, bucket/day), time bucket granularity, measures (counts, sums, distinct approximations where explicitly allowed), freshness target, processing strategy, rebuild strategy, retention and erasure class. Definitions are declared in migrations/task registrations, not runtime arbitrary SQL; operators activate/disable by flag.
- **Materialized targets:** PostgreSQL tables/partitions or summary rows keyed by bucket + group keys. Updates use idempotent upserts from computed deltas with a source watermark/event identity to avoid double counting on retries. Distinct/cardinality measures use explicitly lossy/approximate algorithms only when the contract says so; exact counts remain exact within their documented source coverage.
- **Asynchronous maintenance:** ingestion writes outbox/dirty-window signals in the same transaction (ADR-007); projection workers claim work, read affected log rows/blocks through the analytics or SQL path, compute deltas, upsert targets and advance the projection watermark in the same transaction as the update. Buckets become visible only after commit.
- **Late events and corrections:** backdated events mark their target buckets/windows dirty. The worker recomputes/applies deltas for those buckets idempotently and updates freshness; no global rebuild is required for ordinary lateness. Compaction/re-seal generations do not double-apply because processing is keyed by canonical event IDs/windows and recorded watermarks/epochs.
- **Freshness and watermarks:** every projection exposes last committed source position/window, updated_at, lag/staleness relative to policy and an explicit `fresh/stale/rebuilding/unavailable` state. APIs/dashboard can label or refuse stale data according to contract; query errors propagate (INV-R4). Watermark safety uses the ADR-007 ordered-stream protocol, never a bare sequence cursor.
- **Rebuild and epoch:** definitions have a version/epoch. Rebuild writes into a new target version/partition set from canonical sources, verifies counts/checksums, then atomically switches the visible definition pointer; old targets are retired. Concurrent late events during rebuild are captured by a tail window/dirty bucket replay before switch.
- **Lifecycle:** retention deletes expired projection partitions/rows with their policy; subject erasure identifies affected projection keys, removes/masks rows or recomputes affected buckets excluding the subject, and records completion evidence. Searches/segment bitmap helpers derived from projections follow the same rules.
- **`event_volume_hourly` migration:** reimplement it as a projection definition with explicit freshness, then serve the existing dashboard endpoints through a compatibility read adapter. Remove the statement-level triggers only after dual-run parity and cutover.
- **Guardrail:** projections are not read by consent/suppression checks, send eligibility, authorization or correctness-critical limit/billing decisions; those use authoritative tables in the same transaction/current lookup.

## Rejected approaches and why

- **Trigger-only rollups:** write amplification, hot-row contention and ingest coupling; acceptable only as a temporary migration compatibility artifact until replaced.
- **Full-refresh materialized views as the general framework:** lacks incremental late-event handling, safe watermarks, selective rebuild and erasure granularity; expensive on historical blocks.
- **Per-dashboard ad hoc queries:** no consistent freshness/rebuild/lifecycle semantics; hard to test or optimize.
- **External OLAP as mandatory:** hidden dependency and duplicate state/erasure; not needed before embedded measurements.
- **Using projections for eligibility/consent:** stale eventual data would violate INV-C4 and product trust; explicitly prohibited.

## Correctness implications

Projection updates and watermarks commit atomically with idempotent keys, so crash/retry cannot double-count. Late events update the correct bucket; rebuilds switch atomically after verification and replay the tail. Freshness is explicit, so stale data is never presented as current and errors are not masked as zero. Exact vs approximate measures are labelled. Erasure must reach every derived projection and verify completeness. Consent/eligibility decisions remain on authoritative sources, satisfying INV-C4.

## Performance implications

Removing rollup triggers from ingest reduces per-transaction lock contention/WAL on hot buckets, at the cost of asynchronous lag and worker read/compute work. Bucket/group upserts can still contend when many events share a bucket; batching deltas per transaction and partitioning reduce pressure. Projection queries become cheap reads; queries not covered by projections fall back to on-demand scans with resource limits. Freshness targets depend on worker capacity and admission (OQ-03); no sub-second promise is made before measurement.

## Storage implications

Projections duplicate derived data and indexes, plus definition metadata, watermarks and dirty-bucket queues. Their size is budgeted in the storage-cost model and bounded by retention (OQ-02). Rebuilds temporarily double affected target storage; headroom accounting is required. Removing triggers does not remove the need to store rollup rows; it changes who writes them and when. Erasure/retention must reclaim projection storage and avoid retaining subject-linked dimensions past policy.

## Operational implications

Operators monitor per-projection lag, watermark movement, failures, rebuild progress and stale/unavailable states on dashboards. Projection workers run in bounded role processes with per-tenant fairness (ADR-014). Rebuilds are explicit jobs with progress, cancellation and verification. Alerts fire on stuck watermarks/long transactions that block ordered progress. A failed projection never blocks ingest acknowledgement; impacts are confined to read freshness and are displayed honestly.

## Migration implications

Introduce definitions and workers alongside existing tables/triggers. Run the old `event_volume_hourly` and new projection in shadow, compare counts per bucket with documented tolerances, then switch dashboard/API reads through the compatibility adapter. Backfill projections from canonical log/blocks; handle the switch cutover tail idempotently. Remove triggers and old table only after parity, rollback exercise and no readers remain. Other derived tables (`user_daily_features`, segment helpers) move incrementally; legacy implementations remain behind adapters until retired (ADR-022).

## Risks

- **R-03:** extra async write amplification and rebuild load; batching, retention and budgets.
- **R-06:** erasure may miss projection rows or rebuilt targets; completeness property tests and registration of every derived target.
- **R-10 / R-11:** migration/read parity or dashboard drift; shadow comparison and contract fixtures.
- **R-12:** segmentation helpers using projections must respect freshness and parity oracle.
- **R-14:** worker backlog/query exhaustion; admission, timeouts and cancellation.
- **OQ-02 / OQ-20:** retention defaults and historical rollup rebuild expectations.

## Reversal strategy

Projections are derived and rebuildable, so a defective definition or worker can be disabled per projection while reads fall back to on-demand queries or legacy tables. The old trigger/table path is retained until cutover gates pass and can be restored temporarily as a rollback (with its known contention caveat). Rebuilds write new versions/partitions and switch pointers, leaving old targets intact until retirement. No canonical event data depends on projection state.

## Remaining uncertainty / open questions

- **OQ-02:** retention for projections and source-derived helpers.
- **OQ-03:** freshness targets/lag budgets per workload.
- **OQ-20:** whether historical `event_volume_hourly` must be preserved as-is or rebuilt from raw events.
- Exact definition schema/DSL, approximate measure policy and rebuild ordering/tail replay details.
- Whether projection workers share the analytics role or get a dedicated process in larger deployments.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §9, §14, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C2, INV-C4, INV-D3, INV-I3, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-009
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-03, R-06, R-10, R-11, R-12, R-14
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-02, OQ-03, OQ-20
- Related ADRs: [ADR-007](ADR-007-durable-consumption.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-011](ADR-011-segmentation-planner.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/analytics-engine.md`, `specifications/compaction.md`, `specifications/retention.md`, `specifications/customer-erasure.md`
- Repository evidence: `docs/specs/02-database-schema.sql` (`analytics.event_volume_hourly` triggers); `docs/archive/engineering-research/plans/2026-12-30-single-postgres-engagement.md`

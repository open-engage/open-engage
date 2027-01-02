> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-011: Segmentation rule AST with predicate planner and fenced incremental evaluation

- **Decision ID / Title:** ADR-011 — Preserve the segmentation rule AST; planner selects PostgreSQL, Roaring bitmap, columnar scan or projection per predicate
- **Status:** Owner-approved 2026-12-31 (implementation contract); bitmap index remains gated by `EXP-006`
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

Segmentation already has a rich rule contract — nested AND/OR/NOT, attribute predicates, event counts, property filters, rolling windows and exact/at-least count modes — stored as JSONB up to 1 MB in `segments.segment_defs` with versioned definitions, materialized membership, a lease-based `segments.segment_dirty_users` queue, sweeps, reconcile runs, user epochs, identity-move provenance and snapshots [V: `CURRENT_STATE.md` §4; `PRODUCT_CAPABILITIES.md` F3–F4]. The evaluator loads candidates/events from PostgreSQL; there is no predicate planner or bitmap index [V: `TECHNICAL_DEBT.md` TD-12]. Preview is a bounded 500-profile sample whose count can differ from full membership [V: `PRODUCT_CAPABILITIES.md` §4; `TECHNICAL_DEBT.md` TD-15]. Historical review notes describe rolling-window expiry sweeps progressing roughly one tick per 50 profiles, so sub-second freshness cannot be promised on large workspaces [V/H: `PRODUCT_CAPABILITIES.md` §4; archived research].

The dashboard rule builder and stored definitions depend on the AST/JSON contract; changing it would be a product break. Yet a single evaluation strategy will not fit small hot candidate sets, large historical behavioral predicates, repeated set intersections and pre-aggregated counts.

## Problem

How can segmentation preserve exact rule semantics and the existing rule AST while choosing efficient physical execution strategies per predicate, handling incremental dirty-user updates, late events, merges and window expiry, and proving differential parity with the legacy evaluator before cutover?

## Requirements / constraints

- **Preserve rule AST/JSON contract** and UI rule builder; version the AST and translation layer if extended.
- **Planner strategies:** compile to a logical plan; choose PostgreSQL SQL/indexes, Roaring bitmap index, columnar DataFusion scan, or projections per predicate/candidate set, with cost/feature-flag selection rather than hard-coded chains.
- **Incremental path:** ingestion marks dirty users transactionally (bounded outbox/dirty markers); workers evaluate dirty users; time-only window expiry is handled by a rotating sweep or indexed due-time scheduler; full reconcile is fenced by rule version/epoch and lease token.
- **Late events and identity:** late events re-evaluate affected windows/users; merges/unmerges move membership with provenance; unmerge restores prior identity where supported.
- **Differential parity:** an oracle corpus drives legacy and planned evaluators over identical events/definitions (all node types, rolling windows, late events, merges, property filters, count modes); cutover only after agreement or explicitly documented semantics.
- **Correctness guardrails:** preview remains bounded and side-effect-free with documented sampling; snapshots/static lists preserve provenance/erasure; projections are never used for consent/eligibility; stale workers cannot commit.
- **Bitmap experiment gate:** `EXP-006` measures memory/update cost and query benefit; bitmaps are optional per workload/tenant, not a default prerequisite.
- **Resource limits:** per-rule evaluation time/memory/cancellation and per-tenant fairness (ADR-014); errors surface, not empty memberships.

## Alternatives

1. **Legacy PostgreSQL evaluator only (status quo).** Already parity-tested and simple for small sets, but loads candidates/events from rows, lacks columnar/bitmap acceleration and makes rolling-window sweeps coarse; large historical rules are expensive.
2. **Single global strategy (all SQL, all DataFusion, or all bitmaps).** Easier to build, but each fails a workload: SQL on huge history, DataFusion on tiny hot updates, bitmaps on sparse/small tenants.
3. **Predicate planner with per-workload physical strategies + incremental fenced evaluation (selected).** Preserves semantics while matching strategy to set size, historical depth and predicate shape; adds planner/testing complexity contained behind traits.
4. **External audience/segmentation service.** Strong at scale but adds mandatory service/duplicate data and erasure/tenant complexity; rejected as default.
5. **Replace the rule AST with a new query language.** Could simplify planning but breaks the dashboard rule builder, stored segments and customer expectations; rejected.

## Research evidence

- PostgreSQL SQL/index planning and index types: https://www.postgresql.org/docs/18/indexes.html; `EXPLAIN`/planner statistics: https://www.postgresql.org/docs/18/using-explain.html.
- Roaring bitmap compressed bitmap data structure and operations: https://roaringbitmap.org/.
- Apache DataFusion SQL/execution for large columnar scans: https://datafusion.apache.org/user-guide/; Parquet pruning: https://parquet.apache.org/docs/file-format/.
- Repository evidence: `CURRENT_STATE.md` §4, §6; `TECHNICAL_DEBT.md` TD-12, TD-15; `PRODUCT_CAPABILITIES.md` F3–F4; `SYSTEM_INVARIANTS.md` INV-I1, INV-I2, INV-R2, INV-R4.
- Workstream notes: `docs/engineering/research/segmentation.md`, `docs/engineering/research/analytics-engines.md`, `docs/engineering/specifications/segmentation-engine.md`, `specifications/consistency-model.md`; archived `docs/archive/engineering-research/audit/RESEARCH-SEGMENTS.md`.

## Experimental evidence

None executed in this research goal. **`EXP-006` is required** for Roaring bitmap memory/update cost and query speed versus SQL/columnar on sparse and dense tenants. `EXP-001` also applies if DataFusion is used for columnar segmentation scans. The differential parity oracle corpus is a correctness test, not a benchmark; results must be recorded before cutover.

## Selected approach

Adopt a **planner-based evaluator** behind the existing rule contract:

- **Rule contract:** keep the stored AST/JSON and dashboard builder. Parse into versioned domain types; unknown/newer AST versions fail explicitly. A rule revision pins a version and epoch; membership rows record the evaluated rule version.
- **Logical plan:** compile AST into candidate-set operations (attribute filters, event-count/property predicates over rolling/fixed windows, sequence/behavioral predicates if present, AND/OR/NOT, exact vs at-least counts), preserving semantics such as timezone/window boundaries, merge handling and late-event inclusion.
- **Physical strategy selection per predicate/candidate set:**
  - **PostgreSQL SQL/indexes:** small/hot candidate sets, attribute predicates, bounded recent log windows and relational joins; uses existing/added B-tree/expression indexes and bounded queries.
  - **DataFusion columnar scan:** large historical/high-volume behavioral predicates and property filters over sealed Parquet blocks with projection/row-group pruning; joins with candidate sets from PostgreSQL where needed.
  - **Roaring bitmap index (experiment-gated):** repeated predicates and set intersections over stable customer IDs, per tenant/predicate buckets, built incrementally/periodically and versioned; chosen only when `EXP-006` and planner cost rules show a measured win for that workload/tenant. Bitmap updates merge deltas from dirty users rather than rewriting history.
  - **Projections/rollups:** pre-aggregated counters/features where definitions exist; planner marks the freshness/watermark and may fall back to raw scans if stale beyond policy. Never used for consent/eligibility or authoritative totals.
- **Incremental evaluation:** ingestion writes dirty-user markers (with bounded coalescing per user/rule family) in the same transaction as accepted events via outbox/dirty rows. Workers claim dirty work with leases/fencing, compute affected rule predicates, and upsert membership + run evidence in one transaction guarded by rule version/epoch and fencing token. Late events simply mark their users/windows dirty.
- **Time and reconcile:** time-only changes (rolling window expiry, scheduled transitions) are handled by a rotating sweep cursor with bounded pages, or by an indexed due-time scheduler if workload modelling shows the sweep is too coarse. Full reconciles are lease-fenced background jobs; a stale worker whose epoch/token changed cannot write memberships. Reconciles repair drift and are idempotent.
- **Identity and snapshots:** identity merge/unmerge updates memberships with `segment_identity_moves` provenance; static lists/snapshots preserve original identity mapping and erasure semantics. Preview stays a bounded side-effect-free sample with documented confidence/limitations; counts expose whether they are exact or preview/sample-derived.
- **Parity harness:** run legacy and planned evaluators against a frozen corpus covering every rule node, window boundary, late event, duplicate, merge/unmerge, property type/null and count mode. Use shadow comparisons in non-production environments; cutover per flag/tenant only after parity and fencing/late-event tests pass. Differences are defects or explicitly versioned semantic changes, never silently tolerated.

## Rejected approaches and why

- **Single global execution strategy:** cannot serve tiny hot sets, huge historical scans and repeated intersections economically; planner is the point.
- **Bitmap-first indexing:** memory/update cost can outweigh benefits for sparse/small tenants (`EXP-006`, R-17); bitmaps only where measured.
- **Legacy evaluator forever:** retains load-everything-from-PostgreSQL cost and sweep limitations; kept only as parity oracle/compatibility fallback until removal gates.
- **New rule language / UI rewrite:** violates preserve-product constraint and breaks stored segments/customers.
- **Using stale projections for eligibility/consent:** correctness violation; all decisions use authoritative sources.
- **Unfenced reconcile or preview side effects:** stale workers could overwrite newer memberships; preview must not create state.

## Correctness implications

Exact parity with legacy semantics is the acceptance bar, including rolling-window cutoffs, event ordering, duplicate effects, late events, identity merges/unmerges, null/property typing and exact vs at-least counts. Dirty marking occurs in the same transaction as acceptance so no event misses re-evaluation. Fencing tokens and rule epochs prevent stale workers/reconciles from committing outdated memberships (INV-R2). Reconciles are idempotent and auditable. Preview remains bounded and explicitly not exact; materialized counts state their basis. Errors fail loudly and do not produce empty membership lists (INV-R4).

## Performance implications

The planner avoids loading full candidate sets when SQL can filter selectively, and avoids Postgres row scans when columnar pruning or bitmaps are cheaper. Dirty-user incremental evaluation bounds work per event; full reconciles/sweeps are background, paged and rate-limited. Bitmaps can speed intersections but add memory and update merge cost; projections trade freshness for read speed. Rule evaluation uses admission/timeouts/cancellation so one huge rule cannot starve ingest or delivery (ADR-014). Freshness depends on worker throughput and window-sweep design; no arbitrary sub-second guarantee is made (OQ-03).

## Storage implications

Membership tables, dirty-user queues, run/epoch metadata, identity-move provenance, snapshots and optional bitmap buckets/projections all consume storage and are accounted in the cost model. Bitmap indexes are derived and rebuildable; invalidating them is safe. Coalescing dirty markers reduces queue churn; retention/erasure must delete or mask memberships, dirty entries, bitmap bits and projection rows for erased subjects, and snapshots follow policy. Multiple rule versions/epochs may temporarily duplicate membership state during rebuild/cutover; headroom is budgeted.

## Operational implications

Operators see per-rule evaluation latency/failure, dirty backlog, sweep progress, reconcile drift, version/epoch conflicts and stale-worker fencing counts. Plan/explain output can show which physical strategy each predicate chose for troubleshooting. Feature flags can disable bitmaps or columnar planning per tenant/workload. Rebuild/reconcile jobs are bounded and cancellable; stuck dirty queues or failed sweeps surface on dashboards/alerts. Rule/planner version changes follow compatibility/rollback procedures.

## Migration implications

Keep the legacy evaluator and tables as the oracle. Introduce a `RuleEvaluator` trait with legacy and planned implementations, add logical planner/physical executors behind it, and run differential tests plus shadow comparisons without side effects. Backfill membership for existing segments with count/checksum comparison; preserve snapshots/static lists and identity-move tables. Roll out per workspace/feature flag; ingest dirty markers through an adapter/bridge so both paths can be compared until cutover. Legacy removal requires parity, shadow agreement, rollback exercised and no legacy writers/in-flight work (ADR-022).

## Risks

- **R-12:** semantic divergence from legacy evaluator; oracle corpus, shadow comparisons, versioned AST and staged rollout.
- **R-17:** bitmap memory/update cost outweighs benefit; `EXP-006`, planner cost rules, disable per workload.
- **R-06:** erasure of memberships/bitmaps/snapshots; lifecycle integration and completeness tests.
- **R-14:** expensive/huge rules exhaust resources; limits, cancellation and fairness.
- **R-10:** migration drift/lost dirty work; bridge and parity gates.
- **R-07:** single-PostgreSQL/worker backlog; capacity/admission.

## Reversal strategy

Planner strategies are isolated behind traits and flags: disable bitmaps first (fall back to SQL/columnar), disable columnar planning (fall back to SQL), then fall back to the legacy evaluator while it remains. Memberships are derived from canonical events and can be rebuilt; snapshots/static lists remain separate provenance records. Rule AST and stored definitions are unchanged, so no customer data migration is needed to roll back the evaluator. Rule epochs let the system discard stale planner outputs safely.

## Remaining uncertainty / open questions

- **OQ-08 / `EXP-006`:** whether/where bitmap indexes pay off; exact bitmap key encoding and update policy.
- **OQ-03:** acceptable freshness/latency targets and scan size thresholds for strategy selection.
- Exact cost model/statistics source for planner choices (histograms/promoted stats/tenant tier).
- Time-window sweep versus due-time scheduler threshold.
- Sequence/behavioral predicate semantics and parity corpus completeness.
- Multi-tenant isolation of bitmaps/membership under ADR-019.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §10, §11, §13
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-I1, INV-I2, INV-R2, INV-R4, INV-C4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-011
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-06, R-07, R-10, R-12, R-14, R-17
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-03, OQ-08
- Related ADRs: [ADR-007](ADR-007-durable-consumption.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-009](ADR-009-projection-rollup-framework.md), [ADR-014](ADR-014-resource-management-roles.md)
- Specifications: `docs/engineering/specifications/segmentation-engine.md`, `specifications/analytics-engine.md`, `specifications/consistency-model.md`
- Repository evidence: `docs/specs/02-database-schema.sql` (`segments.*`); `docs/archive/engineering-research/audit/RESEARCH-SEGMENTS.md`
- Experiment record: `docs/engineering/benchmarks/experimental-results.md` (`EXP-006` pending)

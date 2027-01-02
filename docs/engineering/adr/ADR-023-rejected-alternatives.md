> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-023: Rejected alternatives as mandatory architecture

- **Decision ID / Title:** ADR-023 — Alternatives rejected as mandatory dependencies/defaults, with explicit reasons and reconsideration conditions
- **Status:** Rejected (as mandatory architecture; register entry)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The blueprint commits to PostgreSQL 18 as the only mandatory infrastructure dependency, one cluster by default, embedded Rust libraries for columnar analytics, search and durable execution, and optional deployment tiers that never change the mandatory dependency set [V: `ADR-001`, `CURRENT_STATE.md` §2]. The existing product is a modular monolith deployed with a single Rust binary and one PostgreSQL database; it has no broker, cache, search cluster, object store or workflow service [V: `apps/openengage/src/config/runtime.rs`, `CURRENT_STATE.md` §2].

During architecture research, widely used infrastructure products were evaluated as possible primary components. Some solve real problems at large scale, but adopting them as mandatory components would introduce extra stateful systems, duplicate sources of truth, weaken transactional invariants, or make the default install heavier than the product requires. This ADR records those rejections so they are not re-litigated informally, and defines the conditions under which a rejection may be revisited [V: `TECHNOLOGY_DECISIONS.md` ADR-023].

## Problem

Which alternatives are rejected as mandatory dependencies or default designs, why are they rejected, and what evidence or product change would justify reconsidering each one without breaking the PostgreSQL-only default, correctness guarantees and existing product contracts?

## Requirements / constraints

- **Mandatory dependency set stays unchanged:** default deployment requires only PostgreSQL 18 and the Rust application; no rejected system may be required for startup, correctness, recovery or erasure.
- **Rejections are not blanket bans on evaluation:** any rejected technology may be evaluated or offered as an *optional* advanced tier or external integration only if the mandatory dependency set and correctness model remain unchanged.
- **Reasons must be concrete:** each rejection cites a specific cost, invariant or missing requirement, not preference.
- **Reconsideration conditions must be measurable:** a future proposal needs evidence (for example a failed experiment gate, a measured capacity envelope, or a product-scope decision) rather than popularity.
- **No fabricated evidence:** no comparative benchmark or cost claim is asserted beyond repository evidence and the planned experiments (`EXP-001`..`EXP-008`).
- **Preserve product and wire contracts:** rejected alternatives cannot be used as a reason to change the dashboard, rule semantics, consent/erasure behavior or ingestion wire protocol.
- **No global exactly-once claim:** rejection of exactly-once is a correctness statement, not a performance shortcut.

## Alternatives

| # | Alternative rejected as mandatory/default | Reason | Reconsider when |
| --- | --- | --- | --- |
| 1 | Kafka or Redpanda event log / bus | Duplicates the durable event log in PostgreSQL, adds a second stateful system to operate/back up/restore/secure, and creates dual-write/consistency gaps between the log and PostgreSQL state (dedupe, outbox, leases, manifests) [V: `ADR-001`, `ADR-007`]. Virtual shards plus PostgreSQL outbox/lease primitives cover the modelled scaling path (ADR-015). | `EXP-007`/capacity evidence shows the PostgreSQL single-cluster envelope cannot meet the committed throughput/latency tier even with role separation, admission and sharding, and an optional streaming tier can be added without weakening PostgreSQL transactionality or the default install. |
| 2 | Redis, RabbitMQ or NATS cache / queue / coordination | PostgreSQL already provides durable queues via outbox rows, `FOR UPDATE SKIP LOCKED` claims, leases/fencing and checkpoints; `LISTEN/NOTIFY` is wake-up only, never durable state [V: `ADR-007`]. A mandatory cache/broker adds a failure domain, eviction semantics and dual-source state; correctness cannot depend on ephemeral data. | A measured hotspot (for example notification fan-out) cannot be solved with PostgreSQL primitives and an optional accelerator can be added behind an interface with loss-safe fallback to PostgreSQL. |
| 3 | Elasticsearch, OpenSearch or Quickwit search service | A separate search cluster duplicates canonical events, complicates erasure/consent propagation [V: `ADR-018`, `SYSTEM_INVARIANTS.md` INV-I3], and is not needed for the workload split. Transactional/entity search stays in PostgreSQL; analytical event search uses columnar scans and optional configured Tantivy segments stored in PostgreSQL [V: `ADR-010`]. Indexing all properties by default is also rejected. | `EXP-005` plus capacity modelling shows PostgreSQL-hosted/Tantivy search cannot meet measured search freshness, latency or storage tiers, and an optional search service can be kept rebuildable and erasure/consent-aware without becoming mandatory. |
| 4 | ClickHouse as primary analytics store | Adopts a second primary database for event history/analytics, discarding or duplicating existing PostgreSQL transactional invariants (ingest, identity, consent, audit) and adding cross-store backup/restore/erasure complexity [V: `ADR-001`, `CURRENT_STATE.md` §4]. Embedded DataFusion over PostgreSQL-stored Parquet blocks is the provisional analytical engine, pending `EXP-001` [V: `ADR-008`]. | `EXP-001`/`EXP-004` and the capacity model show that PostgreSQL + embedded engine cannot meet measured analytical workload tiers and a separate analytical store can be fed from canonical history without weakening the default deployment. |
| 5 | MongoDB, Cassandra or ScyllaDB primary event store | Replacing PostgreSQL as primary discards the current relational model and transactional coupling of events, dedupe, identities, consents, suppressions, vault/key-destruction, audit and migrations [V: `CURRENT_STATE.md` §4; `SYSTEM_INVARIANTS.md` INV-D1, INV-I2, INV-I3, INV-I4]. Row-per-event-only JSONB at scale is also rejected as the end-state because historical growth (about 1,124 bytes/event versus a 512-byte payload `[H]`) requires reproduction and long-retention economics need columnar blocks (`EXP-002`, `EXP-004`) [V/H: `TECHNOLOGY_DECISIONS.md`; `RISK_REGISTER.md` R-01]. | A documented product requirement cannot be expressed with PostgreSQL transactions and canonical blocks, and a migration/coexistence design preserves all existing invariants and product contracts. |
| 6 | Temporal Server (or another mandatory workflow service) | A separate Temporal cluster is another stateful mandatory dependency. Journeys use PostgreSQL durable tasks, leases and fencing; no external workflow service is required. The separate generic WF-001 runtime was a pre-release prototype and was removed because it had no product API or application caller [V: `ADR-007`, current Journey execution specification]. | A documented product requirement cannot be met safely by the PostgreSQL-backed Journey runtime, and an optional adapter can be added without creating a second mandatory service or weakening current durability guarantees. |
| 7 | Mandatory object storage for blocks or exports | Mandatory object storage violates the one-dependency default, splits backup/restore and PITR across two systems, and complicates erasure and key-destruction guarantees (`EXP-008`). Blocks fit in PostgreSQL `BYTEA` with manifests for the target envelope; object storage is only an optional cold tier if `OQ-10` is approved [V: `ADR-003`, `ADR-018`]. | Measured block volume/TOAST/backup/restore cost (`EXP-002`, `EXP-003`, `EXP-008`) exceeds the modelled single-cluster envelope and an optional cold-storage tier can be added behind the store trait without changing mandatory dependencies or erasure/restore correctness. |
| 8 | Microservices as the default application architecture | The product is a modular monolith with shared transactions and in-process embedded engines; splitting into services would turn local transactions into distributed consistency problems and add deployment/operational overhead [V: `ADR-016`, `CURRENT_STATE.md` §1]. Role-selectable processes (`api`, `worker`, `compaction`, `analytics`) provide operational isolation without distributed transactions [V: `ADR-014`]. | A measured team/deployment boundary requires independent release/scaling of a component and the split preserves transaction boundaries through explicit outbox/contracts rather than dual writes. |
| 9 | Global exactly-once delivery/ingestion | External providers, webhooks and callbacks do not participate in a distributed transaction with PostgreSQL; claiming exactly-once would be false. The design instead guarantees bounded dedupe/idempotency on ingestion and at-least-once side-effect execution with idempotency keys, receipts and manual disposition for ambiguous outcomes [V: `ADR-006`, `ADR-013`, `SYSTEM_INVARIANTS.md` INV-C2]. External side effects remain at-least-once across crash/failover boundaries. | Every external participant provides a transactional protocol that can be composed with the canonical transaction (not expected for generic webhooks/providers); even then, only scoped per-integration guarantees would be claimed, not global exactly-once. |
| 10 | Trigger-only rollups (status quo `analytics.event_volume_hourly`) | Trigger-maintained rollups couple ingestion latency to derived work, make rebuilds/backfills and late-event corrections hard, and cannot carry freshness/retention/erasure semantics cleanly [V: `TECHNICAL_DEBT.md` TD-04; `ADR-009`]. Declarative rebuildable projections maintained asynchronously with watermarks/freshness and explicit rebuild/erasure paths replace them. | A tiny, fixed, correctness-critical aggregate is needed inside a transaction and cannot be expressed as a projection; it must still be rebuildable and documented, never the general rollup mechanism. |
| 11 | Indexing every event property by default | Unbounded property indexes multiply write amplification, storage cost, PII/erasure exposure and schema-drift failures; most properties are sparse and unqueried. The architecture keeps canonical properties recoverable, promotes only configured columns/statistics and uses query-driven search/backfill (`EXP-004`, `EXP-005`) [V: `ADR-004`, `ADR-010`]. | Measured query workloads show a specific property set needs indexed access, and the index is opt-in/configured, budgeted, rebuildable and covered by retention/erasure tests. |
| 12 | Row-per-event-only storage at scale (no blocks/hybrid log) | JSONB heap rows and B-trees have poor long-retention economics and scan costs, and cannot provide the column pruning/statistics of Parquet blocks; the historical ~1,124 B/event figure is a hypothesis to reproduce, not a measured guarantee [H]. The hybrid partitioned row log + immutable Parquet blocks + manifest preserves hot durable intake while moving sealed history to columnar storage (`EXP-002`, `EXP-003`, `EXP-004`) [V: `ADR-003`, `ADR-004`]. | `EXP-002`/`EXP-004` show blocks provide no material storage/query advantage for the real workload distribution; even then, the hybrid design is evaluated on measured evidence rather than assumed. |

**Not rejected: DuckDB.** DuckDB is **not** rejected by this ADR. It is the main comparator to the provisional DataFusion recommendation and is evaluated head-to-head in `EXP-001`; the analytical engine choice remains **Experiment required** in ADR-008 [V: `TECHNOLOGY_DECISIONS.md` ADR-008]. If DuckDB wins the experiment/gates, a new or amended ADR would make that change; it is not a rejected mandatory component today.

## Research evidence

- PostgreSQL documentation for `FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY`, transactions and partitioning (the primitives replacing mandatory brokers/queues): https://www.postgresql.org/docs/18/sql-select.html, https://www.postgresql.org/docs/18/sql-notify.html, https://www.postgresql.org/docs/18/transaction-iso.html, https://www.postgresql.org/docs/18/ddl-partitioning.html.
- Apache Parquet format and Zstandard RFC 8878 (columnar block alternative to row-only storage): https://parquet.apache.org/docs/file-format/, https://www.rfc-editor.org/rfc/rfc8878.
- Blueprint workstream notes: `docs/engineering/research/analytics-engines.md`, `docs/engineering/research/search-engines.md`, `docs/engineering/research/durable-execution.md`, `docs/engineering/research/distributed-systems.md`, `docs/engineering/research/storage-formats.md`, `docs/engineering/research/sources.yaml`.
- Repository evidence: `CURRENT_STATE.md` §1–§6; `TECHNICAL_DEBT.md` TD-01, TD-04, TD-11, TD-17; `SYSTEM_INVARIANTS.md` INV-C2, INV-D1, INV-I2, INV-I3, INV-I4; `RISK_REGISTER.md` R-01, R-02, R-07, R-10, R-14, R-23, R-24.
- Decision register: `TECHNOLOGY_DECISIONS.md` ADR-001..ADR-023; `ARCHITECTURE.md`; `FEATURE_PARITY_MATRIX.md`.

## Experimental evidence

None executed in this research goal. The rejections rely on repository constraints and documented architectural reasoning, not new measurements. The reconsideration conditions are tied to `EXP-001` (analytics engine), `EXP-002`/`EXP-003`/`EXP-004` (block storage/compression/calibration), `EXP-005` (search sizing), `EXP-006` (bitmap segmentation), `EXP-007` (concurrency/fencing) and `EXP-008` (backup/restore/PITR baseline measured on synthetic disposable PostgreSQL; production restore pending). No comparative throughput, storage or cost numbers are claimed here.

## Selected approach

Adopt the **rejected-as-mandatory list** above. It is a constraint on default architecture, not a prohibition on optional integrations or research:

- **Default install remains PostgreSQL + one Rust application.** None of the rejected systems may be required for startup, correctness, migrations, erasure, backup/restore or product features.
- **Optional tiers and integrations are allowed** (for example an optional cold object-storage tier, optional search service, optional broker export or external workflow adapter) only when:
  1. the mandatory dependency set is unchanged and the full product works without them;
  2. PostgreSQL/canonical history remains the source of truth or an optional store is fully rebuildable;
  3. failure, backup/restore, erasure/consent and observability contracts cover the optional component;
  4. tests/gates prove the fallback path works and no correctness path depends on the optional system.
- **Reconsideration requires a new/amended ADR** citing the measurable condition and experiment/owner decision above; it cannot be introduced silently by implementation.
- **Data/representation decisions retain explicit reversal paths** (`format_version`, store traits, engine interfaces) so a failed experiment can change the default without rewriting canonical data.

## Rejected approaches and why

The table in **Alternatives** is the rejected set with per-item reasons and reconsideration conditions. Decisive themes:

- **Additional mandatory stateful systems** (Kafka/Redpanda, Redis/RabbitMQ/NATS, Elasticsearch/OpenSearch/Quickwit, ClickHouse, MongoDB/Cassandra/Scylla, Temporal Server, object storage) duplicate durable state and add operational/backup/erasure burden plus cross-system consistency gaps without a measured requirement.
- **Microservices by default** turns local transactions into distributed problems; role processes give isolation without distributed transactions.
- **Global exactly-once** is impossible across arbitrary external providers; bounded dedupe plus at-least-once side effects with idempotency/manual disposition is honest and safe.
- **Trigger-only rollups and indexing every property** couple ingest to derived work and multiply storage/write/erasure cost; projections and configured indexes are rebuildable and budgeted.
- **Row-per-event-only at scale** has weak long-retention economics and scan/pruning limits; hybrid log + Parquet blocks is the measured alternative.

## Correctness implications

Keeping one transactional substrate preserves atomicity of event acceptance, dedupe, outbox, dirty-user markers and audit/consent changes (INV-D1). Rejecting a global exactly-once claim prevents false promises; idempotency keys, receipts and manual disposition ensure retries cannot blindly duplicate or lose side effects (INV-C2). Rejecting mandatory external search/broker stores avoids stale copies of consent/suppression and un-erased replicas (INV-I3); optional components must be rebuildable/erasure-aware. Projections and query-driven indexes remain rebuildable from canonical history, and fail-loud behavior (INV-R4) applies to any optional dependency outage.

## Performance implications

Embedded engines and PostgreSQL-hosted storage avoid network hops to separate clusters for default deployments, at the cost of shared PostgreSQL CPU/memory/WAL/connection budgets; role separation and admission (ADR-014) bound that contention. Rejecting mandatory brokers means PostgreSQL queues/leases handle contention until measured capacity requires scaling; virtual shards (ADR-015) are the first path. Rejecting all-property indexes avoids write amplification and index bloat. Optional tiers may improve specific workloads but add network/latency paths and cannot be assumed to improve the default baseline. `EXP-001`..`EXP-008` still must validate performance and storage claims.

## Storage implications

Storing blocks/search segments/workflow state in PostgreSQL keeps backup/restore/erasure in one system but increases database/WAL/backup size; block compression, retention and compaction (ADR-004, ADR-018) are required to control it. Avoiding a second event store prevents duplicated canonical data and double retention; optional cold storage or search services would add copies that must be budgeted and erase-covered. Bounded dedupe, projections and configured indexes avoid unbounded auxiliary storage. The historical row-growth figure is not treated as a measured proof; `EXP-002`/`EXP-004` calibrate block sizing and compression.

## Operational implications

One database technology and one application package reduce install/patch/monitoring surface. Operational work remains: PostgreSQL backup/PITR and restore drills (`EXP-008`), WAL/disk/connection monitoring, compaction headroom and job observability. Optional tiers (replicas, object storage, brokers, external search/workflow services) require their own runbooks only when enabled. Rejecting microservices keeps deployment simple but requires role-aware readiness and resource isolation in the process (ADR-014, ADR-021). Reconsidering any rejection is an explicit architecture decision with owner review, not a deployment tweak.

## Migration implications

Existing product data stays in PostgreSQL, so no primary-store migration is introduced. Replacing trigger rollups, row-only history and bespoke queues follows the strangler-fig path with frozen parity tests, adapters and drain gates (ADR-022). Legacy tables/code are removed only after replacement gates pass. New tables for blocks/manifests/projections/runtime are additive in the single migration chain (ADR-017). If an optional tier is later adopted, canonical history and adapters must allow backfill/rebuild without becoming a mandatory path; rejected systems are not introduced as migration prerequisites.

## Risks

- **R-23:** a rejected system or optional tier becomes a hidden requirement; mitigate with vanilla-PostgreSQL CI gates, dependency review and ADR approval.
- **R-07 / R-14:** PostgreSQL shared-resource contention; role budgets, admission, query limits and capacity experiments.
- **R-01 / R-02 / R-16 / R-17:** block, engine, search or bitmap choices fail experiment gates; explicit reversal paths and `EXP-001`..`EXP-006`.
- **R-04 / R-05 / R-03:** compaction/manifest/late-event issues inside PostgreSQL; ADR-003/ADR-018 controls.
- **R-24:** synthetic single-host backup/PITR baseline measured (EXP-008, 2026-12-31, provisional); production/offsite backup/restore drill remains required.
- **R-10 / R-11:** migration/dashboard drift; parity/adapters and unchanged dashboard contract.
- **Reconsideration risk:** adopting an optional service without erasure/fallback design creates stale/leaky copies; acceptance gates in the selected approach apply.

## Reversal strategy

Individual subsystem choices retain explicit reversal paths: Parquet `format_version` and reader/writer traits for block format, engine traits/interfaces for DataFusion vs DuckDB (`EXP-001`), configured optional Tantivy segments for search, feature-gated bitmap indexes for segmentation, and store traits for optional object-storage tiers. Rejected-as-mandatory decisions are revisited only through a new/amended ADR with evidence and owner approval. Because canonical events remain in PostgreSQL and derived stores are rebuildable, an optional component can be disabled without data loss; legacy compatibility windows allow rollback to prior implementations during migration. No rejected system is placed on the correctness path, so removing an optional integration cannot break ingestion, consent or erasure.

## Remaining uncertainty / open questions

- **OQ-03:** target throughput/latency tiers determine whether the PostgreSQL envelope is sufficient or whether `EXP-007`/capacity evidence justifies revisiting sharding/streaming.
- **OQ-10:** whether an optional cold object-storage tier is on the roadmap.
- **OQ-12:** deployment forms (managed PostgreSQL, poolers, replicas) and the measured sharding trigger.
- **OQ-17:** whether optional PostgreSQL extensions are permitted in supported deployments.
- **ADR-008 / `EXP-001`:** DataFusion vs DuckDB remains open; DuckDB is not rejected.
- **OQ-01 / ADR-019:** shared multi-tenant scope may affect optional tiers and isolation requirements.
- Reconsideration evidence: EXP-001/002/007/008 measured (with their documented limits/provisional gates); remaining experiments, capacity/storage models and owner product decisions still pending.

## References

- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-001..ADR-023
- [ARCHITECTURE.md](../ARCHITECTURE.md) §1, §2, §5, §16, §18
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C2, INV-D1, INV-R1, INV-R3, INV-R4, INV-I2, INV-I3, INV-I4
- [CURRENT_STATE.md](../CURRENT_STATE.md) §1–§6
- [TECHNICAL_DEBT.md](../TECHNICAL_DEBT.md) TD-01, TD-04, TD-11, TD-17
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-01, R-02, R-07, R-10, R-11, R-14, R-23, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-01, OQ-03, OQ-10, OQ-12, OQ-17
- Related ADRs: [ADR-001](ADR-001-postgresql-sole-durable-substrate.md), [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-004](ADR-004-parquet-block-format-zstd.md), [ADR-006](ADR-006-bounded-deduplication.md), [ADR-007](ADR-007-durable-consumption.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-009](ADR-009-projection-rollup-framework.md), [ADR-010](ADR-010-search-architecture.md), [ADR-012](ADR-012-durable-workflow-execution.md), [ADR-013](ADR-013-unified-side-effect-ledger.md), [ADR-014](ADR-014-resource-management-roles.md), [ADR-015](ADR-015-scaling-virtual-shards.md), [ADR-016](ADR-016-repository-architecture.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md), [ADR-022](ADR-022-migration-strategy.md)
- Specifications: `docs/engineering/specifications/INDEX.md`, `specifications/storage-format.md`, `specifications/analytics-engine.md`, `specifications/search-engine.md`, `specifications/distributed-execution.md`, `specifications/workflow-engine.md`
- Research/benchmarks: `docs/engineering/research/analytics-engines.md`, `research/search-engines.md`, `research/durable-execution.md`, `research/distributed-systems.md`, `benchmarks/experimental-results.md` (pending), `benchmarks/capacity-model.md`, `benchmarks/storage-cost-model.md`
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`, `docs/archive/engineering-research/plans/2026-12-30-single-postgres-engagement.md`

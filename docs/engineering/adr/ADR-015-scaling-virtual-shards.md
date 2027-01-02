> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-015: Progressive scaling with virtual shards

- **Decision ID / Title:** ADR-015 — Progressive scaling modes 1–5, virtual shards (256/1024), rendezvous placement, ownership fencing and migration/rebalance
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The default architecture is one Rust process and one PostgreSQL 18 cluster (ADR-001, ADR-014). The current product is deployment-scoped for one organization per database; there is no `tenant_id` anywhere [V: `CURRENT_STATE.md` §4; `TECHNICAL_DEBT.md` TD-05]. Workers use leases/fencing; sequence cursors are not relied upon [V: `CURRENT_STATE.md` §6]. Capacity modelling and target throughput tiers are still open (OQ-03, OQ-12), and the single-instance limit is not yet measured. The architecture must nevertheless define a credible scaling path before customers hit that limit, without premature sharding or distributed transactions.

Multiple application nodes sharing one PostgreSQL are straightforward for stateless HTTP and fenced workers, but PostgreSQL connections, WAL, locks, disk I/O and backup windows eventually bound one primary. More databases/shards require placement, routing, rebalancing, cross-shard query semantics and tenant ownership rules. Hosted multi-tenant mode depends on the tenancy decision (ADR-019).

## Problem

What progressive scaling architecture should extend the single-PostgreSQL deployment to multiple app nodes, role processes, multiple PostgreSQL shards and optional advanced tiers while preserving single-shard transactions/ownership, data correctness during migration/rebalance, honest capacity gates and a mandatory dependency set of PostgreSQL 18 plus Rust?

## Requirements / constraints

- **Progressive modes 1–5:** (1) one app + one PostgreSQL; (2) multiple app nodes sharing PostgreSQL; (3) role-separated processes; (4) multiple PostgreSQL shards via virtual shards; (5) optional cold storage/read replicas. Each mode is usable on its own; modes are not mandatory for small installs.
- **Shard only when measured:** Mode 4 is triggered only when the single-instance envelope is exceeded, evidenced by benchmarks/capacity model and agreed target tier — no premature sharding complexity.
- **Virtual shards:** e.g. 256 or 1024 logical vshards assigned to physical databases; mapping is explicit and stable so rebalancing moves vshards without rehashing every key.
- **Placement and ownership:** rendezvous/hash placement of virtual shards/tenants to physical shards; ownership epochs and fencing prevent split-brain writes; a tenant/customer has one owning shard at a time.
- **Migration/rebalance:** online, resumable, snapshot-consistent copy from owning source to target, catch-up/dirty tracking, verification, atomic ownership switch, cleanup; rollback possible by ownership/routing.
- **Hot-tenant isolation:** a large tenant can be assigned dedicated shard capacity; noisy-neighbor fairness enforced (ADR-014).
- **Cross-shard queries:** scatter-gather with partial aggregation only where required (analytics, global dashboards); no distributed transactions across shards. Single-tenant operations stay on one shard.
- **No hidden dependencies:** no mandatory Citus/extension, no mandatory distributed SQL service, no mandatory object storage/replicas; optional advanced tiers may use extensions/services but core remains PostgreSQL.
- **Preserve contracts:** app-facing API/dashboard unchanged; routing is an internal adapter. Tenant isolation invariant INV-I2 holds in all modes.

## Alternatives

1. **Vertical scaling only (single primary forever).** Simplest operationally; hits CPU/WAL/connection/disk limits and makes hot tenants share fate. Not a complete scaling path.
2. **Database-per-tenant / deployment-scoped sharding only.** Strong isolation and simple ownership (one DB per tenant); operational overhead grows linearly with tenant count and small tenants are inefficient. The default deployment is already one org per database; hosted mode needs denser packing.
3. **Virtual shards (256/1024 logical shards on physical PostgreSQL shards) with rendezvous/hash placement (selected for Mode 4).** Packs tenants/customers densely, allows moving logical shards without rekeying, supports dedicated shards for hot tenants, and keeps single-shard transactions. Adds routing/catalog/rebalance complexity.
4. **Application-level shard by customer ID.** Distributes load widely but splits a tenant's relational state (segments, journeys, consent, dedupe, side-effect ordering) across shards and creates cross-shard transactions for tenant-scoped work; tenant is the natural ownership/routing key.
5. **PostgreSQL extension sharding (e.g. Citus) or distributed SQL.** Powerful transparent sharding/distributed queries, but adds extension/coordinator operational requirements and may not integrate with stored blocks/bytea/lifecycle semantics; optional not mandatory.
6. **NoSQL/sharded document store.** Scales writes but abandons relational/transactional invariants and existing storage design; rejected (ADR-023).

## Research evidence

- PostgreSQL high availability, replication, backup/PITR and partitioning documentation: https://www.postgresql.org/docs/18/high-availability.html, https://www.postgresql.org/docs/18/continuous-archiving.html, https://www.postgresql.org/docs/18/ddl-partitioning.html.
- PostgreSQL transaction isolation/MVCC used for snapshot copy cutovers: https://www.postgresql.org/docs/18/transaction-iso.html.
- Rendezvous (highest-random-weight) hashing placement concept and virtual-shard rebalancing principles summarized in `docs/engineering/research/distributed-systems.md`; logical replication/export snapshot mechanics should be checked in PostgreSQL docs during implementation.
- Repository evidence: `CURRENT_STATE.md` §2, §4, §6; `TECHNICAL_DEBT.md` TD-05, TD-17; `SYSTEM_INVARIANTS.md` INV-I2, INV-R2; `OPEN_QUESTIONS.md` OQ-01, OQ-03, OQ-10, OQ-12.
- Workstream notes: `docs/engineering/research/distributed-systems.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/specifications/distributed-execution.md`, `benchmarks/capacity-model.md`.

## Experimental evidence

None executed in this research goal. The single-instance envelope, sharding trigger, cross-shard query overhead and rebalance duration are unmeasured. `SCALE-001` (prototype per task graph) and capacity/load benchmarks are required; `EXP-008` restore/PITR must be demonstrated per shard. No throughput/shard-count/latency claims are made here.

## Selected approach

Adopt **five progressive scaling modes**, keeping earlier modes as supported deployment shapes:

1. **Mode 1 — One app + one PostgreSQL (default).** Full product; one binary all-in-one, one PG cluster/database. Covers small/medium deployments.
2. **Mode 2 — Multiple app nodes sharing PostgreSQL.** API nodes are stateless behind a load balancer; workers claim tasks with leases/fencing and use advisory locks for single-writer maintenance. PostgreSQL remains the coordination point; connection budgets are sized globally (ADR-014).
3. **Mode 3 — Role-separated processes.** Split API, worker, compaction and analytics roles (and optionally search/projections) into independent processes/nodes with per-role pools, readiness, scaling and failure isolation (ADR-014). Still one PostgreSQL primary.
4. **Mode 4 — Multiple PostgreSQL shards via virtual shards.** Only after the measured single-instance envelope is exceeded or a dedicated hot-tenant tier is justified.
   - **Logical model:** 256 or 1024 virtual shards (chosen via prototype/capacity model) map through a shard catalog/directory to physical PostgreSQL databases. Logical shard count is fixed high enough that rebalancing moves whole vshards rather than rehashing keys; 256 vs 1024 is calibrated by catalog overhead, movement granularity and prototype results.
   - **Placement:** rendezvous/hash placement deterministically selects candidate physical shards for a vshard; the catalog records current ownership with epochs. Tenants (or deployments in deployment-scoped mode) route to a vshard, and a tenant's data stays on one owning physical shard at a time. Shared multi-tenant mode (ADR-019) routes by `tenant_id`; deployment-scoped mode maps the deployment's tenant to its vshard/catalog entry.
   - **Ownership fencing:** each vshard has an ownership epoch/fencing token in the catalog/database; writers/workers validate ownership and token in the write transaction/lease so stale app nodes or a former shard cannot commit after a move. A single shard owns a tenant at any time; no multi-writer/distributed transaction.
   - **Migration/rebalance:** copy a consistent snapshot of each vshard (PostgreSQL snapshot/export or logical copy plus block/manifest rows), record a change watermark/outbox cursor, catch up changes (dual-read or change tracking), verify counts/checksums/invariants, pause writes briefly, fence old owner, commit ownership switch, then clean up source. Copy/resume is idempotent; failures leave the source as owner until switch. Rollback returns ownership using the same fence/switch mechanism if verification fails.
   - **Hot-tenant isolation:** a large tenant can be placed on dedicated vshard(s)/physical shard capacity while smaller tenants remain packed, avoiding noisy-neighbor effects; portal routing stays internal.
   - **Cross-shard queries:** tenant-level requests never fan out; global/operator analytics use scatter-gather with partial aggregation (per-shard counts/sums/merges, final combine) only where semantics are defined. No cross-shard transactions, joins that require distributed locks, or global sequences as correctness dependencies. Cross-shard freshness/exactness is labelled; partial failures fail loudly.
   - **Local primitives:** dedupe window, outbox, side-effect ledger, workflows and block lifecycle remain local to the owning shard. Global idempotency across shards is not promised (ADR-006).
5. **Mode 5 — Optional advanced storage tiers.** Read replicas for read scaling/HA and optional object storage for cold blocks/exports/extensions (e.g. Citus) may be added by operators behind adapters. They never become required for core correctness or install; replicas lag must be handled explicitly for reads.

## Rejected approaches and why

- **Premature sharding / designing every transaction for cross-shard from day one:** complexity without a measured bottleneck; modes 1–3 handle far more than often assumed.
- **Cross-shard distributed transactions / 2PC:** coordination, failure and latency cost; tenant ownership on one shard avoids the need.
- **Sharding customer rows across shards within a tenant:** breaks tenant-scoped relational invariants, segment/workflow transactions and global ordering assumptions; tenant is the ownership unit.
- **Mandatory extension/distributed SQL/coordinator:** hidden dependency and operational cost; optional only.
- **Mandatory object storage or replicas for scaling:** optional tiers at most; default correctness runs without them.
- **Rehashing all keys on topology change:** causes mass movement; stable virtual shards + placement/catalog avoid it.

## Correctness implications

Every tenant has one owning shard at a time; ownership epoch/fencing tokens in the catalog and write paths prevent stale writers/workers from committing during or after migration (INV-R2, INV-I2). Online moves use snapshot consistency plus replay/verification, so no acknowledged event or state change is lost across the cutover; briefly fencing writes makes the switch deterministic. Cross-shard reads aggregate partial results with explicit completeness/freshness and fail loudly if a shard is unavailable (INV-R4). Global exactly-once/global dedupe/global transactions are explicitly not promised. Replicas are read-only with lag; correctness-critical reads go to the primary owner.

## Performance implications

Modes 2/3 let HTTP and worker/analytics workloads scale horizontally/independently while PostgreSQL remains the bottleneck until Mode 4. Shard routing adds catalog lookups/cache misses; cross-shard scatter-gather adds network/coordination latency and partial-aggregation overhead. Rebalancing consumes I/O/WAL/network on source and target and must be throttled/admission-controlled. Hot-tenant dedicated placement protects other tenants. Connection pools multiply per shard; total connection budgets and poolers must be planned. Exact thresholds and overhead require `SCALE-001`/capacity measurements.

## Storage implications

Each shard owns its log, blocks, manifests, derived indexes/projections and outbox; storage economics and compaction headroom apply per shard. Rebalancing temporarily duplicates the moved vshard's storage on source and target; plan headroom. Backups/PITR become per shard plus catalog/metadata; restore consistency across shards is bounded by tenant single-ownership (restore each shard and route). Optional cold tier/replicas duplicate storage and add lifecycle/erasure reach. Tenant erasure/retention operate on the owning shard and must cover cross-shard exports/aggregates.

## Operational implications

Modes 1–3 need role/deployment configuration only. Mode 4 adds a shard catalog, routing layer, placement/rebalance orchestrator, per-shard migration/backup/upgrade/observability, ownership fencing monitoring and incident handling for a partially failed move. Shard count and vshard-to-shard mapping are explicit configuration; operators need dashboards for per-shard load, lag, headroom and rebalance progress. Upgrades/restores are rehearsed per shard; catalog backups are critical. Optional extensions/tiers require separate operational runbooks and must not be assumed by default packaging.

## Migration implications

Start deployments in Mode 1/2/3 without schema changes except additive runtime tables. For Mode 4, introduce the shard catalog and virtual-shard mapping first with a single physical shard (all vshards assigned there), then add physical shards and rebalance vshards/tenants online using the ownership-fencing protocol. Deployment-scoped installs map their one tenant to a vshard in the catalog; shared multi-tenant requires ADR-019 (`tenant_id`) before routing. Do not move to Mode 4 before the measured envelope gate and `SCALE-001` evidence; moving back/merging shards uses the same copy/fence/switch mechanism and is optional.

## Risks

- **R-07:** single-instance bottleneck before modelled envelope; capacity gates and Mode 4 path.
- **R-10:** migration/dual-run divergence or lost data during rebalance; snapshot+replay, verification, fencing and rollback.
- **R-13:** multi-tenant requirement discovered late (OQ-01); ADR-019 decision before hosted sharding schema work.
- **R-20:** unresolved owner decisions (target tiers, hosted scope) block sharding commitments.
- **R-24:** single-host synthetic restore/PITR baseline measured (EXP-008, 2026-12-31, provisional); restore/PITR per shard remains unproven.
- **R-14:** rebalancing/cross-shard queries exhaust resources; admission/throttling.
- **R-23:** hidden extension/object-store dependency in optional tiers; default gate.

## Reversal strategy

Each mode is an additive deployment topology over the same code/schema. Mode 4 ownership is explicit in a catalog, so a failed move can switch ownership back after fencing; source data is retained until target verification and a stabilization window complete. A single-shard deployment needs only the catalog default mapping and can operate identically to Mode 1 if sharding is disabled. Cross-shard query paths can be disabled per feature, falling back to per-tenant/single-shard reads. Optional tiers (replicas/object storage/extensions) can be removed without changing canonical storage or correctness. Once old shard copies are cleaned up, rollback relies on backups/PITR.

## Remaining uncertainty / open questions

- **OQ-01:** default deployment-scoped vs optional/required shared multi-tenant mode affects vshard/tenant routing.
- **OQ-03 / OQ-12:** measured single-instance envelope, sharding trigger and supported deployment forms (managers/poolers).
- **OQ-10:** whether optional cold storage tier is required in the roadmap.
- 256 vs 1024 virtual shards and exact rendezvous placement/catalog algorithm need `SCALE-001` calibration.
- Cross-shard analytical semantics, partial failure handling and global export/erasure reporting.
- Rebalance cutover pause duration/connection draining and backup orchestration.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §15, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-I2, INV-R2, INV-R4, INV-D2
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-015
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-07, R-10, R-13, R-14, R-20, R-23, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-01, OQ-03, OQ-10, OQ-12
- Related ADRs: [ADR-001](ADR-001-postgresql-sole-durable-substrate.md), [ADR-014](ADR-014-resource-management-roles.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md), [ADR-019](ADR-019-tenant-model.md), [ADR-023](ADR-023-rejected-alternatives.md)
- Specifications: `docs/engineering/specifications/distributed-execution.md`, `specifications/resource-management.md`, `specifications/consistency-model.md`, `specifications/failure-model.md`
- Benchmarks/models: `docs/engineering/benchmarks/capacity-model.md`, `benchmarks/experimental-results.md` (`SCALE-001`/EXP evidence pending)

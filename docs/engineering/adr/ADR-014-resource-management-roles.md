> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-014: Role-selectable processes and bounded resource management

- **Decision ID / Title:** ADR-014 — Role-selectable processes (api/worker/compaction/analytics) with bounded pools, queues, admission, fairness, timeouts and cancellation
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The application currently runs HTTP/Inertia serving, six domain workers (segments, journeys, delivery, privacy, import, connectors), outbound work and partition maintenance inside one Rust process with 1-second ticks [V: `CURRENT_STATE.md` §2; `apps/openengage/src/app.rs`]. All share one `PgPool` sized by `OPENENGAGE_DB_MAX_CONNECTIONS` with default 20 [V: `crates/storage/src/lib.rs:26`; `CURRENT_STATE.md` §2]. Readiness requires fresh successful passes for all domain beats in that process [V: `apps/openengage/src/app.rs`; `CURRENT_STATE.md` §2]. There is no admission control, queue byte bound, per-tenant fairness, query memory limit, cancellation policy or separate budget for analytics/compaction/import [V: `TECHNICAL_DEBT.md` TD-17].

Adding block compilation, DataFusion scans, projection rebuilds and search indexing to the same unbounded shared structure would let heavy analytics or compaction starve ingestion, exhaust PostgreSQL connections/WAL/IO or OOM the process. Yet the default deployment must remain a simple all-in-one binary with one PostgreSQL dependency.

## Problem

How should application roles, PostgreSQL connection budgets, work queues, admission control, per-tenant fairness and query/worker limits be structured so ingest and product operations stay healthy under mixed workloads, deployment can scale roles separately, and the default all-in-one install remains both simple and bounded?

## Requirements / constraints

- **Role-selectable processes:** one codebase/binary supports all-in-one (default) and role modes for API/HTTP serve, worker, compaction and analytics (plus optional search/projection worker kinds under worker or dedicated flags).
- **Bounded by default:** the all-in-one process still has explicit per-role pools, batch sizes, queue bounds and concurrency caps; simplicity does not mean one shared unbounded pool.
- **Admission and backpressure:** ingest/HTTP limits (body, decompression, rows, per-tenant token buckets), query admission, heavy-job admission, worker claim batch limits, bounded in-memory queues and `429`/`Retry-After` or queued rejection — never unbounded growth or OOM (INV-R1).
- **Per-tenant fairness:** weighted round-robin/concurrency caps/token buckets prevent one tenant/deployment from monopolizing workers, connections or analytics slots; isolation applies in shared mode and hosted deployments.
- **Timeouts and cancellation:** `statement_timeout`, `idle_in_transaction_timeout`, work_mem/query memory budgets, HTTP request timeouts, cancellation tokens propagated to PostgreSQL/DataFusion/block jobs and cleanup of temp/spill state.
- **Pools are not physical isolation:** separate PgPools/semaphores in one process share CPU, memory, disk and PostgreSQL WAL/IO; only separate role processes and deployment tiers provide stronger physical isolation. Documentation/claims must be honest.
- **No mandatory external resource manager:** configuration in the app/DB; no mandatory Kubernetes/queue service.
- **Observability and fail-loud:** per-role readiness, saturation/lag metrics, admission rejections and cancellation outcomes visible (ADR-021); errors surface (INV-R4).

## Alternatives

1. **Status quo shared pool + ticks (current).** Simple deployment, but no isolation/admission; analytics/imports/compaction can starve ingest, exhaust 20 connections or memory.
2. **Separate bounded pools in one process (selected baseline).** Each role gets its own connection pool/semaphores/queue limits; much better fairness and predictability with unchanged all-in-one packaging. Shares process CPU/memory/disk, so not physical isolation.
3. **Role-separated processes on one or more nodes (selected scaling tier).** Same binary started as `serve-api`, `worker`, `compact`, `analytics`, etc., with independent sizing/placement and readiness. Stronger resource isolation and scaling, at the cost of more process supervision/deployment complexity (OQ-16).
4. **External queue/autoscaler/resource manager.** Dynamic scaling and isolation, but adds mandatory dependency/operational complexity; optional deployment tooling only.
5. **Thread priority/cgroup tricks without bounded work.** Not a correctness or admission mechanism; OS scheduling does not bound PostgreSQL connections, locks, WAL or memory allocations in libraries.
6. **Microservices split by domain.** More isolation but huge distributed-systems cost; rejected (ADR-016/023) — role processes share code and database, not network service boundaries.

## Research evidence

- PostgreSQL configuration for connections, `statement_timeout`, `idle_in_transaction_timeout`, `work_mem`, `maintenance_work_mem`, and query cancellation: https://www.postgresql.org/docs/18/runtime-config-resource.html, https://www.postgresql.org/docs/18/runtime-config-client.html.
- PostgreSQL `PGcancel`/cancel request protocol and server limits: https://www.postgresql.org/docs/18/protocol-flow.html (query cancellation), https://www.postgresql.org/docs/18/runtime-config-connection.html.
- Tokio semaphores/ bounded channels (implementation primitives; API usage to be confirmed in project docs during implementation).
- Repository evidence: `CURRENT_STATE.md` §2, §6; `TECHNICAL_DEBT.md` TD-17, TD-21; `SYSTEM_INVARIANTS.md` INV-R1, INV-R2; `ARCHITECTURE.md` §13.
- Workstream notes: `docs/engineering/research/distributed-systems.md`, `docs/engineering/specifications/resource-management.md`, `specifications/distributed-execution.md`, `specifications/failure-model.md`; archived `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`.

## Experimental evidence

None executed in this research goal. Default pool sizes, concurrency caps, memory budgets, queue bounds and fairness weights depend on hardware/tier capacity work and benchmarks (`benchmarks/capacity-model.md`, `benchmarks/experimental-results.md`; OQ-03). Load tests for mixed ingest/analytics/compaction and overload behaviour are required before publishing an envelope; no numbers are asserted here.

## Selected approach

Adopt **role-selectable processes with bounded resources**:

- **Roles:** single binary/CLI supports `all-in-one` (default; runs all roles in one process) and explicit modes: `api` (HTTP/API/console), `worker` (durable runtime consumers: journeys, delivery/connectors, segments, privacy/erasure, imports, projections), `compaction` (seal/merge/retention/storage lifecycle), `analytics` (queries, rebuilds, segmentation columnar scans) with optional finer worker-kind flags. Role modes share the same crates/services; no code fork.
- **Connection budgets:** each role/process owns an independent `PgPool` with explicit max connections, acquisition timeout and per-role statement timeouts. Defaults derive from PostgreSQL `max_connections` and a documented deployment budget; validation fails at startup if role budgets exceed configured server limits. Migration/DDL uses a separate bounded administrative connection path.
- **Queues and admission:**
  - HTTP/ingest admission: body/decompression/row limits (ADR-005), per-tenant token buckets, global in-flight request/semaphore caps; rejected/queued responses are explicit.
  - Durable work uses PostgreSQL tables/outbox (ADR-007) with bounded claim batches, claim concurrency, per-tenant fairness and due-time ordering; in-memory handoff queues are bounded by items and bytes, applying backpressure to claimers rather than growing.
  - Heavy jobs (imports, rebuilds, erasures, compaction, large analytics/segment scans) pass a global admission semaphore/limiter and per-tenant cap; they can be queued/paused/cancelled rather than starting unboundedly.
  - Per-tenant fairness: weighted round-robin or per-tenant concurrency caps across claimers/query slots so one tenant cannot monopolize the process; limits are configurable admission policy, distinct from hardware capacity.
- **Timeouts and cancellation:** set transaction-local `statement_timeout`/`idle_in_transaction_timeout`, query/operation deadlines, and work_mem/analytics memory pool/spill limits per query/job; propagate cancellation from HTTP disconnect/cancel API/lease loss to PostgreSQL cancel requests and engine cancellation tokens; cancellation paths are idempotent and clean temp state. Lease/fencing still guards late commits (INV-R2).
- **Default all-in-one remains bounded:** all-in-one creates the same per-role pools/semaphores and admission controls inside one process. It is safe for small deployments but still shares process CPU/memory/disk and PostgreSQL resources; docs state this explicitly.
- **Role separation for scaling/isolation:** deployments can run API, worker, compaction and analytics as separate processes/nodes with independent sizing, readiness and failure domains while sharing PostgreSQL. Packaging guidance (systemd/Compose/K8s) is an operational decision (OQ-16), not a mandatory dependency.
- **Backpressure surfaces:** saturation, admission rejections, queue lag, cancels and pool exhaustion are metrics/logs; overload never silently drops accepted work or returns zero results (INV-R4).

## Rejected approaches and why

- **One unbounded/shared pool forever:** current failure mode; analytics/imports/compaction can starve ingest and exhaust connections/memory.
- **Separate pools presented as physical isolation:** they are necessary but share CPU/memory/disk/PostgreSQL; only role processes/nodes provide stronger isolation. False isolation claims are prohibited.
- **Role microservices with separate databases/APIs:** violates modular monolith/one-database default and adds distributed consistency; role processes share code and PostgreSQL.
- **External queue/autoscaler as mandatory:** hidden dependency; optional deployment tooling only.
- **Relying only on OS scheduling/cgroups:** does not bound database locks/WAL/memory pools or admit work; complements but does not replace application-level bounds.

## Correctness implications

Admission rejection happens before work is accepted; it never causes a committed event to be lost or acknowledged incorrectly. Backpressure is explicit to clients/workers; durable queues hold pending work safely while memory queues stay bounded. Timeouts/cancellations roll back incomplete transactions; fencing prevents a cancelled/timed-out worker from committing later (INV-R2). Per-tenant fairness and authorization scopes preserve isolation (INV-I2). Failures surface as errors/cancellation states, never fabricated success/empty results (INV-R4). Isolation claims distinguish logical budgets from physical failure domains.

## Performance implications

Separate connection caps prevent one role from consuming all server connections, while total throughput intentionally trades concurrency for stability under load. Claim batch sizes and in-memory bounds reduce lock hold time and memory spikes but can add latency. Per-tenant fairness adds scheduling overhead and may slow a single dominant tenant to protect others. Timeouts/cancellation free resources promptly but cancelled work may need retry. Role separation on separate nodes improves CPU/IO isolation at network/ops cost. Capacity must be measured per hardware tier (OQ-03).

## Storage implications

Role budgets don't add canonical storage, but bounded durable queues/outbox/task rows plus spill/temp files for analytics and exports consume disk. Spill directories need quota/cleanup and disk-headroom monitoring; compaction/import headroom competes with data storage. PostgreSQL temp files, WAL from cancelled/retried transactions and vacuums from queue churn are operational storage costs to budget. Metrics/logs retention also adds storage (ADR-021).

## Operational implications

Operators configure role mode, pool sizes, admission limits, fairness weights, timeouts and spill quotas; startup validates them against PostgreSQL limits. Per-role readiness/liveness distinguishes API health from worker/compaction/analytics progress; draining stops claims, lets leases finish/expire and fences stale workers. Alerts cover pool saturation, admission throttling, queue lag, cancellation storms and disk/memory pressure. Separate role deployment needs process supervision/upgrade orchestration and capacity planning; all-in-one remains the low-ops default with documented contention limits.

## Migration implications

Introduce role flags, per-role pools/semaphores and config defaults behind the existing binary before moving worker logic; keep all-in-one default so existing installs behave without deployment changes. Replace the single shared pool incrementally with bounded pools per subsystem/role, preserving readiness compatibility until the new per-role readiness is verified. Move heavy analytics/compaction/import/projection work onto bounded admission before enabling them by default. Role processes are an optional deployment change, not a data migration; legacy worker loops are removed only after runtime migration (ADR-022).

## Risks

- **R-07:** single PostgreSQL connection/lock/IO bottleneck; budgets, admission and capacity gates.
- **R-14:** resource exhaustion/compression bombs/query memory; limits, cancellation, spill quotas.
- **R-03:** compaction competes with ingest; separate role/memory and rate limits.
- **R-18:** too many roles/knobs increase misconfiguration; small defaults, validation and incremental rollout.
- **R-23:** a hidden mandatory orchestrator/extension; default all-in-one and config-only operation.

## Reversal strategy

Role flags, separate pools, admission and fairness are configuration/architecture additive to the same process and schema. A deployment can run all-in-one again by changing process mode and rejoining pools; per-tenant fairness or heavy-job admission can be disabled per flag while retaining global bounds. Role processes are not services with separate APIs/data, so reverting deployment topology requires no data migration. Cancellation/timeouts and limits should remain even in rollback because they protect invariants.

## Remaining uncertainty / open questions

- **OQ-03:** target hardware tiers/throughput/SLOs needed to set default budgets and weights.
- **OQ-16:** supported packaging/supervision for role processes.
- Exact split of worker kinds versus one worker pool per process, and whether compaction/analytics always get distinct roles on small hosts.
- Spill disk quotas, admission queueing semantics (reject vs wait) per endpoint, and per-tenant default caps.
- How PostgreSQL connection poolers interact with role budgets/statement settings.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §13, §15, §17
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-R1, INV-R2, INV-R4, INV-I2
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-014
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-03, R-07, R-14, R-18, R-23
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-03, OQ-16
- Related ADRs: [ADR-007](ADR-007-durable-consumption.md), [ADR-008](ADR-008-analytics-engine-datafusion.md), [ADR-015](ADR-015-scaling-virtual-shards.md), [ADR-016](ADR-016-repository-architecture.md), [ADR-021](ADR-021-observability-and-gates.md)
- Specifications: `docs/engineering/specifications/resource-management.md`, `specifications/distributed-execution.md`, `specifications/failure-model.md`, `specifications/observability.md`
- Repository evidence: `apps/openengage/src/app.rs`, `crates/storage/src/lib.rs`

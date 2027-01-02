> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-001: PostgreSQL 18 as the sole durable substrate

- **Decision ID / Title:** ADR-001 — PostgreSQL 18 as the sole durable substrate
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Owner approval

The project owner explicitly approved this ADR as part of the blueprint on 2026-12-31
([`OWNER_APPROVAL.md`](../OWNER_APPROVAL.md)).

## Context

The repository already runs on one mandatory stateful dependency: PostgreSQL 18 plus the Rust application. The runtime configuration only requires `DATABASE_URL`, master and PII keys, with optional export/DSN settings; no broker, cache, search cluster or object store is required [V: `apps/openengage/src/config/runtime.rs`, `CURRENT_STATE.md` §2]. Events (`events.events` heap + JSONB + two B-trees), dedupe, segment state, journeys, delivery ledgers, outbox-like tables, audit chains, vault state and analytics rollups all live in PostgreSQL [V: `docs/specs/02-database-schema.sql`, `CURRENT_STATE.md` §4].

The current design also exposes the cost of using PostgreSQL naively. Row-per-event JSONB storage has a historical synthetic growth of about 1,124 bytes/event versus a 512-byte payload, a measurement that requires reproduction [H]. Migrations have two paths, analytics rollups are trigger-maintained, and workers poll in one process [V: `TECHNICAL_DEBT.md` TD-01, TD-04, TD-17]. The target adds blocks, manifests, durable workflows, search segments and projections without turning optional infrastructure into a hidden requirement.

## Problem

How can the platform provide durable ingestion, ordering, checkpoints, recovery, analytics over history, search, workflows and erasure while keeping PostgreSQL 18 as the only mandatory infrastructure dependency and retaining a credible scaling and storage-economics path?

## Requirements / constraints

- **PostgreSQL 18 is the only mandatory dependency.** A standard PostgreSQL instance plus a Rust binary must run the whole product, including API, dashboard, workers, compaction and analytics.
- **One cluster is the default deployment.** One database technology does not mean one fixed topology: one cluster, one server instance, multiple databases, read replicas, or later multiple shards are distinct choices.
- **Vanilla PostgreSQL is preferred.** Extensions are optional accelerators only; their absence must not break the default install.
- **Durability and correctness first.** Acknowledged ingestion requires a committed transaction under `synchronous_commit = on` unless the operator explicitly documents another durability boundary (INV-D1).
- **Storage economics are first-class.** WAL, heap, blocks, indexes, dedupe, projections, backups and compaction headroom are budgeted, not treated as free.
- **Preserve product contracts.** The dashboard, rule language, provider catalogue and existing wire protocol remain behind compatibility adapters.
- **No hidden dependency.** Optional tiers may be offered, but no correctness path may depend on them.

## Alternatives

1. **PostgreSQL 18 as the sole mandatory durable substrate (selected).** All durable coordination commits in PostgreSQL; immutable blocks, manifests, search segments and analytics state are also stored in PostgreSQL with embedded libraries in the Rust process.
2. **PostgreSQL plus mandatory object storage.** Keep rows and coordination in PostgreSQL, but require object storage for blocks and exports. Better large-object economics and offload, at the cost of a second dependency, separate backup/restore and erasure coordination.
3. **PostgreSQL plus a mandatory message broker, cache and search service.** Kafka/Redpanda or similar for streams, Redis for coordination, Elasticsearch/OpenSearch for search. Strong ecosystem tools, but three or more stateful systems and duplicated sources of truth.
4. **Polyglot persistence with a non-PostgreSQL primary.** Use ClickHouse, MongoDB, Cassandra or a similar store for events/analytics. Attractive for specific access patterns, but it discards existing relational invariants, SQL repositories, transactions and product data without a demonstrated requirement.
5. **Embedded stores plus PostgreSQL coordination.** Use SQLite/DuckDB files or Tantivy indexes on local disk as primary durable stores. Simple to embed, but local files are not a shared durable substrate across application nodes and complicate backup, failover and fencing.

## Research evidence

- PostgreSQL documentation on transactions, WAL configuration/durability, partitioning, row-level security, `FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY` and server-side functions: https://www.postgresql.org/docs/18/transaction-iso.html, https://www.postgresql.org/docs/18/runtime-config-wal.html, https://www.postgresql.org/docs/18/ddl-partitioning.html, https://www.postgresql.org/docs/18/ddl-rowsecurity.html, https://www.postgresql.org/docs/18/sql-select.html, https://www.postgresql.org/docs/18/sql-notify.html.
- PostgreSQL 18 information functions (`pg_snapshot_xmin`, `pg_current_snapshot`) for commit-order-safe watermarks: https://www.postgresql.org/docs/18/functions-info.html.
- Blueprint workstream notes: `docs/engineering/research/postgresql-internals.md`, `docs/engineering/research/storage-formats.md`, `docs/engineering/research/durable-execution.md`, `docs/engineering/research/distributed-systems.md`, `docs/engineering/research/storage-economics.md`.
- Repository evidence: `CURRENT_STATE.md` §2–§4; `TECHNICAL_DEBT.md` TD-01, TD-03, TD-04, TD-07, TD-17; `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`.

## Experimental evidence

None executed in this research goal. Historical growth figures are quoted as historical measurements requiring reproduction, not as new results. Capacity, block-format, compaction and restore gates require `EXP-002`, `EXP-003`, `EXP-004`, `EXP-008` and the capacity model; their status belongs in `benchmarks/experimental-results.md`.

## Selected approach

Adopt **PostgreSQL 18 as the sole mandatory durable substrate**. The default install is one Rust binary (all roles in one process) and one PostgreSQL 18 database in one cluster. The database owns:

- the durable partitioned event log, immutable Parquet blocks in `BYTEA`, and a crash-safe block manifest;
- ingestion dedupe, in-flight import state and batch idempotency records;
- transactional outbox rows, task leases, fencing tokens, timers, checkpoints and durable workflow history;
- identities, profiles, consents, suppressions, PII vault and key-destruction ledger;
- audit log, side-effect ledger, projection tables and search segment bytes/manifests.

Embedded Rust libraries — Arrow/Parquet, DataFusion, Tantivy, Zstandard — execute inside the process and never become separate services. PostgreSQL extensions (for example `pg_trgm` for optional entity search) may be used only when available and justified; the default schema and correctness tests run without them. Optional deployment tiers — read replicas, object storage for cold blocks, extra application nodes, multiple shards — are added behind explicit contracts and flags without changing the mandatory dependency set.

## Rejected approaches and why

- **Mandatory object storage** rejects the one-dependency install and makes backups, restores and erasure span two systems before measurements justify it.
- **Mandatory broker/cache/search services** duplicate durable state already representable in PostgreSQL, add operational burden and create consistency gaps between the log and external systems.
- **Non-PostgreSQL primary stores** discard transactional identity, consent, audit, dedupe and migration invariants without a measured bottleneck that PostgreSQL plus blocks cannot address.
- **Local-file primary stores** are not shared durable state; worker failover and fencing would rely on filesystem assumptions the platform does not have.

## Correctness implications

A single committed transaction can atomically record an accepted event, its dedupe entry, outbox signals, dirty-user markers and audit-relevant changes. Readers and workers share PostgreSQL MVCC snapshots, so manifest visibility, leases, fencing and checkpoints can be enforced with database constraints and conditional updates rather than best-effort coordination. Backup, PITR, row-level security and constraints remain in one system. The architecture must still treat external side effects as at-least-once (ADR-006, ADR-013) and must not claim global exactly-once ingestion.

## Performance implications

PostgreSQL's WAL, buffer pool, connections, locks and I/O are shared by ingest, workers, compaction and analytics. The design therefore needs bounded role pools, admission control, timeouts, query memory limits and role-separated processes (ADR-014) rather than assuming one pool scales indefinitely. Raw blocks in `BYTEA` move more bytes for narrow queries than separate files or column chunks; `EXP-003` evaluates that trade-off. Single-instance capacity is a measured envelope, with virtual-shard scaling designed separately (ADR-015).

## Storage implications

Storage accounting includes heap rows, JSONB, B-trees, WAL, TOAST, dedupe rows, outbox/task tables, block bytes, manifests, projections, search segments, WAL during compaction, replicas, backups and compaction headroom. Parquet plus Zstd is expected to improve long-retention economics for event-like payloads, but this is a hypothesis to measure (`EXP-002`, `EXP-004`), not an assumed result. Retention and erasure must cover every derived representation stored in PostgreSQL (ADR-018).

## Operational implications

Operators install and patch one database technology and one application package. Backups, PITR, monitoring, connection management, disk headroom and restore drills are still mandatory operational work. Default installs must stay free of extension requirements (CI gate on a vanilla PostgreSQL 18 image). Read replicas and cold object storage are optional deployment choices, not prerequisites for correctness or startup.

## Migration implications

The existing product already stores its durable state in PostgreSQL, so no primary datastore migration is introduced. New tables for blocks, manifests, runtime primitives and projections are additive migrations (ADR-017). Existing bespoke queues and trigger rollups move behind compatibility adapters and are removed only after parity and drain gates (ADR-022). Optional tiers can be introduced later without rewriting the canonical event model.

## Risks

- **R-07:** the single PostgreSQL instance becomes the bottleneck before modelled numbers; mitigate with measured capacity, role budgets, admission and the sharding path.
- **R-23:** an extension or optional store sneaks into the default install; mitigate with the vanilla-PostgreSQL CI gate and ADR review.
- **R-03 / R-04 / R-05:** compaction amplification, manifest bugs and late-event storms sit inside the same database; addressed by ADR-003 and ADR-018.
- **R-24:** backup/PITR baseline measured on synthetic disposable PostgreSQL (EXP-008, 2026-12-31, provisional 3-run single-host); production block/manifest/offsite restore and erasure-aware drills remain required.
- **R-14:** connection, memory and disk exhaustion can take down the shared substrate; bounded resource management is required.

## Reversal strategy

Storage access is kept behind repository and store traits (`EventStore`, `ProjectionStore`, workflow/outbox interfaces), and optional tiers are additive adapters. A deployment can disable optional tiers and still run the full product on one PostgreSQL cluster. Replacing PostgreSQL as the primary would be a new architectural decision, not a configuration change; keeping canonical events exportable and avoiding vendor-specific extensions limits the blast radius. Individual new subsystems can be rolled back to the existing row tables while those tables remain in the compatibility window.

## Remaining uncertainty / open questions

- **OQ-03:** guaranteed throughput tiers and acceptable acknowledgement latency are not fixed, so the single-instance envelope is not yet a published guarantee.
- **OQ-10:** whether an optional cold object-storage tier is on the product roadmap.
- **OQ-11:** whether any opt-in workload may run with relaxed durability settings; the default remains `synchronous_commit = on`.
- **OQ-12:** deployment forms (managed PostgreSQL, poolers, replicas) and the measured sharding trigger.
- **OQ-17:** whether optional extensions such as `pg_trgm` are permitted in supported deployments.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §1, §2, §5, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-D1, INV-D2, INV-D3, INV-R3, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-001
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-03, R-04, R-05, R-07, R-14, R-23, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-03, OQ-10, OQ-11, OQ-12, OQ-17
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-007](ADR-007-durable-consumption.md), [ADR-015](ADR-015-scaling-virtual-shards.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/storage-engine.md`, `specifications/streaming-engine.md`, `specifications/distributed-execution.md`, `specifications/resource-management.md`, `specifications/failure-model.md`
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`, `docs/archive/engineering-research/plans/2026-12-30-single-postgres-engagement.md`

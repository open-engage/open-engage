# ADR-007: Durable consumption with outbox, leases and commit-order-safe checkpoints

- **Decision ID / Title:** ADR-007 — Transactional outbox, lease/fencing tasks and commit-order-safe checkpoints
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

Durable execution patterns already exist but are re-implemented per subsystem: `segments.segment_dirty_users` (lease queue), `journeys.journey_signals` and `journey_waiters`, `delivery.jobs`, `delivery.send_ledger`, `delivery.outbound_webhook_events`, `delivery.connector_deliveries`, `identity.deletion_request_steps` and `app.import_jobs` [V: `CURRENT_STATE.md` §5; `TECHNICAL_DEBT.md` TD-16]. Each has slightly different claim, lease, retry and fencing semantics. Existing consumers use leases/fencing and idempotency ledgers rather than sequence-generated offsets [V: `CURRENT_STATE.md` §6], so the common primitive must preserve those strengths while removing duplication.

`LISTEN/NOTIFY` is available in PostgreSQL but notifications are not durable and can be missed; the database remains the only durable substrate (ADR-001). The system must never let a consumer checkpoint skip a lower-numbered row whose transaction committed late.

## Problem

Define one PostgreSQL-backed durable consumption contract that delivers work at least once, prevents stale workers from committing after lease loss, makes progress safe under concurrent commit order, and supports transactional outbox, queues, timers and ordered streams without adding a broker.

## Requirements / constraints

- **Transactional outbox:** domain transactions write outbox rows atomically with the state change they announce.
- **Lease and fencing tasks:** claims carry a lease identifier, expiry and monotonic fencing token; every mutation validates the token in the same statement/transaction (INV-R2).
- **Commit-order-safe checkpoints:** row-state claims for work queues; for ordered streams a snapshot-horizon watermark (`pg_snapshot_xmin` protocol) or single-writer ordered allocator — never a bare sequence cursor.
- **At-least-once with idempotent effects:** consumers may retry after crashes; local effects and checkpoint/ack commit atomically.
- **Wake-up only notifications:** `LISTEN/NOTIFY` may reduce latency but polling recovers missed notifications.
- **No global exactly-once claim:** external side effects follow ADR-013; internal effects are idempotent/transactional.
- **Concurrency test gate:** a test must reproduce the racing-commit scenario for INV-C2 (`EXP-007` per experiment plan).

## Alternatives

1. **Bare monotonic sequence/identity cursor.** Consumers read `WHERE seq > cursor ORDER BY seq LIMIT n` and advance the cursor. Simple and fast, but unsafe under MVCC: transaction A can allocate seq 1 and remain uncommitted while transaction B allocates seq 2, commits first, and a consumer advances the cursor past 2; when A commits, seq 1 is never seen (INV-C2). It also interacts badly with sequences that are non-transactional.
2. **Row-state claims by identity (`FOR UPDATE SKIP LOCKED` + lease + fencing) (selected for queues).** No global cursor exists: each row transitions pending → claimed → done/failed and is committed atomically with its effect. Concurrent workers do not block each other, and stale workers are fenced.
3. **Snapshot-horizon watermark for ordered streams (selected for ordered streams).** Track transaction visibility (`xmin`/snapshot horizon) and only advance a checkpoint past rows whose producing transactions are safely below `pg_snapshot_xmin(pg_current_snapshot())` for the consuming snapshot, so no uncommitted earlier transaction can appear behind the checkpoint. Requires careful long-transaction and xid-wrap monitoring.
4. **Single-writer ordered allocator per stream.** Serializes allocation/commit order so a cursor is safe. Simple conceptually, but limits write concurrency or requires an allocator bottleneck; acceptable as an optional stream design, not the general mechanism.
5. **`LISTEN/NOTIFY` as the queue transport.** Low latency but notifications are transient, not persisted, not transactional payload storage and lost on disconnect; rejected as durability.
6. **External broker (Kafka, Redis, RabbitMQ, NATS).** Strong streaming primitives, but adds a mandatory stateful dependency and splits transactional outbox/dedupe/tenant semantics; optional tier only under ADR-023.

## Research evidence

- PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` and locking clauses: https://www.postgresql.org/docs/18/sql-select.html#SQL-FOR-UPDATE-SHARE.
- PostgreSQL `NOTIFY`/`LISTEN` semantics and non-durability caveats: https://www.postgresql.org/docs/18/sql-notify.html.
- PostgreSQL transaction snapshots and snapshot information functions (`pg_current_snapshot`, `pg_snapshot_xmin`): https://www.postgresql.org/docs/18/functions-info.html and https://www.postgresql.org/docs/18/transaction-iso.html.
- Transactional outbox and idempotent consumer patterns as summarized in `docs/engineering/research/durable-execution.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/specifications/streaming-engine.md`, `specifications/workflow-engine.md`.
- Repository evidence: `CURRENT_STATE.md` §5–§6; `TECHNICAL_DEBT.md` TD-16, TD-17; `SYSTEM_INVARIANTS.md` INV-C2, INV-R2; `RISK_REGISTER.md` R-08.

## Experimental evidence

None executed in this research goal. `EXP-007` (concurrency/fencing validation) is required per the experiment plan: run the Tx A/Tx B out-of-order commit race, lease expiry/stale worker race, crash after local effect before commit, and notification-loss recovery against a live PostgreSQL 18 instance. No latency/throughput figures are claimed.

## Selected approach

Adopt a shared durable runtime built on PostgreSQL tables (`ops.*` design; legacy tables remain behind adapters):

- **Outbox:** any transaction that changes domain state also inserts outbox rows (topic/kind, aggregate key, payload/reference, availability time, tenant scope, dedupe/idempotency key). Consumers are notified by polling and optionally `NOTIFY`; outbox rows are the durable evidence.
- **Work queues (row-state claims):** rows carry state (`pending/claimed/succeeded/failed/dead`), `due_at`, attempts, `lease_id`, `lease_until`, `lease_owner` and a monotonic `fencing_token`. Claim uses `FOR UPDATE SKIP LOCKED` plus `due_at <= now()` and lease-expiry reclaim; completing/retrying/deleting work validates the fencing token and lease in the same `UPDATE`/transaction as the local effect. There is no global queue cursor.
- **Ordered streams (commit-order-safe checkpoints):** store producer transaction visibility (or derive it from row `xmin`) and only move a checkpoint over rows whose transactions are below the oldest active snapshot (`pg_snapshot_xmin(pg_current_snapshot())`), never over inferred sequence gaps. Newly committed rows below an already-advanced safe horizon are impossible by construction; any row not safe remains pending until visibility advances. The implementation is proven by the INV-C2 concurrency test. Where per-stream ordering is strict, a single-writer ordered allocator may be used instead.
- **Timers:** stored as tasks with `due_at` and indexed claim; ticks or wake-ups surface due rows. Wake-up is an optimization; periodic polling guarantee recovers lost notifications.
- **Checkpoints and effects:** for queues, marking work done/checkpoint and committing the local derived-state change is one transaction. For ordered streams, checkpoint update commits causally with processed state; crash between effect and commit causes safe replay with idempotent application.
- **Retries and dead letters:** bounded attempts with backoff; terminal failures and ambiguous external outcomes go to explicit dead-letter/manual-disposition states (ADR-013), never endless silent retry.
- **Tenant and role scope:** every row/task carries its tenant/deployment scope and is claimed under resource/admission budgets (ADR-014, ADR-019). Stale workers are rejected by fencing even if they wake after a pause.
- **`LISTEN/NOTIFY`:** emitted after commit only as a latency hint; a missed notification delays work until the next poll, never loses it.

## Rejected approaches and why

- **Bare sequence cursor:** demonstrably unsafe under concurrent commits (R-08); a faster-looking cursor that skips committed data violates INV-C2.
- **`NOTIFY` as durable payload transport:** transient by design and lost on disconnect/restart; it may only wake a poller.
- **One bespoke queue per subsystem:** current state, with inconsistent retry/fencing semantics and duplicated code; consolidated incrementally.
- **External broker as mandatory infrastructure:** violates ADR-001 and adds dual-write consistency between PostgreSQL and the broker unless complex outbox bridges are added; optional tier at most.
- **Advisory-lock/global-single-worker everywhere:** safe but needlessly serializes unrelated work; fencing plus row claims already prevents stale commits.

## Correctness implications

INV-C2 is enforced by design: queues never use a cursor, ordered streams advance only with a safe visibility horizon, and fencing tokens prevent stale workers from committing after lease expiry (INV-R2). Local effects and acknowledgements commit atomically, so crashes cause retries rather than lost or double-applied derived state. At-least-once delivery is explicit; consumers must be idempotent via keys/upserts. Long-running transactions delay watermark advancement rather than skipping data. Fencing failures fail loudly and are observable instead of silently overwriting newer state.

## Performance implications

`SKIP LOCKED` lets workers claim disjoint batches concurrently, but hot tables/indexes and outbox write amplification affect ingest and worker throughput. Batching claims and partitioning/archiving completed rows bound scan cost. Ordered streams trade some latency for safety: a long-running transaction holds the snapshot horizon and delays checkpoint advancement. `LISTEN/NOTIFY` cuts polling latency but is never required for throughput. The runtime adds a few small rows/updates per task; measurement against legacy queues is part of load/capacity gates, not assumed.

## Storage implications

Outbox, task, timer, history and checkpoint tables grow with work performed. Completion retention/archival, dedupe keys for idempotency, indexes for due-time/status and tenant scope must be budgeted and cleaned with retention/erasure policy. Claims update rows, creating dead tuples that autovacuum must reclaim; high-churn queues need appropriate fillfactor/vacuum settings. `LISTEN/NOTIFY` stores nothing durable. Consolidating queues removes duplicate infrastructure but not the underlying work rows.

## Operational implications

Each queue/stream exposes depth, oldest pending age, lease-expiry/fencing-rejection counts, retry rate and dead-letter state. Operators monitor long transactions and oldest snapshot xmin because they gate ordered-stream progress. Polling fallback must remain enabled even when notifications work. Migration bridges and dual-run adapters need drain checks. Worker readiness reflects successful recent processing for that role rather than all in-process ticks (ADR-014/021). Dead letters and ambiguous side effects require operator runbooks.

## Migration implications

Introduce `ops.*` primitives alongside legacy tables and route one subsystem at a time (import jobs, dirty users, journey signals, delivery/webhooks/connectors, deletion steps) through runtime traits. A bridge drains in-flight legacy rows into the new outbox/tasks and blocks new legacy writers during cutover. Freeze retry/lease/fencing tests; dual-run shadow consumers compare outcomes without side effects. Remove a legacy queue only after parity, no legacy writers, in-flight work drained or expired, and rollback exercised (ADR-022). Existing lease fencing columns can inform the shared task schema but are not copied blindly.

## Risks

- **R-08:** commit-order anomaly skips events; mitigated by row-state claims, snapshot-horizon protocol and required concurrency test.
- **R-07:** churn and lock contention pressure single PostgreSQL; batching/partitioning and capacity gates.
- **R-14:** unbounded claims or memory queues; bounded batches, timeouts and admission.
- **R-09:** retries duplicate external effects; handled by side-effect ledger, not this runtime alone.
- **R-10:** migration divergence/lost work; bridge drain and parity gates.
- **R-18:** runtime scope too large; incremental subsystem adoption.

## Reversal strategy

Every subsystem accesses runtime primitives through adapters/traits; legacy queue tables can continue serving a subsystem while the bridge reconciles both. New tables are additive, so a faulty rollout can route claims back to legacy code after pausing new consumers and reconciling in-flight leases. For ordered streams, falling back to row-state claims is safer than reverting to a bare cursor. Outbox rows are durable evidence and can be replayed idempotently; no canonical event data lives only in a queue.

## Remaining uncertainty / open questions

- Exact schema/indexing/partitioning for outbox and task tables and archive/retention horizons (OQ-02, OQ-19).
- Which consumer streams need strict global order versus per-key order versus unordered queues.
- Snapshot-horizon implementation details under xid wraparound and failover; primary-source/spec proof and stress test required.
- Notification wake-up deployment compatibility (poolers, replicas) and poll defaults.
- Retention of idempotency keys and dead-letter rows.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §7, §12, §13, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C2, INV-R2, INV-D1, INV-C3
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-007
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-07, R-08, R-09, R-10, R-14, R-18
- Related ADRs: [ADR-001](ADR-001-postgresql-sole-durable-substrate.md), [ADR-012](ADR-012-durable-workflow-execution.md), [ADR-013](ADR-013-unified-side-effect-ledger.md), [ADR-014](ADR-014-resource-management-roles.md)
- Specifications: `docs/engineering/specifications/streaming-engine.md`, `specifications/workflow-engine.md`, `specifications/consistency-model.md`
- Experiment record: `docs/engineering/benchmarks/experimental-results.md` (EXP-007 and concurrency tests pending)

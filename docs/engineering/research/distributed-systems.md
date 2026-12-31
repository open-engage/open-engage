# Distributed systems, scaling and resource management

Research date: 2026-12-31. Scope: progressive scaling modes, virtual shards, ownership
fencing, rebalancing and resource isolation. No scaling experiments were run in this goal;
numbers are **Modelled** / **Unresolved** and belong to `benchmarks/capacity-model.md`.
Aligns with ADR-014 (role processes and resource management), ADR-015 (progressive scaling,
virtual shards), ADR-001 (single PostgreSQL default), ADR-019 (tenancy),
`specifications/distributed-execution.md`, `specifications/resource-management.md`.

Primary sources: [PostgreSQL resource settings](https://www.postgresql.org/docs/18/runtime-config-resource.html),
[PostgreSQL connection settings](https://www.postgresql.org/docs/18/runtime-config-connection.html),
[PostgreSQL role connection limits](https://www.postgresql.org/docs/18/sql-createrole.html),
[PostgreSQL admin functions](https://www.postgresql.org/docs/18/functions-admin.html),
[PostgreSQL explicit locking](https://www.postgresql.org/docs/18/explicit-locking.html),
[PostgreSQL partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html),
[TiKV documentation](https://tikv.org/docs/),
[FoundationDB documentation](https://apple.github.io/foundationdb/),
[Kafka design](https://kafka.apache.org/documentation/#design).

## 1. Design principle: scale only when measured

`ARCHITECTURE.md` §15 and ADR-015 define progressive modes. The default install is one
process (or a few) and one PostgreSQL 18 cluster; sharding is optional and introduced only
when the single-instance envelope from `capacity-model.md` is exceeded (OQ-12). Every added
tier must preserve the mandatory dependency set: PostgreSQL 18 and the Rust binary.

Single-instance capacity levers, in order: fix write amplification (triggers/rollups,
indexes, batching), separate roles/pools, tune PostgreSQL (WAL/checkpoints, vacuum,
connection limits), vertical scaling, read replicas for read-only workloads, then virtual
shards/multiple databases. Object storage and extra clusters are advanced optional tiers
(ADR-023).

## 2. Progressive deployment modes

| Mode | Topology | What is possible | Limits / prerequisites |
| --- | --- | --- | --- |
| **1. Single app + single PostgreSQL** | One `openengage` process + one PostgreSQL cluster | Full platform: API, console, ingest, workers, compaction, analytics, search, segmentation, workflows | One shared process/pool by default; resource pressure shared; default install |
| **2. Multiple app nodes sharing PostgreSQL** | Several stateless HTTP nodes + workers using the same DB | HTTP scale-out; rolling deploys; HA on app nodes | Workers must coordinate with leases/fencing/advisory locks for single-writer tasks (partition maintenance, compaction); shared pool/connection budget; no in-memory-only dedupe or queues; `LISTEN/NOTIFY` wake-ups best-effort |
| **3. Role-separated processes** | Separate `api`, `worker`, `compaction`, `analytics` (and optionally `search`) processes on one or more hosts | Independent CPU/memory sizing, bounded pools/queues, quotas, can move roles to dedicated hosts | Still one PostgreSQL: shared WAL/checkpointer/IO/CPU and vacuum horizon; needs connection budget per role; role packaging/flags (ADR-014/016) |
| **4. Multiple PostgreSQL shards (virtual shards)** | Several PostgreSQL databases/clusters holding disjoint virtual shards; control-plane catalog routes | Tenant/customer partitioning beyond one cluster; hot-tenant isolation to a dedicated shard; read scale via per-shard replicas | No distributed transactions; single-shard ownership per tenant; rebalancing/migration tooling; scatter-gather for global analytics; operational complexity; only when capacity model requires |
| **5. Optional advanced storage tiers** | Object storage for cold blocks; read replicas; separate nodes for roles; optional extensions | Cheaper cold retention; read offload; physical isolation per role/tenant | Never mandatory; extra backup/restore and consistency paths; cold retrieval latency; extension portability (OQ-17) |

Mode 4 requires all of modes 1–3 to be healthy first: shards do not fix per-event write
amplification or a hot rollup row.

## 3. Virtual shards and placement

- **Virtual shards:** partition the key space into a fixed number of logical shards (e.g.,
  256 or 1024; the exact number is provisional). Each logical shard is assigned to exactly
  one physical database at a time. A logical shard can move between databases without
  changing the key→shard mapping, so routing is stable while placement changes. The number
  bounds placement granularity and future splits; too many shards multiply metadata and
  connection overhead, too few force coarse moves.
- **Partition keys:** where the product is one organization per deployment (ADR-019
  default), the deployment *is* the tenant and sharding applies only to hosted/shared mode
  or to partitioning a very large deployment by customer. In shared mode, partition by
  `tenant_id` first (all tenant data on one shard: identity merge, dedupe, segments,
  workflows remain single-shard transactions); optionally partition large tenants by
  `customer_id` only if customer-scoped transactional domains are split by design (requires
  global identity uniqueness and cross-customer operations like merges/audiences to be
  handled explicitly).
- **Shard routing:** a control-plane catalog maps `shard_id → db_id`, ownership epoch and
  state (`active|migrating|draining`). The app derives `shard_id = shard_for(tenant_id or
  customer_id)` (stable hash / rendezvous placement over logical shards), caches the
  mapping with a version, and refreshes on epoch mismatch or ownership rejection. Stale
  routing must fail closed; a request must never write to the wrong shard.
- **Consistent vs rendezvous hashing:** consistent hashing places keys on a ring with
  virtual nodes; adding/removing a node moves only adjacent ranges. Rendezvous (highest
  random weight, HRW) hashes `(key, node)` and picks the maximum score per node; it gives
  minimal key movement on membership change, deterministic routing without a ring data
  structure and simple weighting (multiple tokens per node). With virtual shards, use
  rendezvous hashing to place **logical shards** on physical databases, and hash
  tenant/customer → logical shard; migration then moves whole logical shards rather than
  individual keys. Both reduce reshuffling versus `hash(key) mod N`, which moves almost
  everything when N changes.
- **Reference data:** small shared reference tables (plans, provider catalogue, templates
  if global) are replicated/broadcast to each shard or read from a control store; never
  join arbitrary tables across shards.

## 4. Ownership fencing, rebalancing and migration

- **Ownership record:** each logical shard has an ownership epoch/fencing token in the
  control catalog and a mirrored check in the shard database. Every write transaction
  validates `(shard_id, expected_epoch)` against the ownership row (or a shard-local
  epoch table updated at cutover). An owner whose epoch is stale is rejected.
- **Migration protocol (sketch):** (1) mark shard `migrating`, stop routing new writes to
  the old owner (reads may continue or be paused); (2) copy a consistent snapshot of the
  shard database to the target (base backup/restore, `pg_dump`/COPY, or logical replication
  for online catch-up) while capturing changes; (3) catch up WAL/changes, verify counts and
  checksums; (4) atomically flip ownership epoch and catalog mapping in the control store;
  (5) new owner begins serving; old owner is fenced and its data is retained until
  verification then cleaned up. No dual writes; a crash at any step resumes idempotently.
- **Fencing tokens:** monotonic epochs incremented on each ownership change; all writes
  carry/validate the epoch in the same statement (compare-and-set) so a paused old owner
  cannot commit after cutover. Leases alone are insufficient under pauses/clock skew.
  Worker/task leases also use fencing tokens (`durable-execution.md`).
- **Rebalancing:** placement changes move whole logical shards in bounded batches,
  throttled so copy/verify does not starve ingest; migrations are resumable and observable
  (lag, bytes copied, verification). Avoid moving a shard that is currently a hot tenant
  without planning capacity on the target.
- **Hot tenant isolation:** in hosted mode a hot tenant's logical shards can be assigned to
  a dedicated database/node, or the tenant migrated there. In the default one-org-per-DB
  model, "hot tenant" means scaling the whole deployment: role separation, vertical
  resources, read replicas, fixing write amplification first. Constraints: a single
  tenant's transactional domain cannot be split across shards without redesigning identity
  uniqueness, dedupe and cross-customer operations; capacity model must show whether tenant
  isolation helps.

## 5. Distributed query coordination

- **Coordinator:** any app node can act as coordinator: parse/plan, resolve target shards,
  push down projection/predicate/time filters, dispatch subqueries with bounded
  concurrency, per-shard timeouts and cancellation, merge results within a memory/row
  budget.
- **Partial aggregation:** push `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` (sum+count), group-by
  partials per shard and merge at coordinator; top-K per shard + merge; distinct sets via
  bounded hash sets, sorted streams or Roaring bitmaps (sketches only when explicitly
  approximate). Do not pull raw rows for a global count when partial aggregates suffice.
- **Joins:** co-located joins (same shard key) push down. Dimension/small-table joins are
  broadcast or preloaded. Arbitrary cross-shard joins are not supported in the default
  design; if needed, materialize one side via explicit scatter/collect with hard limits or
  redesign the data placement.
- **Consistency:** each shard reads its own snapshot; there is no global snapshot across
  shards. Global analytics/rollups must tolerate per-shard skew and document freshness;
  transactional operations (identity merge, dedupe, workflow transitions, send ledger)
  remain single-shard because tenant ownership is single-shard.
- **Partial failure:** if one shard fails/times out, return an explicit partial/error
  result with the failed shard list; never silently return incomplete totals as if exact.
- **Cross-shard operations:** global erasure/export/import are coordinator sagas with
  per-shard idempotent steps and completion evidence; global rollups are per-shard
  projections + coordinator merge; tenant migration is a shard move. No cross-shard
  distributed transactions (ADR-015).

## 6. Resource management across roles and workloads

Workloads: ingestion (latency-sensitive, high write volume), search/segment building
(CPU/IO, memory for segments), analytics (CPU/memory-heavy, scans, spill), workflows and
delivery (timers, external calls, latency), segmentation (incremental evaluations, occasional
large scans), compaction (background CPU/IO/WAL), plus security/erasure/retention deadlines.
Controls (ADR-014):

- **Role processes and pools:** separate `api`, `worker`, `analytics`, `compaction` pools
  with explicit max connections, semaphores and memory budgets; PostgreSQL roles with
  connection limits per role ([role limits](https://www.postgresql.org/docs/18/sql-createrole.html),
  [connection settings](https://www.postgresql.org/docs/18/runtime-config-connection.html)).
  The all-in-one default still enforces bounded pools and queues.
- **CPU/memory admission:** bounded worker/thread pools and byte-bounded channels; a
  memory pool for analytics scans (DataFusion `MemoryPool`), cache budgets for Tantivy
  segments, decode limits; per-process CPU quotas/cgroups when roles are separate; in
  all-in-one, tokio blocking work is bounded so one role cannot consume all threads.
- **Database admission:** `statement_timeout`, `lock_timeout`, `idle_in_transaction_timeout`,
  per-role `work_mem`, bounded transaction chunks (≤250 fast-path chunk), no long-held
  snapshots; global admission gate for analytics/imports/compaction that rejects or queues
  with backpressure when ingest latency/connection budget is at risk
  ([resource settings](https://www.postgresql.org/docs/18/runtime-config-resource.html)).
- **Bounded queues and backpressure:** every queue is bounded in bytes/items (HTTP
  in-flight, task claims, projection work, compaction jobs, search builds); when full,
  propagate backpressure (429/`Retry-After` for ingest, defer low-priority work, pause
  compaction) rather than growing memory. Claim only what the worker can process.
- **Fair scheduling:** per-tenant weighted round-robin or concurrency caps (shared mode);
  priority classes: security/erasure/retention deadlines and ingest first, then delivery/
  workflow timers, segmentation, search/projections, analytics, compaction/backfill.
  Backfills and analytics are deferrable and cancellable; they must not starve ingest or
  timers. Weighted fair queues per tenant prevent one tenant's import/segment sweep from
  monopolizing workers.
- **Cancellation:** cancellation tokens propagated through HTTP → query → engine/scan;
  PostgreSQL query cancellation for the role's own connections
  ([admin functions](https://www.postgresql.org/docs/18/functions-admin.html)); DataFusion/
  DuckDB stream abort; cancellation checks between compaction blocks so work is resumable;
  stale workers fenced as above. Client disconnect cancels analytical queries when safe.
- **Priorities and preemption:** long analytics/compaction queries are cancelled or
  paused when ingest p95/pool waits or WAL lag cross thresholds; compaction checkpoints
  between windows; imports throttle; erasure/retention deadlines are never starved by
  analytics.

## 7. Separate connection pools are not physical isolation

Distinct pools/roles cap concurrent connections and make accounting possible, but all
sessions share one PostgreSQL instance:

- shared CPU, memory (`shared_buffers`, aggregate `work_mem`, temp buffers), disk I/O and
  WAL fsync latency, checkpointer/background writer, autovacuum, replication and temp
  files;
- a heavy analytics scan can evict shared buffers, fill temp disk, hold a snapshot that
  blocks vacuum (increasing bloat/WAL), or saturate WAL/IO even with a separate pool;
- pool separation cannot reserve CPU/IO or guarantee latency. Real isolation requires
  **role-separated processes on separate hosts** (CPU/memory/connection budgets), and full
  data isolation requires a **separate database/cluster** (shard/tenant or read replica for
  read-only work). Document this contention and rely on admission/limits + measured
  thresholds; do not claim physical isolation from pools alone.

## 8. What to measure before sharding (`capacity-model.md`)

- Single-cluster write envelope (events/s at p95 commit latency, WAL MB/s, checkpoint/vacuum
  overhead), read envelope for dashboards/segments/analytics, connection/queue saturation
  points, compaction and retention impact, restore time; then estimate added shard overhead
  (routing, scatter-gather, migration, cross-shard reporting) and choose the mode where
  the envelope is genuinely exceeded.

## Recommendation / unresolved questions

1. Stay on **mode 1** as the default and make modes 2–3 safe first (leases/fencing,
   bounded role pools/queues, timeout/cancel). Implement virtual-shard routing,
   rendezvous placement, ownership epochs and migration only when `capacity-model.md`
   requires mode 4 (ADR-015).
2. Use **single-shard ownership per tenant** (no cross-shard transactions), scatter-gather
   with partial aggregation for global analytics, explicit partial-failure reporting and
   coordinator sagas for cross-shard erasure/export. Document that per-shard snapshots are
   not a global snapshot.
3. Enforce resource admission, byte-bounded queues, priorities, fairness and cancellation
   across ingestion/search/analytics/workflows/segmentation/compaction; state clearly that
   separate pools are not physical isolation and rely on role processes/hosts for real
   isolation (ADR-014).
4. **Unresolved:** actual single-instance envelope and shard trigger (OQ-03/OQ-12); virtual
   shard count (256 vs 1024); tenant vs customer sharding key in hosted mode (OQ-01);
   migration mechanism (logical replication vs snapshot+WAL) and online-migration SLA;
   control-store placement/failure semantics; per-role connection/memory budget defaults;
   hot-tenant isolation procedure and pricing.

# Distributed execution specification

Status: **Recommended** (ADR-015; ADR-019 awaits owner approval). Scaling is progressive:
nothing here is required for the default single-instance deployment. Sharding is triggered
only when the measured single-instance envelope is exceeded, quantified in
`benchmarks/capacity-model.md` (historical artifact or harness removed; not current evidence) (CALCULATED/MODELLED, with
explicit measured gaps from `EXP-008`).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Purpose and scope

Define how the same codebase runs from one process to multiple shards: deployment modes,
virtual shards, placement, routing, ownership fencing, migration/rebalancing, hot-tenant
isolation, and bounded cross-shard operations.

Explicit non-goals (ADR-015, ADR-023):
- **No cross-shard transactions** and no distributed two-phase commit. Every aggregate
  (customer, journey run, segment snapshot, side-effect intent, erasure request, audit
  chain) has exactly one owning shard.
- No cross-shard joins or globally consistent snapshots; only scatter-gather with partial
  aggregation (§7).
- No active-active or multi-region deployment; one primary region, operator-managed
  replicas/backups (DR is [`failure-model.md`](failure-model.md) §RPO/RTO).
- No mandatory object storage, broker or search cluster (ADR-023).
- Sharding does not add per-request distributed locks or change the tenancy default
  (one org per database, ADR-019).

## 2. Progressive deployment modes

| Mode | Topology | When | Guarantees unchanged |
| --- | --- | --- | --- |
| **1** | One app + one PostgreSQL (default, full platform) | Default; capacity model within envelope | All invariants as single-node |
| **2** | Multiple stateless app nodes (`serve`) sharing PostgreSQL | HTTP throughput/HA; workers still single active via leases | Leases/fencing + advisory locks keep single-writer tasks safe; sessions/CSRF stateless via HMAC cookie |
| **3** | Role-separated processes: `serve` (api), `worker`, `compact`, `analytics` (+ optional `search` builder) | CPU/memory isolation and independent sizing | Role pools/admission per [`resource-management.md`](resource-management.md); same DB |
| **4** | Multiple PostgreSQL shards via virtual shards + shard router | Single primary exceeds measured write/storage envelope (capacity model) | Tenant/customer affinity, single-shard ownership, no cross-shard tx |
| **5** | Optional advanced tiers: read replicas for read-only analytics, object-storage cold blocks, per-shard roles | Cost/scale of history; read scaling | Cold blocks are immutable and checksum-verified; replicas are read-only with replay/watermark guard |

Modes 1–3 are code-selection (`OPENENGAGE_ROLE`/binaries), not schema forks. Mode 4 adds the
catalog and router; the same migrations run on every shard. Mode 5 is operator opt-in.

## 3. Virtual shard model

- Fixed logical shard count `S ∈ {256, 1024}` configured at cluster init; virtual shard id
  `v = hash64(key) % S` (or rendezvous against physical shard for the tenant).
- `coarse` key in shared multi-tenant mode = `tenant_id`; in deployment-scoped mode
  (single org) the tenant may optionally split by `customer_id` into `S` virtual shards so a
  single large org can spread across shards (§6 hot tenant). A shard is the **unit of
  placement and migration**, not necessarily one physical database: many virtual shards map
  to one physical shard initially.
- **Rendezvous (highest-random-weight) placement** chooses the physical shard for a virtual
  shard/tenant from candidates: minimal movement when adding/removing shards, deterministic
  from a seed, weight-aware (shard weight [A]). Hashing is a pure function in `domain` with
  fixed test vectors; changing hash inputs is a migration, never a code deploy.

```rust
// domain::shard (pure, no IO) — deterministic routing
pub fn virtual_shard(tenant: TenantId, customer: Option<CustomerId>, split: SplitMode, s: u32) -> u32 {
    match (split, customer) {
        (SplitMode::Tenant, _) => hash64(tenant.as_bytes()) as u32 % s,
        (SplitMode::Customer, Some(c)) => hash64_pair(tenant.as_bytes(), c.as_bytes()) as u32 % s,
        (SplitMode::Customer, None) => hash64(tenant.as_bytes()) as u32 % s, // directory sweeps
    }
}
pub fn place(vshard: u32, shards: &[(ShardId, u32 /*weight*/)], seed: u64) -> ShardId { /* rendezvous */ }
```

## 4. Catalog, ownership and fencing (design)

Catalog lives in a small control database (or the first shard in mode 4) and is mirrored
read-only into each shard for local fencing checks.

```sql
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE ops.physical_shards (
  shard_id      uuid PRIMARY KEY DEFAULT uuidv7(),
  name          text NOT NULL UNIQUE,
  dsn_ref       text NOT NULL,                 -- secret reference, never a raw password
  weight        integer NOT NULL DEFAULT 100 CHECK (weight > 0),
  state         text NOT NULL DEFAULT 'active'
                CHECK (state IN ('active','draining','migrating','read_only','retired')),
  schema_version text NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ops.virtual_shards (
  vshard_id     integer PRIMARY KEY CHECK (vshard_id >= 0),
  shard_id      uuid NOT NULL REFERENCES ops.physical_shards(shard_id),
  epoch         bigint NOT NULL DEFAULT 0,       -- incremented on every ownership change
  state         text NOT NULL DEFAULT 'active'
                CHECK (state IN ('active','migrating','retired')),
  updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ops.tenant_directory (
  tenant_id     uuid PRIMARY KEY,
  shard_id      uuid NOT NULL REFERENCES ops.physical_shards(shard_id),
  split_mode    text NOT NULL DEFAULT 'tenant' CHECK (split_mode IN ('tenant','customer')),
  vshard_set    integer[] NOT NULL,              -- virtual shards owned for this tenant
  home_shard    uuid NOT NULL,                   -- tenant-scoped aggregates live here
  epoch         bigint NOT NULL DEFAULT 0,
  state         text NOT NULL DEFAULT 'active' CHECK (state IN ('active','migrating','disabled')),
  updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Local mirror on each physical shard; mutated only by catalog applier, checked by writers.
CREATE TABLE ops.shard_ownership (
  vshard_id integer PRIMARY KEY,
  tenant_id uuid,
  epoch     bigint NOT NULL,
  owner     text NOT NULL,                       -- process/node id holding lease
  lease_until timestamptz NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ops.shard_migrations (
  migration_id  uuid PRIMARY KEY DEFAULT uuidv7(),
  tenant_id     uuid NOT NULL,
  vshard_id     integer,
  from_shard    uuid NOT NULL,
  to_shard      uuid NOT NULL,
  state         text NOT NULL DEFAULT 'planned'
                CHECK (state IN ('planned','copying','catching_up','dual_write','cutover_locked','cutover','verified','done','rolled_back','failed')),
  cursor        jsonb NOT NULL DEFAULT '{}',
  copy_started_at timestamptz,
  cutover_at    timestamptz,
  from_epoch    bigint NOT NULL,
  to_epoch      bigint NOT NULL DEFAULT 0,
  error         text,
  updated_at    timestamptz NOT NULL DEFAULT now()
);
```

**Fencing:** every write session sets `SET LOCAL openengage.shard_epoch = $epoch` and writes
go through storage helpers that verify the local mirror's epoch for the row's vshard in the
same transaction (`WHERE epoch = current_setting('openengage.shard_epoch')::bigint` on the
ownership join/guard); a stale router/worker rejects with `shard_ownership_stale` and
refreshes. Epoch increments atomically in the catalog on every ownership transition; two
owners can never hold the same vshard epoch. Background workers include tenant/vshard in
claims and use the same guard. Routing cache is invalidated by epoch bump via `LISTEN/NOTIFY`
with polling fallback (same pattern as [`streaming-engine.md`](streaming-engine.md)).

## 5. Routing

1. Requests resolve tenant (session/API key → tenant; default org in deployment-scoped mode).
2. Lookup `tenant_directory` (cached, epoch-tagged). If `split_mode=tenant`, all operations
   go to `home_shard` via the owning virtual shard. If `split_mode=customer`, customer-keyed
   operations route by `virtual_shard(tenant, customer)`; tenant-wide operations scatter
   across the tenant's vshard set.
3. Every repository call takes a `ShardHandle { shard_id, epoch, pool }`; there is no global
   pool that can accidentally write to the wrong shard. Cross-shard code paths are only the
   explicit scatter-gather APIs in §7.
4. Unknown tenant → `404`/problem detail, never a default shard; catalog unavailable →
   fail closed (`503`), never guess placement.
5. Single-writer maintenance tasks (compaction per window, retention per class, re-seal)
   include the shard/vshard in the job key and execute on the owning shard only.

## 6. Hot-tenant isolation

A tenant exceeding a threshold share of a shared shard's ingest, storage or worker time
(thresholds measured, `EXP-008`) is split: `split_mode` switches to `customer` (or the tenant
is assigned a dedicated physical shard). Dedicated shard provisioning is catalog-driven:
create shard, replicate schema, migrate vshards/tenant via §8, cut over. Isolation is
enforced by placement of the tenant's virtual shards onto disjoint physical shards; per-tenant
pools/admission caps from [`resource-management.md`](resource-management.md) remain in force
before split so a hot tenant cannot starve neighbors.

## 7. Cross-shard coordination

Only where a tenant is split by customer:
- **Queries/analytics/segmentation:** coordinator resolves shard set, sends bounded
  subqueries (row/byte limits per shard, timeouts), performs **partial aggregation** only
  for decomposable aggregates (count/sum/min/max, top-k merge, bitmap OR/AND where
  documented); non-decomposable operations (global ordering with offset, median/exact
  percentiles, cross-shard uniqueness) are either computed by a single-shard gather with
  documented limit or explicitly unsupported → error (INV-R4). Partial failures fail the
  query, never return a silently incomplete count.
- **Writes:** single-shard by construction; a workflow/side-effect intent, segment snapshot
  or erasure request is owned by the customer's or tenant's home shard; operations touching
  many customers create per-shard child tasks referenced by the parent (no atomic
  multi-shard state; completion is tracked and reported honestly).
- **Identity merge across shards** is forbidden: unmerged aliases are resolved to a
  canonical customer routed on the same shard; if a merge would cross shards it is rejected
  with an explicit error and relocation is required first (future work, tracked in
  `OPEN_QUESTIONS.md`).
- **Audit chain:** per-shard hash chain; the global audit verifier concatenates per-shard
  chains with shard id as chain anchor (no cross-shard total order claimed).
- **Erasure:** one request per owning shard; coordinator fans out child requests and tracks
  each; completion evidence is the per-shard evidence set, not a single transaction.

## 8. Migration and rebalancing

Algorithm (per tenant/vshard):

1. `planned`: catalog validates target capacity, disk headroom and schema compatibility;
   acquisition of admission lease. Target schema migrated first.
2. `copying`: consistent snapshot export of owned tables/rows by keyset cursor (block/log
   partitions copied via SQL or block files, checksummed). Cursor persisted; crash resumes
   from cursor, idempotent upserts by primary key.
3. `catching_up`: change stream catch-up. Mode 4 default is **copy + short dual-write**:
   cutover takes a brief write barrier for the tenant/vshard (writes return `503
   shard_migrating` or queue, bounded seconds-to-minutes [A]), drains remaining changes,
   verifies counts/checksums per table and block manifest digests.
4. `verified` → catalog increments `to_epoch`, flips directory, increments `from_epoch`
   (fences old owner), cuts over reads. Old shard retains a read-only tombstone for
   `migration_retention` before cleanup. Rollback before cutover restores previous state;
   after cutover old data is discarded only after verification.
5. Crash anywhere: job status + cursor persist; restart resumes; verification re-runs from
   scratch if needed; stale old-owner writes fail the epoch guard. Migration jobs are fenced
   leases (`resource-management.md`) and low-priority admitted; ingest SLO impact bounded by
   rate limits and barrier length (experiment-gated, `EXP-008`).

Dual-write, if used for large tenants with near-zero barrier, routes writes to both shards
under a migration id with idempotent apply on target; cutover flips after target catches up.
Dual-write is a migration-only mechanism, never a steady-state write path.

## 9. Role binaries and layout

`apps/openengage` exposes `serve`, `worker`, `compact`, `analytics` subcommands (same crate,
different role config; ADR-014/ADR-016). Mode 4 adds a thin `router` library inside
`storage` (not a separate service) plus an optional `shard-admin` CLI for catalog/migration
operations. No microservices; all shard connections are PostgreSQL only.

## 10. Configuration and observability

Config: `OPENENGAGE_DEPLOYMENT_MODE` (1–5), `OPENENGAGE_VIRTUAL_SHARDS` (256/1024),
`OPENENGAGE_SHARD_CATALOG_URL` (secret ref), `OPENENGAGE_SHARD_ROUTING_SEED`,
`OPENENGAGE_TENANT_SPLIT_MODE`, `OPENENGAGE_MIGRATION_RATE_BYTES_PER_SEC`,
`OPENENGAGE_MIGRATION_WRITE_BARRIER_SECONDS`, per-shard pool budgets. Invalid/unsupported
combinations fail startup.

Metrics: `openengage_shard_requests_total{shard,op}`, `openengage_shard_latency_seconds`,
`openengage_shard_routing_stale_total`, `openengage_shard_epoch{shard}`,
`openengage_migration_state{migration_id,state}`, `openengage_migration_copied_bytes`,
`openengage_migration_lag_bytes`, `openengage_migration_barrier_seconds`,
`openengage_cross_shard_partials_total{status}`, per-shard ingest/queue/disk health.
Logs/traces: tenant hashed id, vshard, shard, epoch, migration id; no PII. Alerts: stale
routing spikes, migration stuck/failed, epoch mismatch, shard disk headroom, partial query
failures.

## 11. When sharding is necessary

Single-instance limits are defined by `benchmarks/capacity-model.md` (historical artifact or harness removed; not current evidence):
ingest throughput (historical single-PG measured ~8.4k events/s at 1,124 B/event [H], not a
guarantee), 30-day log + blocks + indexes + WAL + compaction headroom, and analytics memory.
Sharding is justified only when measured production load approaches the modelled envelope
for two consecutive windows after compaction, retention, pool and indexing tuning, or when a
tenant needs physical isolation. Until then, modes 1–3 are the supported path. Exact
thresholds are outputs of `EXP-008`, not invented here.

## 12. Testing and acceptance

Required tests:

1. **Routing determinism:** fixed vectors for `virtual_shard`/`place`; same inputs always
   same shard; adding a shard moves only the minimal rendezvous set; tenant vs customer split
   routing matrix.
2. **Fencing:** two owners race an epoch bump; stale owner's write/commit fails the epoch
   guard in the same transaction; workers with stale cached directory cannot mutate;
   ownership lease expiry reclaim.
3. **Migration interruption:** kill copy at each phase (mid-copy, mid-catch-up, mid-verify,
   at cutover, after flip before cleanup); resume/verify/rollback behavior; no duplicate or
   lost rows; target checksums match; old owner fenced; reads never hit the wrong shard.
4. **Cross-shard partials:** decomposable aggregates correct; non-decomposable rejected
   explicitly; one shard failure fails query, never partial silent success; per-shard limits
   enforced.
5. **Hot tenant split:** end-to-end split test in CI (small shard set) preserving invariants.
6. **In-process chaos:** catalog unavailable → fail closed; epoch notify lost → polling
   fallback converges.

**Acceptance criteria:** modes 1–3 do not require the shard catalog; mode 4 routing is
deterministic and pure; ownership fencing is transactional; migrations are resumable,
verifiable and fence the old owner; cross-shard behavior and non-goals are explicit and
fail loudly; capacity-model thresholds and `EXP-008` gate any claim that sharding is needed.

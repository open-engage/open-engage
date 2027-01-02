# Durable streaming / execution primitives specification

Status: **Recommended** (ADR-007, ADR-012, ADR-013). Defines the shared PostgreSQL-backed
durable execution substrate: transactional outbox, task queue with leases/fencing/timers,
commit-order-safe checkpoint protocol, idempotency/receipt ledger and consumer adapters. Replaces
per-subsystem bespoke queues incrementally.

Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §7, [ADR-007](../adr/ADR-007-durable-consumption.md),
[ADR-012](../adr/ADR-012-durable-workflow-execution.md), [ADR-013](../adr/ADR-013-unified-side-effect-ledger.md),
[workflow-engine.md](workflow-engine.md), [integration-engine.md](integration-engine.md),
[resource-management.md](resource-management.md), [failure-model.md](failure-model.md),
[consistency-model.md](consistency-model.md), tasks `DUR-001`..`DUR-005`, `EXP-007`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities

- Provide **one** tested durable execution substrate on PostgreSQL for all asynchronous
  consumers: outbox rows, task claiming, lease expiry/reclaim, fencing tokens, timers,
  idempotency keys, retry/backoff, checkpoints and side-effect ledger semantics.
- **Not** customer-journey state machines ([workflow-engine.md](workflow-engine.md)),
  provider adapters ([integration-engine.md](integration-engine.md)), segment evaluation
  logic ([segmentation-engine.md](segmentation-engine.md)), or projection definitions
  ([analytics-engine.md](analytics-engine.md)). Those build on these primitives.

Current state [V]: patterns re-implemented per subsystem — `delivery.jobs`, `journeys.journey_signals`
(claim/lease), `segments.segment_dirty_users` (lease), `delivery.outbound_webhook_events`
(lease outbox), `delivery.connector_deliveries`, `identity.deletion_request_steps`,
`app.import_jobs`; six 1 s in-process ticks share one 20-connection pool. No sequence-based
offset cursors are used [V], but claim/fencing/retry semantics differ subtly (TD-16).

## 2. Core primitives and schema (design; names provisional)

### 2.1 Outbox (`ops.outbox`)

```sql
CREATE TABLE ops.outbox (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic          text NOT NULL,
    payload        jsonb NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    available_at   timestamptz NOT NULL DEFAULT now(),
    status         text NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending','claimed','processed','dead')),
    attempts       integer NOT NULL DEFAULT 0,
    lease_id       uuid,
    lease_until    timestamptz,
    fencing_token  bigint NOT NULL DEFAULT 0,
    processed_at   timestamptz,
    last_error     text,
    UNIQUE (topic, dedupe_key) -- optional idempotent producer key
);
```

- Produced in the **same transaction** as the domain write (event row, identity change,
  send ledger intent); no dual-write gap. Consumer handoff is at-least-once.
- Indexes: `(status, available_at)` partial for claim; `(topic, status)`; retention/cleanup
  index. Outbox is not a business ledger; processed rows purged per retention (OQ-19).

### 2.2 Tasks, leases, fencing (`ops.tasks`)

```sql
CREATE TABLE ops.tasks (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind           text NOT NULL,
    payload        jsonb NOT NULL DEFAULT '{}'::jsonb,
    dedupe_key     text,
    due_at         timestamptz NOT NULL DEFAULT now(),
    status         text NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending','claimed','done','cancelled','dead')),
    attempts       integer NOT NULL DEFAULT 0,
    max_attempts   integer NOT NULL DEFAULT 8,
    lease_id       uuid,
    lease_until    timestamptz,
    fencing_token  bigint NOT NULL DEFAULT 0,
    priority       smallint NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    last_error     text,
    UNIQUE (kind, dedupe_key)
);
CREATE INDEX ops_tasks_claim ON ops.tasks (kind, priority DESC, due_at)
    WHERE status = 'pending';
```

- **Claim:** `SELECT ... WHERE status='pending' AND due_at <= now() ORDER BY priority DESC,
  due_at FOR UPDATE SKIP LOCKED LIMIT $batch`; in the same statement set `status='claimed'`,
  new `lease_id`, `lease_until = now() + lease_ttl`, `fencing_token = fencing_token + 1`,
  `attempts = attempts + 1`. Returns lease id + fencing token.
- **Fencing rule (INV-R2):** every mutation by the worker includes `WHERE id=$1 AND
  lease_id=$2 AND fencing_token=$3 AND status='claimed'` (or a subquery/CTE validating the
  token in the same statement); 0 rows affected = stale lease, abort the attempt. A new claim
  after lease expiry increments the token; the old worker's token is permanently invalid.
- **Completion:** local effects + task state change + downstream outbox writes commit in one
  transaction with fencing predicate; on failure transient errors reschedule with
  `due_at = now() + backoff(attempts)` (deterministic backoff helper, cap), permanent/dead
  transitions recorded with error; max attempts → `dead` with visible metric/operator path.
- **Lease expiry sweep:** periodic `UPDATE ... SET status='pending', lease_id=NULL,
  lease_until=NULL WHERE status='claimed' AND lease_until < now()` (or claim query treats
  expired claims as reclaimable atomically via a subquery), token increment ensures old
  worker cannot commit. Sweep bounded/fenced.
- **Timers** are tasks with `due_at` (kind e.g. `timer.workflow`), or a dedicated `ops.timers`
  view; no separate scheduler service. Wake-up via `LISTEN/NOTIFY` is optimization only;
  polling/claim by due_at is authoritative.

### 2.3 Idempotency / receipt ledger

`ops.idempotency_keys (scope, key) → (request_hash, response/status, expires_at)` for API
idempotency (existing `app.idempotency_keys` [V] preserved/adapted) and
`ops.side_effect_attempts` / receipt ledger for external actions ([integration-engine.md](integration-engine.md)
owns the side-effect ledger; this spec defines primitive idempotency/ledger storage where shared).

## 3. Commit-order-safe checkpoints (DUR-002, EXP-007)

Problem (INV-C2): with a bare sequence/identity cursor, Tx A allocates sequence 1 and has not
committed; Tx B allocates 2 and commits; a consumer advancing a cursor to 2 would skip A
when A commits later. Sequence-based consumer offsets alone are therefore forbidden (ADR-023).

Two safe protocols are specified; both must be tested by `EXP-007`, and the implementation
selects per consumer kind (recorded in ADR-007):

### Protocol A — Row-state claims (queues/outbox/tasks)

- There is no global cursor. Each row is work; claim marks it `claimed` (lease/fencing) and
  a successful transaction marks it `processed`/`done` atomically with the **local effect
  and downstream outbox writes**.
- Consumers find work by `status = 'pending' AND available_at <= now()`, never by an offset.
- A late-committing producer row is simply pending when its transaction commits; it cannot be
  skipped because no watermark passed it. Ordering across producers is not promised unless
  the consumer's input itself is ordered by a single writer.
- Crash after local effect commit? The effect + state transition are in one transaction, so
  either both applied (processed) or neither (row pending/re-claimed with new token; the
  attempt counter/backoff observed). Idempotency keys make at-least-once redelivery safe for
  external side effects (ledger handles unknown outcomes).

### Protocol B — Snapshot-horizon watermark (ordered streams)

For consumers that must scan committed rows in a stable order (e.g. projection refresh from
the event log):

- Maintain `(stream, checkpoint_xmin/xid, checkpoint_time, ...)`; a run reads rows visible
  in a `REPEATABLE READ` snapshot and captures `pg_snapshot_xmin(pg_current_snapshot())` /
  `txid_snapshot_xip` at the same time.
- New checkpoint may advance only to a boundary whose rows are all visible in a snapshot
  taken **after** all transactions with lower xid have committed or aborted — i.e. below the
  snapshot's `xmin` horizon (`checkpoint <= pg_snapshot_xmin(snapshot)`); rows with
  `xmin >= horizon` are not skipped; they are processed in a later pass once visible.
- Processing effects and checkpoint update commit atomically or checkpoint advances only after
  effects commit; a crash replays at-least-once and effects are idempotent (upsert/projection
  idempotency).
- Alternative C (single-writer ordered allocator per stream) allowed only for streams with a
  proven single producer transaction; not general.

- Choice for event-driven ordered consumers (e.g. projections) is Protocol B + idempotent
  materialization; queue consumers use Protocol A. No component may use a bare sequence offset.
- `LISTEN/NOTIFY` only wakes workers (coalesced); missed notifications are recovered by the
  next poll/claim.

## 4. Interfaces (sketch)

```rust
#[async_trait]
pub trait TaskQueue {
    async fn enqueue(&self, tx: &mut PgTx, task: NewTask) -> Result<TaskId, RuntimeError>;
    async fn claim(&self, kind: &str, lease_ttl: Duration, limit: usize) -> Result<Vec<ClaimedTask>, RuntimeError>;
    async fn complete(&self, claim: &Lease, outcome: Completion) -> Result<CompleteOutcome, RuntimeError>; // checks fencing
    async fn fail(&self, claim: &Lease, err: Failure) -> Result<(), RuntimeError>;
    async fn extend(&self, claim: &Lease, ttl: Duration) -> Result<Lease, RuntimeError>;
}
pub struct Lease { pub task_id: i64, pub lease_id: uuid::Uuid, pub fencing_token: i64 }
pub trait CheckpointedStream {
    async fn read_visible(&self, cp: &Checkpoint, limit: usize) -> Result<Batch, RuntimeError>;
    async fn commit_checkpoint(&self, tx: &mut PgTx, next: Checkpoint, effects: Effects) -> Result<(), RuntimeError>;
}
```

Repository SQL lives in `storage`/new `durable` crate (ADR-016); consumers get typed
adapters (`DUR-003`..`DUR-005`).

## 5. Consumer adapters and legacy consolidation (DUR-003..005)

- **Segments dirty users (`DUR-003`):** ingestion enqueues dirty-user intents in the same
  transaction; worker claims/evaluates via durable task primitives with fencing; dedupe per
  (segment, customer) window; no lost dirty work; placement/claims tested under stale tokens.
- **Journeys:** signals/waiters/timers use durable task/timer primitives with fencing;
  bounded sweep cursors/fan-out and crash recovery are owned by `JourneyRuntimeAdapter`
  (`WF-002`); this path does not depend on generic WF-001.
- **Delivery, connectors, imports, privacy (`DUR-005`):** existing queues run on runtime
  primitives through adapter bridges; lease/fencing semantics equivalent or stronger;
  in-flight legacy rows drain through a bridge while new work uses primitives; rollback to
  legacy path documented behind flag; side-effect ledger integration per
  [integration-engine.md](integration-engine.md).

Drain bridge rules: cutover flag per subsystem; dual-claim forbidden (a row owned by either
legacy or new path, never both); old rows drained/expired before legacy code removal
([migration/legacy-removal.md](../migration/legacy-removal.md)).

## 6. Correctness invariants

- INV-C2 gap-free consumption (Protocols A/B above; concurrency test proves late lower-xid
  commit never skipped).
- INV-R2 fencing: stale lease cannot mutate state or emit side effects; token check same
  statement/transaction.
- INV-D3/atomicity: local effects + state transitions/outbox writes commit atomically.
- At-least-once delivery of queued work; duplicates handled by idempotent effects/ledger,
  never silently dropped; dead-letter/operator visibility (INV-R4 loud failure).
- Outbox rows are created only in the producing transaction (no dual writes).

## 7. Concurrency and failure behavior

- Multiple workers/nodes claim concurrently via `SKIP LOCKED`; no table-wide lock; claim
  batch bounded; long tasks extend leases or abort/requeue on expiry.
- Lease expiry reclaim increments fencing tokens atomically; clock skew considered via DB
  `now()` only (all lease timing server-side, never client clocks).
- Crash between external effect and completion leads to reclaim; side-effect ledger marks
  ambiguous outcome → manual review rather than blind retry ([integration-engine.md](integration-engine.md)).
- Deadlines/retention: processed outbox/tasks purged in bounded batches; never block claims.

## 8. Resource constraints

- Claim batch sizes, lease TTLs, max attempts, backoff caps, queue depth, payload sizes
  (`jsonb` payload bounded e.g. ≤64 KB; large payloads referenced by id) configurable per
  role; worker pools/queues bounded ([resource-management.md](resource-management.md));
  per-tenant fairness in claims (weighted/round-robin or tenant-aware index) (`RES-002`).
- `LISTEN` connection bounded; poll intervals configurable; no unbounded in-memory queues.

## 9. Security

- Task payloads must not contain raw PII/secrets; reference subject ids/vault keys instead.
- Tenant/org scoping on enqueue/claim/complete (optional shared mode tenant_id); a worker
  cannot claim another tenant's task when routed per tenant/shard (ADVISORY).
- Audit for operator actions (requeue/dead-letter disposition); no arbitrary SQL from payload.

## 10. Observability

Metrics per kind/topic: pending/claimed/dead counts, oldest due age, claim latency, attempts
histogram, lease expiries/reclaims, fencing rejections, retry backoff, dead letters, outbox
lag, checkpoint lag/horizon, notify wakeups vs polls. Readiness: worker heartbeat per role;
loud error when queue is stuck/dead letters exceed threshold. OBS-001 integration.

## 11. Migration requirements

- New tables via single versioned migration chain (ADR-017); no embedded DDL.
- Adapters (`DUR-003`..`DUR-005`) migrate each subsystem one at a time with flags, drain
  bridge and parity tests; legacy tables retained until drain and `LEG-002`.
- `EXP-007` runs before `DUR-002` implementation is accepted; chosen protocol recorded in
  ADR-007. Rollback per adapter = disable flag/stop new-path worker; legacy path resumes
  claiming remaining rows (dual-claim prohibited).

## 12. Test requirements

- Unit: backoff schedule, task state transitions, claim SQL with fencing predicate, lease
  extension, dedupe keys, checkpoint arithmetic.
- Integration (PG `testkit`): concurrent claims never double-process; stale worker commit
  rejected; lease expiry reclaim; crash after effect/commit; outbox atomic with domain write;
  dead-letter after max attempts; timer due ordering.
- **Interleaving/fault suite (`EXP-007`, `DUR-002`):** schedule Tx A (seq/xid lower) delayed
  commit and Tx B commit; assert watermark protocol never advances past A and A is processed
  when committed; abort case advances; stale-worker token rejection under lease expiry;
  concurrent projection refresh idempotency.
- Property: for random interleavings every committed row processed at-least-once with no
  skipped committed row; effects idempotent under replay.
- Failure: DB restart, connection loss, clock via DB now, cancellation; bounded retry/dead.
- Benchmark: claim throughput/latency, poll overhead, `LISTEN/NOTIFY` wake latency vs polling;
  no fabricated numbers; methodology in benchmarks/methodology.md (historical artifact or harness removed; not current evidence).

## 13. Acceptance criteria

- `DUR-001`: schema + repository for outbox/tasks/leases/fencing/timers; `SKIP LOCKED`
  claim, expiry reclaim, fencing check same statement; stale-worker integration tests pass.
- `DUR-002`: row-state claims and snapshot-horizon watermark implemented as documented;
  interleaving test proves lower-sequence late commit never skipped; checkpoint/effect
  atomicity tested for local effects.
- `DUR-003`/`DUR-004`/`DUR-005`: consumer adapters with fencing, replay, drain bridge and
  rollback documented; crash tests pass.
- `EXP-007`: interleavings demonstrate anomaly; both protocols pass stale-worker/fault tests;
  protocol choice recorded in ADR-007.

## 14. Open questions / dependencies

- OQ-11 durability settings; OQ-19 retention for outbox/tasks/ledgers; OQ-01 tenant scoping
  for claims. Exact protocol choice pending `EXP-007`; spec keeps both documented and
  forbids bare sequence offsets.

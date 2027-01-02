# Durable execution, outbox and downstream processing

Research date: 2026-12-31. Scope: PostgreSQL-backed durable execution primitives for jobs,
consumers and workflows; exact boundaries between commits, checkpoints and external side
effects. No new concurrency/load experiments were run in this goal. Aligns with ADR-007
(durable consumption), ADR-012 (workflow execution), ADR-013 (side-effect ledger), ADR-014
(resources), `specifications/streaming-engine.md`, `specifications/workflow-engine.md`.

> Historical research record. The generic WF-001 runtime designed here was implemented as a
> prototype and later removed from the first-release product because it had no product API or
> application caller. Customer Journeys remain active on the shared durable task/outbox
> primitives; the current boundary is documented in
> [`specifications/workflow-engine.md`](../specifications/workflow-engine.md).

Primary sources: [Temporal Workflows](https://docs.temporal.io/workflows),
[Temporal documentation](https://docs.temporal.io/),
[River documentation](https://riverqueue.com/docs),
[DBOS documentation](https://docs.dbos.dev/),
[Kafka design](https://kafka.apache.org/documentation/#design),
[PostgreSQL SELECT / SKIP LOCKED](https://www.postgresql.org/docs/18/sql-select.html),
[PostgreSQL NOTIFY](https://www.postgresql.org/docs/18/sql-notify.html),
[PostgreSQL explicit locking](https://www.postgresql.org/docs/18/explicit-locking.html),
[PostgreSQL snapshot functions](https://www.postgresql.org/docs/18/functions-info.html),
[PostgreSQL routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html),
[PostgreSQL protocol](https://www.postgresql.org/docs/18/protocol.html).

## 1. What exists in the repository (Verified)

- Leases/claims are implemented per subsystem: `segments.segment_dirty_users` (lease
  queue), `journeys.journey_signals` (outbox-like signals with leases/claims),
  `journeys.journey_waiters` (timer/event waits), `delivery.jobs`, `delivery.send_ledger`
  (state machine, provider idempotency, lease), `delivery.outbound_webhook_events` (lease
  outbox), `delivery.connector_deliveries`, `identity.deletion_request_steps` (durable
  saga), `app.import_jobs`; all run as in-process 1 s polling ticks sharing one pool.
- Delivery adapters already handle provider receipts and ambiguous acknowledgements in
  several places, with explicit operator dispositions, but semantics are per-subsystem
  rather than one runtime.
- Ingest inserts events + dedupe + journey signals + segment dirty rows + connector
  fan-out in the **same transaction**; `LISTEN/NOTIFY` is not used as a durable queue.
- XIDs are consumed per writing transaction; long transactions hold back vacuum and
  visibility horizons (see `postgresql-internals.md`).

## 2. Lessons from mature durable-execution systems

- **Temporal:** workflows are deterministic code whose state is reconstructed by replaying
  an append-only event history (workflow started, activity scheduled/completed, timer
  fired, signal received). Activities are retried with policies; timers and signals are
  durable; task queues dispatch work to workers; versioning uses patched/versioned
  workflow code so old histories replay deterministically; activities are at-least-once
  and must be idempotent ([Temporal Workflows](https://docs.temporal.io/workflows)).
- **River:** PostgreSQL-native job queue: jobs are rows enqueued in the same transaction as
  application changes; workers fetch with `FOR UPDATE SKIP LOCKED`; leases/rescue after
  worker failure; retries with backoff; unique/scheduled jobs ([River](https://riverqueue.com/docs)).
- **DBOS:** durable workflows and queues built on PostgreSQL: each step/checkpoint is
  persisted in the database; recovery resumes from the last checkpoint; workflows are
  idempotent and versioned ([DBOS](https://docs.dbos.dev/)).
- **Kafka:** a partitioned, ordered log with consumer groups; partitions are shard
  ownership units assigned to one consumer at a time in a group; offsets are committed by
  consumers, giving at-least-once delivery with replay from committed offsets; rebalances
  move partition ownership ([Kafka design](https://kafka.apache.org/documentation/#design)).
- **FoundationDB / TiKV / RocksDB:** FDB's strictly serializable transactions and
  versionstamps, TiKV's region ownership/Raft and RocksDB's WAL+LSM compaction are
  references for sharding, fencing and durable logs (`distributed-systems.md`); none is a
  mandatory dependency.

Open-Engage's workflows (journeys) are **declarative versioned definitions**, not
arbitrary user code. The runtime should be a deterministic state-machine interpreter over
those definitions with recorded history, not a general code sandbox. This makes
deterministic replay and versioning tractable while preserving product semantics
(re-entry, frequency caps, quiet hours, goal exits, exit-while-waiting).

## 3. PostgreSQL primitives

### Task table, leases and fencing tokens

Design shape (`ops.tasks`/workflow tasks): `id`, `kind`, `payload`, `state`
(`pending|leased|done|failed|dead`), `due_at`, `attempts`, `max_attempts`, `lease_id`,
`lease_until`, `fencing_token`, `idempotency_key`, `created_at`, `updated_at`.

- **Claim:** `UPDATE ... SET state='leased', lease_id=$worker, lease_until=now()+ttl,
  attempts=attempts+1, fencing_token=fencing_token+1 WHERE id IN (SELECT id FROM tasks
  WHERE state='pending' AND due_at <= now() ORDER BY due_at, id FOR UPDATE SKIP LOCKED
  LIMIT $n) RETURNING ...` ([SKIP LOCKED](https://www.postgresql.org/docs/18/sql-select.html)).
  Bounded batches; non-blocking for concurrent workers; ordered by due time/id where
  fairness allows.
- **Heartbeat:** worker extends `lease_until` while working, conditioned on `lease_id` and
  `fencing_token`; heartbeat loss stops work or lets another worker reclaim. Long work must
  be chunked so heartbeat and bounded transaction limits hold.
- **Fencing token:** monotonically incremented on every claim/ownership transfer; every
  state mutation validates `fencing_token` (and lease validity) **in the same SQL
  statement** as the write. A stale worker whose lease expired and was reclaimed cannot
  commit results, mark done, or publish a side effect intent under the old token. Lease
  expiry alone is not sufficient (clock/network races); fencing makes stale writes fail.
- **Retries:** attempts + exponential backoff with jitter, capped attempts; distinguish
  retryable (transient DB/network/5xx) from non-retryable (validation/4xx) and ambiguous
  external outcomes; poison messages go to dead/manual disposition, not infinite retry.
  Backoff is stored in `due_at` using database time, not in-process sleep.

### Transactional outbox

Domain transactions write outbox rows (aggregate/event id, kind, payload, created_at,
available_at, state) in the same commit as the state change. A dispatcher claims rows with
`SKIP LOCKED`/leases, performs local effects and marks the row done in the same
transaction; external publication is a separate side effect with a ledger. This removes
the dual-write problem (DB commit succeeds, queue publish fails) and gives at-least-once
delivery. Outbox rows are not the event store; they are work intents and can be cleaned up
after retention/acknowledgement.

### LISTEN/NOTIFY is wake-up only

`NOTIFY` delivers payloads to listening sessions at commit time, with no persistence,
no replay for disconnected listeners, no ordering guarantee across sessions and an ~8 KB
payload limit ([NOTIFY](https://www.postgresql.org/docs/18/sql-notify.html)). Use it to
wake workers sooner; the durable source of truth remains the task/outbox table, and workers
must still poll on reconnect/timer tick. Never encode work only in a notification.

## 4. Commit-order anomaly and safe consumer checkpoints

A PostgreSQL sequence is allocated before commit and is not transactional:

1. Transaction A calls `nextval` → 100, writes event A (or an outbox row), stays open.
2. Transaction B calls `nextval` → 101, writes event B, commits.
3. Consumer C sees B (seq 101) and commits a checkpoint "processed through 101".
4. A commits; event A (seq 100) is now visible **behind** the checkpoint and is never
   processed. Rollbacks leave gaps; sequence caches jump. **The gap is a visibility gap,
   not a missing row** — A's row appears later than a higher sequence number.

Checkpoint options (ADR-007):

- **Row-state claims (default for work queues):** each outbox/task row moves
  `pending → leased → done/failed` in the same transaction as the local effect. There is no
  global cursor; concurrent consumers can process rows in any commit order safely because
  claiming locks the row and completion is per-row. Clean up done rows later with
  retention. This is the River/DBOS/job-queue pattern.
- **Horizon-safe watermark (ordered streams):** record each row's inserting transaction id
  (`xmin`). `pg_snapshot_xmin(pg_current_snapshot())` returns the snapshot horizon: all
  XIDs below it are completed (committed or aborted), while any still-open transaction has
  an XID at or above it. A consumer may advance an ordered watermark only over the
  contiguous prefix of rows whose `xmin < horizon` (and that it has processed). The open
  transaction A above (XID below horizon) prevents B's row (higher XID) from advancing the
  watermark past 101 until A resolves; after A commits, both are visible and contiguous and
  the watermark can advance. Use the 64-bit snapshot/XID8 functions and refresh the
  horizon per transaction; compare `xmin`/horizon with wraparound-safe functions, not raw
  32-bit integers ([snapshot functions](https://www.postgresql.org/docs/18/functions-info.html)).
  Long-running transactions hold back the horizon and therefore consumer progress — bound
  them (`idle_in_transaction_timeout`, statement timeouts).
- **Single-writer per-stream allocator:** one writer serializes allocation/commit per
  stream (or commits allocation after visibility). Simple and correct for low-volume
  ordered streams, but a throughput bottleneck; not the default for ingest-scale queues.

Shard/consumer ownership uses a leases table (`consumer_name`, `shard_id`, `owner_id`,
`epoch`/fencing token, `lease_until`), checkpoint row (`consumer_name`, `shard_id`,
`epoch`, watermark or last row id) updated in the same transaction as derived effects.
After a crash, another worker claims ownership with a higher epoch after lease expiry and
resumes from the checkpoint; at-least-once replay of uncommitted rows is safe because
projections are idempotent. This mirrors Kafka consumer groups/partition ownership and
offset commits ([Kafka design](https://kafka.apache.org/documentation/#design)) without
running Kafka.

## 5. Atomicity between checkpoints and side effects

- **Local effects (same PostgreSQL database):** derived row update + checkpoint/outbox
  state transition + idempotency record commit in **one transaction**. Either all happen
  or none. Examples: projection upsert + consumer watermark; membership update + dirty
  queue ack; workflow transition + task/timer insert; send-ledger attempt + job state.
- **External side effects (email/SMS/push/webhook/partner API):** cannot join a PostgreSQL
  transaction. Use a **side-effect ledger** (ADR-013):
  1. durable intent row (unique idempotency key per logical step) committed with the
     domain transition;
  2. attempt row recorded before the network call, with claim lease/fencing;
  3. provider call with provider idempotency key where supported;
  4. receipt recorded: `accepted`, `processed`, `failed` (retryable/non-retryable) or
     `unknown` when the response is lost/timed out.
  The ledger state transition and any local checkpoint commit together; the provider call
  itself is the unavoidable non-atomic gap. On retry, reuse the idempotency key; never
  blind-retry an `unknown`/ambiguous outcome without provider reconciliation — route to
  operator disposition.
- **Idempotent activities:** every activity/consumer effect keyed by
  `(consumer/step, idempotency_key)` with a unique constraint or upsert so replay is
  harmless; effects must be commutative/upsert-style where possible. Provider receipts and
  callbacks are deduplicated by provider event id; callback ordering is not trusted.
- **Realistic provider guarantees:** most email/SMS/push/webhook providers offer
  at-least-once acceptance, optional idempotency keys for some endpoints, delayed/duplicate
  or out-of-order callbacks, and no distributed transaction or exactly-once guarantee.
  Verified provider capabilities are an open question (OQ-15); the runtime defaults to
  conservative `unknown` + manual review. End-to-end exactly-once is not promised; the
  contract is at-least-once with idempotent local effects and honest unknown outcomes.

## 6. Workflow runtime design (Temporal-inspired, PostgreSQL-backed)

- **Definitions and revisions:** immutable `workflow_defs` revisions (definition id +
  version); runs pin a revision. Edits create new revisions; existing runs continue on the
  pinned revision unless explicitly migrated. Journey tables migrate behind this runtime
  while preserving semantics (ADR-012/022).
- **Run state machine:** durable row per run (`run_id`, definition/version, current state,
  timers/waiters, input/output, epoch) with explicit allowed transitions (table/state-map
  dispatch, not boolean flags). Transitions are computed deterministically from the
  definition revision + recorded history inputs (event/time/signal ids, never raw
  wall-clock calls inside transition logic).
- **Append-only history:** one row per decision/event (`run_id`, seq, kind, payload,
  created_at, idempotency key) committed with the resulting state/task/timer changes.
  Replay recomputes state from the history to verify/warm state; determinism is enforced by
  making transition functions pure and recording all external inputs. Unknown/corrupt
  history fails closed for that run (quarantine), not silent guessing.
- **Durable timers and signals:** timer rows `(run_id, wait_id, due_at, state)` with an
  indexed due-time claim; signals (`journey_signals`) are durable rows with unique event
  id/signal key; a tick claims due timers/signals with leases; transition + timer/signal
  consumption + next task/timer insert commit together. Duplicate/early/late signals are
  coalesced or rejected according to definition semantics (re-entry, goals,
  exit-while-waiting). NOTIFY only reduces tick latency.
- **Versioning:** replay must work for every revision pinned by live runs; history event
  schemas are versioned and additive; changed transition semantics require a new revision
  (or a recorded patch marker in history), never editing old revision rows.
- **Scheduled fan-out:** paged snapshots with a resumable cursor, bounded pages, fencing
  and idempotent run creation; no full-list load into memory.
- **Task queues:** workflow activities (send, connector call, webhook) are tasks with
  leases/fencing and retries; queue classes/priorities and per-tenant fairness come from
  the shared runtime (ADR-014).

## 7. Downstream processing mapping

| Consumer | Trigger / source | Guarantee & key | Checkpoint / claim | Late/failure behaviour |
| --- | --- | --- | --- | --- |
| **Analytics projections/rollups** | Event outbox/stream; sealed blocks for rebuild | At-least-once; upsert keyed by projection + bucket + generation; freshness metadata | Consumer checkpoint row updated with projection upsert; or row-state outbox | Late events upsert affected buckets; rebuild from blocks; never use stale buckets for consent/eligibility (ADR-009) |
| **Search segment builder** | Sealed blocks/log window | At-least-once; idempotent segment id = (tenant, window, field schema, generation) | Manifest publish (build→ready→superseded) with checksum; old segments deleted after swap | Rebuild window on late events/erasure; search lag exposed; local cache invalidated by manifest |
| **Customer projections** | Event and identity outbox; rebuild from blocks | At-least-once; idempotency key `(event_id, projection_version)` or per-customer seq handling | Watermark/row claim committed with feature upsert | Identity merge/unmerge, late events rekey/update; full rebuild supported |
| **Segmentation dirty users** | Ingest/identity transaction writes dirty rows | Coalesced at-least-once; evaluation fenced by rule version + user epoch | Lease claim on `segment_dirty_users`; publish membership + epoch check | Late events/merges mark dirty; sweep handles window expiry; stale results rejected by epoch |
| **Workflows / journeys** | Event outbox/signals; timers; snapshot fan-out | Durable signals/timers with idempotency key; state transition + receipt committed together | Run state/history; task lease + fencing token; timer due index | Duplicate signal deduped; expired leases reclaimed; unknown external outcomes deferred to ledger |
| **Campaigns / delivery** | Journey transition / scheduled sends; side-effect ledger | At-least-once dispatch + provider idempotency where available; local send state idempotent | Send ledger intent/attempt/receipt; lease/fencing; suppression/consent checked at dispatch | Retry only retryable; ambiguous → unknown/manual disposition; callbacks deduped by provider id |
| **Integrations / connectors** | Connector flow outbox; partner APIs | At-least-once; per-delivery idempotency key; rate limits per provider | Connector delivery lease/fencing; remote reconciliation | Unknown outcome reviewed; audience sync/capi retries idempotent; provider limits respected |
| **Imports / erasure sagas** | `app.import_jobs`, `identity.deletion_request_steps` | Resumable idempotent steps; step records durable | Step state/checkpoint in same transaction as local effect; leases/fencing | Resume from last completed step; erasure rewrites blocks/search/projections and records evidence; retry-safe |

## 8. Failure model

| Failure | Behaviour | Invariant preserved |
| --- | --- | --- |
| Worker crash mid-task | Lease expires; another worker reclaims with higher fencing token; stale worker's later writes rejected | No lost task; no stale commit |
| PostgreSQL crash | WAL recovery rolls back uncommitted txns; committed outbox/tasks/checkpoints survive; leases expire | Acknowledged commits durable; at-least-once redelivery |
| Duplicate delivery/replay | Idempotency key/upsert; projection/CRM/send ledger dedupes | Effects occur once where local key exists; at-least-once otherwise |
| Ambiguous external outcome | Ledger marks `unknown`; no blind retry; operator disposition/reconciliation | No double send where provider/idempotency fails; honest state |
| Expired lease + stale worker | Fencing token check fails on mutation | Split-brain writes blocked |
| Poison message | Attempts exhausted → dead/manual disposition | Queue progress; visibility of failure |
| Clock skew | Timers use DB `now()` and due_at; lease times DB-side where possible | Deterministic ordering of due work |
| Long transaction/snapshot | Bounded chunks, statement/idle-in-transaction timeouts | Vacuum/horizon not pinned; consumer watermarks advance |

## 9. Observability and tests

Metrics: oldest pending age per queue/consumer, claim latency, lease expiry/reclaim count,
retry count by class, unknown-outcome count, checkpoint lag/watermark age, duplicate
suppression count, timer lateness, workflow replay failures. Tests must include: concurrent
claims (no double lease), expired lease + stale worker fencing, crash between local effect
and external call, duplicate signal/timer, sequence commit-order anomaly test (txn A/B
interleaving with watermark), `LISTEN/NOTIFY` loss/reconnect, idempotent replay of every
consumer, and bounded memory/connections under backlog.

## Recommendation / unresolved questions

1. Build one **PostgreSQL-backed durable runtime**: transactional outbox, task table with
   leases/heartbeats/fencing tokens, row-state claims for work queues, horizon-safe
   watermarks for ordered streams, durable timers/signals and an append-only workflow
   history with deterministic replay. Retire per-subsystem bespoke queues incrementally
   behind compatibility adapters (ADR-007/012).
2. Treat `LISTEN/NOTIFY` strictly as a **wake-up hint**; poll durable tables as the source
   of truth. Never use a bare sequence as a committed checkpoint; prove the horizon
   watermark and claim logic with a concurrency/fault-injection test.
3. Route every external side effect through the **side-effect ledger** with idempotency
   keys, attempt/receipt recording and manual disposition for unknown outcomes; promise
   at-least-once + idempotent effects, never end-to-end exactly-once (ADR-013, OQ-15).
4. **Unresolved:** final task/outbox table partitioning and retention; whether workflow
   state machines need a generic scripting layer or only declarative journey definitions;
   handler concurrency/fairness limits per role (`resource-management.md`); provider
   idempotency capability matrix (OQ-15); watermark performance/lock behaviour at scale;
   replay/version migration policy for in-flight long-running journeys; timer precision
   SLOs.

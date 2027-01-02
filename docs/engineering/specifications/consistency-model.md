# Consistency model specification

Status: **Recommended**. States exactly what each API, query and consumer can observe. It
shares invariants with [`SYSTEM_INVARIANTS.md`](../SYSTEM_INVARIANTS.md) (INV-D1–D3,
INV-C1–C5, INV-I1–I4); storage representations are defined in
[`storage-engine.md`](storage-engine.md) and [`storage-format.md`](storage-format.md),
durable consumption in [`streaming-engine.md`](streaming-engine.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]** calculated,
**[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Purpose, guarantees and non-goals

The system is **strongly consistent on a single PostgreSQL primary for committed state**
(READ COMMITTED plus explicit constraints/locks) and **eventually consistent for derived
representations** (blocks, search segments, projections, rollups, caches), each with an
explicit freshness watermark. There is no distributed consensus, no cross-shard snapshot and
no global exactly-once ingestion or delivery (see §8 and SYSTEM_INVARIANTS non-invariants).

**Global ordering claim:** only per-shard transaction commit order and per-aggregate
monotonic versions are promised. No global sequence order, no wall-clock causal ordering, no
cross-entity atomicity beyond one PostgreSQL transaction.

## 2. Isolation level and transaction boundaries

- Default isolation: PostgreSQL **READ COMMITTED** [V]. Each statement sees a snapshot at
  statement start; read-modify-write sequences must use explicit locking or single-statement
  conditional updates.
- `REPEATABLE READ READ ONLY` is required where multiple `SELECT`s must agree: block/manifest
  reads (manifest + block rows + stats), segment read + manifest, export snapshot, retention
  candidate listing → job creation, analytics query across metadata + blocks, migration copy
  consistency boundary. Serialization failures are retried with bounded attempts and
  jittered backoff.
- **Explicit patterns for READ COMMITTED:**
  - counter/state transitions: single `UPDATE ... WHERE version = $v` (CAS) or row lock
    `SELECT ... FOR UPDATE`; never read-then-write without lock.
  - leases/fencing: claim updates include `lease_id`/`fencing_token` in the `WHERE` clause;
    commit succeeds only if the row still matches (INV-R2).
  - uniqueness: database constraints (`PRIMARY KEY`, partial unique indexes, dedupe
    uniqueness) are authoritative; application checks are advisory only.
  - audit chain: `pg_advisory_xact_lock(hashtextextended('app.audit_log',0))` serializes
    appends inside the transaction [V].
  - append-only dedupe/outbox: `INSERT ... ON CONFLICT DO NOTHING` plus returning rows tells
    the caller whether it was a duplicate.
- **Transaction boundaries:** one HTTP write = one transaction unless an idempotency ledger
  entry or outbox intent must commit with it (same transaction). No transaction spans a
  network/provider call, file write, block encode, or multi-step background saga. Long work
  uses durable jobs with per-batch transactions (`compaction.md`, `retention.md`,
  `customer-erasure.md`, `resource-management.md`).
- Failure to commit acknowledges nothing: INV-D1 means the receipt is returned only after
  `COMMIT` succeeds (`synchronous_commit = on` [V default]); commit error is an explicit 5xx.

## 3. Visibility model for the hybrid log + blocks

Event data lives in an append log (`events.event_log`, including recently compacted rows
until cleanup) and immutable blocks referenced by `events.block_manifest`. Correctness
requires readers to see each accepted event exactly once regardless of compaction state:

**Visibility rule (read path):** in one `REPEATABLE READ READ ONLY` snapshot, read:
1. the visible manifest revision and its block ids (plus stats) — committed atomically
   (INV-D2);
2. all log rows matching the query with `compacted_seq IS NULL` (uncompacted) **or** whose
   `event_id` is not present in a visible block;
3. union/dedupe by `event_id` (canonical event id; one row per accepted event per window);
   prefer the block copy when both exist; report a reconciliation error if payloads differ.

Because compaction commits manifest visibility before marking/deleting source log rows
([`compaction.md`](compaction.md) §5.1), a reader either sees the log row with the old
manifest (no block) or the block with a stale log copy (deduped) or the block alone — never
zero copies and never two counted copies. Re-seal swaps manifest generations atomically; the
old generation is invisible after the swap (and readers holding the old snapshot keep a
consistent old view until it ends). Retention retires blocks in the manifest before deleting
bytes ([`retention.md`](retention.md) §6.1), so a window disappears only as a whole policy
event. Erasure rewrites publish a new manifest generation excluding the subject
([`customer-erasure.md`](customer-erasure.md) §5.1) so a reader never sees the erased row in
the post-erasure generation.

**Freshness/watermark:** each derived representation publishes `(source_watermark,
built_at, generation)` in its manifest or projection metadata. Consumers compare their
required watermark; queries may request `min_freshness` and receive either fresh results or
an explicit staleness metadata field (`stale: true`, `source_watermark`), never silently
stale data.

## 4. Commit-order anomaly and consumer checkpoints (INV-C2)

Allocating `bigserial`/sequence ids does **not** give commit order: Tx A allocates seq 1, Tx
B allocates seq 2 and commits first; a consumer checkpointing max(seq) would skip A.
Rules:

- Consumers never checkpoint a bare sequence/allocation value. They claim **row state**
  (`FOR UPDATE SKIP LOCKED`, mark processed in the same transaction as the downstream effect
  or checkpoint) or use a **snapshot-horizon watermark** (oldest `xmin`/commit watermark safe
  to advance) defined in [`streaming-engine.md`](streaming-engine.md).
- For the event log, the compaction cutoff is the maximum committed visible value in the
  manifest transaction and readers never skip `compacted_seq IS NULL` rows
  ([`compaction.md`](compaction.md) §3), so an uncommitted lower allocation can never be
  hidden by a higher committed cutoff.
- Compaction/retention/erasure are not consumers of a cursor; they act on windows and
  manifests under locks, not on sequence progress.
- Test invariant: concurrent Tx A (earlier seq, later commit) and Tx B (later seq, earlier
  commit); consumer must process both before advancing (SYSTEM_INVARIANTS INV-C2 test).

## 5. Consistency per subsystem

| Subsystem | Guarantee | Mechanism | Freshness / staleness | Owner spec |
| --- | --- | --- | --- | --- |
| Ingest single/batch | Acknowledged ⇒ committed (INV-D1); read-your-writes on same primary immediately after ack; duplicates within dedupe window (24 h default [V]) return duplicate receipt and create no new event/side effect (INV-C1) | Single tx insert; `event_id` uniqueness + dedupe window; receipt after commit | Immediate (strong on primary) | `ingestion-engine.md` |
| Event reads (API/dashboard) | Read-your-writes; union rule §3; no lost/duplicated events across compaction | Snapshot + manifest + log union dedupe | Strong on primary; replica reads (mode 5) bounded by replay watermark | `storage-engine.md` |
| Identity/profile | Read-your-writes; merge transaction updates identifiers/events/projections atomically for hot tables; provenance recorded (INV-I1); merge is serialized per identity group (`advisory_xact_lock` on canonical/related ids) | Tx + unique identifiers + locks | Hot tables strong; derived projections eventual | `customer-identity.md` |
| Segments | Rule versioning immutable; evaluation snapshot reports `rule_version`, `evaluated_at`, `source_watermark`; incremental results eventual; preview side-effect-free bounded; membership moves recorded | Dirty-user workers fenced by epoch; snapshots swap by version | Eventual; staleness = watermark lag; bounded by SLO/experiment | `segmentation-engine.md` |
| Customer journeys | Deterministic transitions (INV-C5); a run's transition and emitted side-effect intents commit atomically; timers fire at-least-once with idempotency; signals deduped by id | Journey row lock + domain state + outbox; versioned journey revisions | Strong per-run; delivery via outbox eventual | `workflow-engine.md` |
| Delivery / connectors | At-least-once with idempotency key; consent/suppression read at dispatch time (INV-C4); ambiguous outcome recorded `unknown`/needs review never blind retried (INV-C3) | Side-effect ledger intent → attempt → receipt; dispatch tx re-checks suppression | Eventual; no end-to-end exactly-once claim | `integration-engine.md` |
| Search | Index derived; visible after segment manifest swap; queries report index watermark; erased subject absent after erasure boundary | Immutable segments + manifest; explicit unsupported-field errors (INV-R4) | Eventual; staleness = index lag | `search-engine.md` |
| Analytics/projections | Derived, rebuildable; each result carries watermark/as-of; non-decomposable ops explicit; block checksum failure fails query | Incremental refresh + rebuild from canonical blocks; projection metadata | Eventual; staleness exposed | `analytics-engine.md` |
| Erasure | Key destroyed ≤ 60 s; hot tables ≤ 5 min; blocks/search/projections/exports within completion boundary; tombstone blocks re-introduction | Durable saga + tombstones + manifest rewrites + canary evidence (INV-I3) | Mixed by representation, bounded per step | `customer-erasure.md` |
| Retention | Expired data removed only past policy; active windows/canonical data guarded; manifest retire before bytes | Durable jobs + validation | Policy-driven | `retention.md` |
| Compaction | Multiset preserved (INV-D3); block visible only after manifest commit (INV-D2) | Manifest transaction; cleanup idempotent | Background; lag metric | `compaction.md` |
| Exports | Snapshot at job start (`REPEATABLE READ`), watermark recorded; erased subjects excluded | Export job snapshot + manifest | Point-in-time as-of | `analytics-engine.md`, `customer-erasure.md` |
| Audit | Append chain integrity (INV-I4); latest write visible to next tx; retention trimming allowed leading gap | Advisory xact lock + hash chain | Strong on primary | `security-model.md` |

## 6. Read-after-write paths

- HTTP write → subsequent read on the same primary sees the commit (including in-flight
  worker effects only if they committed). Caches must not serve pre-write values: keys are
  invalidated after commit (bump entity version/schema epoch) and cache entries are
  version-tagged; a cache miss falls through to SQL.
- Auth/authz caches (session HMAC verified stateless; API key lookup/role/scopes cached with
  short TTL + invalidation on key/role/scope mutation) treat revocation as bounded by TTL;
  security-relevant mutations bump an auth epoch and purge cache in the same process.
- Cross-process cache invalidation uses `LISTEN/NOTIFY` wake-up plus version checks/polling
  fallback; never rely on NOTIFY alone (it is lossy under reconnect).
- Front-end/API clients get `ETag`/version or explicit watermark when a derived view is
  eventual, so "read your write" is not falsely implied for search/analytics.
- Replica reads (mode 5) are only allowed for explicitly read-only endpoints and only when
  replica replay watermark ≥ required watermark; otherwise route to primary or return stale
  metadata, never silently stale on a read-your-writes path.

## 7. Idempotency semantics

- **Ingest:** dedupe key = `event_id` (+ `message_id` when present) within the dedupe window;
  replayed identical content returns duplicate; same key with different content is a conflict
  (explicit error, not overwrite). Ingest owns its durable dedupe transaction.
- **Generic HTTP writes:** PostgreSQL reservations serialize concurrent requests that reuse
  an `Idempotency-Key`; completed status/body responses are retained for 24 hours. An
  in-flight reservation expires after five minutes. Reservation and handler mutation are
  separate transactions, so process loss after a committed mutation and before replay
  completion can allow a same-key retry to execute again after the lease. This path does
  not promise transactional exactly-once behavior.
- **Internal requests/tasks:** unique constraint on logical key (`(request_id, step_name)`,
  `(kind, window, tenant, level)`, `(work_class, tenant, holder)`); replay is a no-op with
  stored result.
- **Side effects:** idempotency key per intent (`message_id` or explicit key) sent to
  providers where supported; ambiguity never auto-retried (ADR-013).
- **Erasure/import/migration/compaction/retention:** idempotent steps/targets/cursors as
  defined in their specs; re-running completed work changes nothing.
- **Exactly-once boundary statement:** *domain-owned ingest dedupe and durable side-effect
  intent constraints prevent a second accepted row for a matching key on the primary.*
  External effects remain at-least-once with provider idempotency where available. Generic
  HTTP replay storage does not atomically cover handler mutations, and there is no global
  exactly-once guarantee beyond the stated domain transaction boundaries.

## 8. Conflict handling

- **Duplicate ingest with different payload:** return `409 conflict`/problem detail naming
  the conflicting key; no second row.
- **Concurrent updates to the same aggregate** (profile, journey run, segment rule,
  assignment): version/CAS check; loser gets `409`/retry with refreshed state; internal
  workers retry bounded with backoff.
- **Identity merge vs write:** merge locks the merge group; concurrent updates resolve
  inside the lock or retry; merge into erased subject refused.
- **Workflow signal/delivery race:** suppression/consent re-check at dispatch; if consent
  revoked before dispatch the send is suppressed (INV-C4), recording the winning state.
- **Erasure vs ingestion/compaction:** subject advisory lock + tombstones; window advisory
  lock + compaction `blocked_erasure`; manifest CAS (see `customer-erasure.md` §6).
- **Stale worker writes:** fenced (INV-R2), always fail closed.
- **Conflicting retention/segment rule change:** bidirectional validation against current
  retention floor and active segment windows (`retention.md` §5).
- **Replica/derived conflict:** derived state is rebuilt from canonical; canonical wins; a
  rebuild publishes a new generation/watermark; old generations are retired, never patched.

## 9. Guarantee table by API surface

| API surface | Consistency | Idempotency | Staleness exposed |
| --- | --- | --- | --- |
| Single/batch ingest | Read-your-writes after ack; dedupe window | `event_id`/`message_id` + `Idempotency-Key` | n/a |
| Profile/identity read/write | Strong on primary | Keyed mutations via middleware | n/a |
| Event/profile search | Eventual (index watermark) | n/a | watermark/stale flag |
| Segment evaluate/preview | Snapshot as-of; preview side-effect-free | Rule version; eval requests keyed | evaluated_at/watermark |
| Segment snapshot/list read | Membership as of snapshot version | n/a | version |
| Journey run / workflow commands | Strong per run; side effects eventual | Command id/signal id | run version |
| Delivery/send | Intent commit strong; provider outcome eventual | `message_id`/idempotency key | ledger status; receipt/unknown |
| Analytics query | Eventual / point-in-time as-of | n/a | watermark/as-of |
| Export create/read | Point-in-time snapshot; file eventual | Job id + Idempotency-Key | manifest/watermark |
| Erasure request/status | Strong request state; effect bounded per step | One open request per user | step boundaries in status |
| Retention run (dry-run/execute) | Strong job state; effect background | `(class, window, dry_run)` unique | job status |
| Connector config/ops | Strong on primary | Keyed mutations | n/a |

## 10. Tests

1. **Read-your-writes:** ingest ack then immediate read (profile, event query) sees event;
   kill after commit before response; event exists (INV-D1).
2. **Union/dedupe across compaction:** reader during seal/manifest swap/cleanup/reseal sees
   each event exactly once (property test with random events + injected crash points).
3. **Commit-order anomaly:** concurrent transactions allocate earlier/later sequence, commit
   in reverse; consumer (row-state and watermark variants) processes both before advancing.
4. **Dedupe window boundary:** replay within window → duplicate; after expiry is possible and
   documented; conflicting content → conflict error.
5. **READ COMMITTED CAS:** concurrent state transitions without locks are caught by tests
   that force interleavings; with locks/fencing exactly one wins.
6. **Derived staleness:** search/analytics result before refresh reports stale watermark;
   after refresh reports fresh; failure to build returns explicit error, never empty success.
7. **Cache invalidation:** revoke key/role, mutation on another process; read sees update
   within documented TTL/epoch, never serves pre-write value on read-your-writes path.
8. **Erasure visibility:** read after erasure completion generation never returns subject
   rows; concurrent reader with old snapshot is consistent old view, not mixed.
9. **Conflict matrix:** duplicate ingest diff payload, concurrent profile/journey updates,
   merge-into-erased, stale worker commit — each produces the specified explicit outcome.

## 11. Limitations

- No cross-shard snapshot consistency; scatter-gather reports per-shard watermarks and may
  fail explicitly (`distributed-execution.md` §7).
- No inference from wall clocks; `occurred_at` is event-supplied metadata, not ordering.
- Audit chain is per shard in mode 4; no global total order across shards.
- Exactly-once is bounded as stated in §7; providers vary.
- Freshness SLOs are experiment-gated (`EXP-007`/`EXP-008`) and reported, not promised as
  sub-second.

# System invariants

Formal statements the reconstructed infrastructure must preserve. Each invariant names how
it is enforced and how it is tested. Invariants marked **[current]** are already true in the
existing implementation; **[target]** must become true in the new infrastructure.

## Durability and acknowledgement

- **INV-D1 [current/target] — Acknowledged event durability.** An event is acknowledged as
  accepted only after the PostgreSQL transaction that inserts its canonical record has
  committed, under `synchronous_commit = on` (or an explicitly documented operator setting
  with a documented durability boundary). Rejected records, duplicates and schema
  violations are never counted as accepted.
  *Enforcement:* ingest handler returns receipt after commit; no fire-and-forget.
  *Test:* kill app after commit-before-response and after response; restart; event exists.
- **INV-D2 [target] — Block commitment atomicity.** A columnar block becomes readable only
  after its bytes, checksum and manifest entry are committed. A crash at any point leaves
  either the previous manifest state (block invisible) or the new state (block visible and
  complete). Deleting source log rows happens only after block visibility commit.
  *Test:* fault injection at every transition; checksum verification on read.
- **INV-D3 [target] — No silent loss on compaction/retention/erasure.** Compaction preserves
  exactly the logical event multiset (one row per accepted event_id) in the compacted window.
  Retention removes only data past its documented retention policy. Erasure removes only the
  erased subject's data and never other subjects'.
  *Test:* row-count + checksum reconciliation per block/window; property tests with random
  event sets.

## Correctness and ordering

- **INV-C1 [current] — Deduplication within a bounded window.** `event_id` (and `message_id`
  when present) are unique within the dedupe window (24 h default). Retries within the window
  return duplicates and create no second event/side effect. Outside the window duplicates are
  possible; the system must not claim global exactly-once.
  *Test:* replay same batch across retries, window expiry boundary, content-hash mismatch.
- **INV-C2 [target] — Consumer progress cannot skip or commit past uncommitted work.** A
  consumer checkpoint is advanced only in the same transaction as (or causally after) the
  committed processing of every item up to that checkpoint. Sequence allocation must not
  create gaps caused by commit-order anomaly (a transaction with a lower sequence committing
  after a higher sequence was checkpointed is forbidden or must be made visible through a
  safe watermark).
  *Test:* concurrency test: Tx A allocates seq 1, Tx B allocates seq 2 and commits first;
  consumer must not skip A. Fencing: stale worker cannot commit after lease loss.
- **INV-C3 [current/target] — External side effects are at-least-once with idempotency and
  outcome classification.** Every external call has a durable intent record and idempotency
  key; an ambiguous provider outcome (timeout after send) transitions to a non-retryable
  `unknown/needs_review` state unless the provider proves idempotency. Duplicate sends are
  prevented only to the extent of provider idempotency/keys.
  *Test:* crash after provider accept before DB write; assert no automatic second send.
- **INV-C4 [current] — Consent and suppression are enforced at dispatch time**, not only at
  queue time. Revocation before dispatch blocks delivery; eligibility is read from the
  current source of truth (not stale aggregates).
  *Test:* queue send → revoke consent → dispatch → assert suppressed and no provider call.
- **INV-C5 [current] — Workflow determinism.** Given the same definition revision and
  recorded history, replay produces the same decisions; non-deterministic values (time,
  randomness) are recorded or provided deterministically.
  *Test:* replay fixture histories; versioned definitions cannot be mutated in place.

## Identity, tenancy and privacy

- **INV-I1 [current] — Internal customer identifier stability.** Each active customer has a
  stable internal ID; external identifiers map to it; merges move identifiers/events to a
  canonical profile and record provenance; unmerge restores prior state where supported.
  *Test:* merge/unmerge scenario corpus; segment membership moves with static provenance.
- **INV-I2 [current/target] — Tenant isolation.** Every query, background task, export and
  cache is scoped to exactly one tenant/organization. Current deployment scope = database.
  Target: if shared multi-tenant mode is enabled, every domain row carries `tenant_id` and
  is enforced in SQL (RLS or mandatory predicate) plus application guards; cross-tenant reads
  cannot occur even with crafted IDs.
  *Test:* cross-tenant access matrix per endpoint/repository; property tests on filters.
- **INV-I3 [current] — PII confinement and erasure.** Classified PII is stripped from event
  properties before persistence and stored only in the encrypted vault; subject erasure
  destroys the subject's key/values, removes/masks derived data including blocks and search
  segments within the erasure completion boundary, and records audit evidence. Erasure is
  idempotent and resumable after crash.
  *Test:* after erasure, scan rows/blocks/search segments/exports/backups policy; crash
  mid-saga and resume; double-complete.
- **INV-I4 [current] — Audit integrity.** Security-relevant mutations append to the audit log
  chain; verification detects tampering.
  *Test:* tamper fixture fails verification; concurrent writes maintain chain.

## Resource, safety and failure

- **INV-R1 [target] — Bounded memory and queues.** Ingestion decompression limits, batch
  byte limits, query memory pools and worker claim batches are bounded; exceeding a bound
  produces backpressure/rejection, never unbounded growth or OOM.
  *Test:* decompression bomb, oversized batch, analytics memory limit.
- **INV-R2 [current/target] — Fencing on leases.** A worker whose lease expired cannot commit
  state changes or side effects for the claimed work (lease id/fencing token checked in the
  same statement/transaction).
  *Test:* stale claim race; double completion; expired lease reclaim.
- **INV-R3 [target] — Recoverability.** Backup + WAL PITR can restore to any point after the
  last completed commit; restore drill verifies invariants and process resumes consumers
  without losing or duplicating external side effects beyond documented bounds.
  *Test:* scheduled restore drill with synthetic traffic.
- **INV-R4 [target] — Fail loudly, not silently.** Storage/query failures propagate as explicit
  errors/availability states; no empty-list or zero-count substitutes for an error.
  *Test:* inject storage failures into dashboard/API paths (already partly covered;
  archived review notes some fixed and some remaining).

## Non-invariants (explicitly not promised)

- Global exactly-once event ingestion beyond the dedupe window.
- Exactly-once external provider delivery (providers vary; at-least-once + idempotency keys
  + manual disposition where ambiguous).
- Sub-second rolling-window segment freshness at arbitrary profile counts (must be measured;
  SLO constrained by sweep/compute design).
- Single PostgreSQL instance supporting 1M events/s sustained or multi-petabyte raw retention
  (see capacity model; sharding/optional cold storage are explicit scaling paths).

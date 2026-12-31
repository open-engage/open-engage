# Ingestion engine specification

Status: **Recommended** (ADR-005, ADR-006, ADR-007). Defines the server-side ingestion
pipeline: HTTP JSON batch intake, validation/normalization, identity resolution, bounded
deduplication, chunked transactional commit, fast path, outbox side effects, receipts and
admission control.

Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §6, [ADR-005](../adr/ADR-005-ingestion-transport-http-json.md),
[ADR-006](../adr/ADR-006-bounded-deduplication.md), [event-model.md](event-model.md),
[storage-engine.md](storage-engine.md), [sdk-protocol.md](sdk-protocol.md),
[customer-identity.md](customer-identity.md), [resource-management.md](resource-management.md),
[security-model.md](security-model.md), tasks `ING-001`..`ING-004`, `EXP-007`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities

- Accept events over HTTPS JSON (`/v1/{identify,track,page,screen,group,alias,batch}`),
  validate/normalize to the canonical envelope, resolve identity, deduplicate within a
  bounded window, and commit durable event rows + dedupe rows + durable side-effect intents
  in bounded PostgreSQL transactions.
- **Not** downstream execution (outbox consumers), block sealing ([compaction.md](compaction.md)),
  SDK client behavior ([sdk-protocol.md](sdk-protocol.md)) or quotas implementation details
  ([resource-management.md](resource-management.md)).

Current state [V]: handlers in `apps/openengage/src/http/handlers/`, orchestration in
`crates/engine/src/ingestion/` (parsing, batch, fast path), all SQL in `crates/storage/`.
Body limit 512 KB, max 2,500 records per batch; dedupe `events.ingest_dedupe` with 24 h expiry,
PK `event_id`, unique `message_id`, `content_hash`; signals/dirty rows/analytics triggers
written in the same transaction.

## 2. Acceptance lifecycle and durability boundary

```
received ─▶ authenticated ─▶ parsed/validated ─▶ dedupe checked ─▶ identity resolved
   ─▶ COMMITTED (event log + dedupe + outbox intents) ─▶ acknowledged ─▶ downstream processed
```

- **Durability boundary:** PostgreSQL commit of the chunk transaction with the configured
  durability setting (`synchronous_commit=on`, `fsync=on` default; OQ-11). Only records whose
  chunk committed are reported accepted/persisted; downstream processing is asynchronous.
- Receipts distinguish per-record disposition: `accepted`, `duplicate`, `rejected`
  (with code/message/index). Never report a record accepted before its chunk commits.
- No external calls inside ingest transactions. Outbox rows/signal intents/dirty markers are
  written in the **same transaction** as the event row (transactional outbox, ADR-007).

## 3. Request handling and chunking

1. Authenticate API key (`ingest:write` scope [V]); enforce body limits **before** reading
   full body: `Content-Length`/streamed cap 512 KB compressed? (existing 512 KB body limit
   preserved [V]); decompression limit enforced separately (≤ 5 MB decompressed default,
   configurable; ratio guard) — compression bomb test required (`ING-003`).
2. Parse JSON (or NDJSON batch per existing contract) strictly; malformed top-level request →
   `400` problem details; per-record errors do not fail valid records.
3. Validate per record: envelope fields, bounds, PII classification, optional strict schema;
   normalization preserved from current wire mapping ([event-model.md](event-model.md) §5).
4. **Chunking:** split records into bounded chunks (default ≤ 250 records AND ≤ 512 KB
   serialized; configurable by role/tenant quota) so a request cannot monopolize locks/
   connections. Each chunk commits independently; a later chunk failure does not roll back
   earlier committed chunks and the receipt reports exactly which records committed.
   Idempotent client retries are safe via stable IDs/dedupe (within window).
5. Chunk execution bounded concurrency per request/tenant; transaction timeouts; no
   unbounded memory accumulation; streaming response assembly bounded by max records.

### 3.1 Commit transaction (per chunk)

In one PostgreSQL transaction:
1. resolve identities (`identity` service; may create/merge per existing semantics [V]);
2. dedupe check/insert (`ING-002`);
3. insert canonical event rows into `events.event_log` (`STO-001`);
4. insert outbox/signal rows and dirty-user/segment intents (transactional, no direct
   trigger-maintained rollups — replaced by projections, ADR-009);
5. commit. Return per-record results.

Duplicate detection and event insertion must be race-safe: unique constraints +
`ON CONFLICT` decide one winner; loser records return `duplicate` with the original event id;
no second outbox/side-effect row is created for a duplicate.

## 4. Bounded deduplication (ADR-006, ING-002)

- Keys: `event_id` (PK in `events.ingest_dedupe`), `message_id` (unique where present),
  optional canonical `content_hash` for content-identical replay under different ids
  (existing `content_hash v1` behavior preserved where applicable [V]).
- Window default **24 h**, configurable per deployment/tenant (OQ-09); expiry rows purged by
  lifecycle/ingestion maintenance (`expires_at` index). Unique indexes are enforced among
  rows in the window; expired rows must be purged/deleted (or partitioned) before a unique
  key can be reused beyond window.
- Duplicate within window: no new event row, no new outbox side effect; receipt result
  `duplicate` (existing receipt semantics preserved, `ING-004`).
- **Non-guarantees:** duplicates after window expiry are accepted as new events; global
  exactly-once is **not** claimed (ADR-006, ADR-023). SDK/protocol documentation states the
  boundary and retry horizon. Content hash mismatch with same `event_id` is rejected/
  flagged with a stable error code.
- Dedupe storage is bounded by ingestion rate × window; cost included in capacity/storage
  models; a longer window multiplies this table.

## 5. Fast path

Preserve the existing set-based fast path for ordinary `track` batches with known external
ids/no anonymous id/no classified keys/no strict schema/connected-flow cases [V]:

- Eligibility is decided by an explicit, unit-tested predicate; **any** unsupported condition
  falls back to the ordinary per-record path (never silently changes semantics).
- Fast path must produce identical logical rows, dedupe outcomes, identity changes and outbox
  rows as ordinary path; differential tests compare both on generated batches.
- Batching/set-based statements stay chunk-bounded; no unbounded SQL arrays; fallback on
  statement parameter limits.

## 6. Receipt and error contracts

- Receipt v2 per-record `{ index, status, event_id?, error? }` and aggregate counts; v1
  fallback when negotiation header absent (frozen by `ING-004`/fixtures). HTTP statuses and
  problem-detail error codes preserved (e.g. validation, auth, payload too large, rate
  limited) — `contracts/fixtures/wire.json` extended, never renamed silently.
- Partial success: HTTP status matches existing contract (e.g. 207/200/400 semantics
  preserved); mixed duplicate/rejected/accepted batch test is mandatory.
- Errors are PII-safe: no echo of raw properties; validation messages include field path +
  rule code.

## 7. Identity, consent and PII integration

- Identity resolution/merge follows [customer-identity.md](customer-identity.md); merge
  provenance and identifier expiry preserved [V].
- Classified PII stripped/rejected before persistence; vault writes (if any) transactional
  or coordinated with idempotent vault steps (existing behavior preserved [V]).
- Consent/suppression are **not** enforced at ingest (they are dispatch-time checks, INV-C4).
- Anonymous id expiry/semantics preserved [V].

## 8. Admission control, quotas and backpressure (ING-003)

- Per-tenant/deployment token buckets: events/s, events/min, events/hour, batches/s,
  single-event/s (existing limits configurable [V]); byte-based budgets; in-flight request
  and connection caps; chunk concurrency caps.
- Over limit → `429` with `Retry-After` and problem code; `503` when pool/queue saturated;
  no request queued unboundedly. Pre-allocation limits: body size, decompressed size, record
  count, field sizes, nesting depth.
- Limit counters are approximate admission control (documented race window), never billing/
  correctness authority; accurate usage counters are updated from committed records.
- Resource isolation across roles: ingest uses its own pool budget when role-separated
  ([resource-management.md](resource-management.md)); all-in-one default still bounded.

## 9. Interfaces (sketch)

```rust
pub struct IngestBatch { pub records: Vec<serde_json::Value>, pub content_encoding: Option<Encoding>, pub protocol: ProtocolVersion }
pub struct ReceiptV2 { pub results: Vec<RecordResult>, pub committed: u32, pub duplicates: u32, pub rejected: u32 }
#[async_trait]
pub trait Ingestor {
    async fn ingest(&self, ctx: &RequestCtx, batch: IngestBatch) -> Result<ReceiptV2, IngestError>;
}
pub struct ChunkPlan { pub chunks: Vec<Vec<usize>>, pub max_records: usize, pub max_bytes: usize }
```

Engine layer owns orchestration; storage repository owns SQL (`STO-001`); SQL never in
handlers.

## 10. Correctness invariants

- INV-D1 acknowledgement after commit; INV-C1 bounded dedupe; INV-R1 bounds; INV-R4 loud
  failure (no silent drop of rejected records).
- Atomicity per chunk: event row ↔ dedupe row ↔ outbox/signal rows all commit or none
  (transactional). A crash before commit loses nothing acknowledged; a retry replays safely
  within window.
- Dedupe race: concurrent same `event_id` yields exactly one committed event and one
  duplicate disposition; no side effects for loser.
- Fast path parity with ordinary path; receipt per-record outcomes match committed state.

## 11. Error handling

Typed error taxonomy: `Auth`, `RateLimited{retry_after}`, `PayloadTooLarge`, `DecompressionLimit`,
`MalformedRequest`, `RecordRejected{index, code}`, `StorageUnavailable`, `Timeout`. Storage/
DB errors fail the chunk with retryable status; never return "accepted" for uncommitted rows
or "duplicate" without a committed original. Partial chunk results reported honestly.

## 12. Concurrency

- Concurrent chunks/requests commit independently; identity merge races resolved by identity
  service locks/unique constraints; dedupe races by unique constraint arbitration.
- Connection/pool acquisition per role bounded; request cancellation propagates to DB
  statement cancellation where supported; no thread/task leak.

## 13. Resource constraints

- 512 KB body, 2,500 records/batch, ≤250 records/chunk defaults [V/provisional]; decompression
  cap; per-request memory cap; chunk concurrency cap; outbox batch bounded.
- No full-batch transaction for max-sized batches (prevents lock/WAL spikes and long txns).

## 14. Security

- API key auth/scopes preserved [V]; no admin key accepted for ingest; rate limit before
  expensive parse/DB where possible.
- PII classification stripping; no raw event echo in errors/logs; 32 KB properties bound;
  decompression bomb protection; JSON depth limit; SQL parameterized.
- Optional shared tenancy: tenant_id from auth context only, never payload (ADR-019).

## 15. Observability

Metrics: requests/records by outcome, chunk counts, commit latency percentiles, dedupe
hits/misses, fast-path ratio/fallback reasons, queue/pool saturation, rate-limited requests,
decompression/validation rejections, outbox rows created. Traces: request → chunk → commit
(with chunk index, no payload). Alerts: receipt-vs-commit mismatch (must be zero), commit
error rate, DEFAULT partition hits.

## 16. Migration requirements

- Route handlers and wire contracts preserved; internal engine replaced behind existing
  interfaces; compatibility adapter for receipt/semantics (`ING-004`).
- Existing dedupe table semantics preserved or migrated via new chain (ADR-017); 24 h window
  default preserved [V].
- Fast path/ordinary path legacy code removed only after differential parity and rollback
  flag (`LEG-002`/`LEG-003` related).
- Migration backfill for events does not affect ingestion path (dual read/write only at
  storage layer).

## 17. Test requirements

- Unit: chunk planning, validation/bounds, dedupe key logic, fast-path eligibility predicate,
  receipt shapes, PII stripping.
- Integration (disposable PG, `testkit`): ordinary/fast paths differential equality; mixed
  batch accepted/duplicate/rejected; concurrent duplicate race; crash after commit before
  response and after response (INV-D1); chunk failure partial receipt; outbox rows atomic.
- Failure: DB connection loss mid-chunk, timeout, statement cancel; retries with stable IDs
  create no duplicates in window; window expiry boundary allows replay.
- Security: decompression bomb, oversized body/records, nested payload, crafted server-owned
  fields, cross-tenant (if enabled) rejection.
- Compatibility: frozen receipt v2/v1 fixtures; existing SDK pipeline test passes.
- Benchmarks: ingest throughput/latency on target hardware (`PERF-001`, `BASE-001`), chunk
  size sensitivity; no fabricated threshold; historical numbers labelled [H].

## 18. Acceptance criteria

- Batch split into bounded transactions; receipt reports per-record outcomes; fast path
  preserves all ordinary-path semantics and falls back on unsupported cases; signals/dirty
  markers/outbox in same transaction; crash tests pass (`ING-001`).
- Dedupe keyed by event_id/message_id/content hash within configurable window; duplicate
  replay creates no second event/side effect; expiry boundary tests; non-guarantees documented
  (`ING-002`).
- Quotas/limits/429/Retry-After; compression-bomb test passes (`ING-003`).
- Receipt v2/v1 and error/status fixtures match; existing SDK pipeline baseline passes
  (`ING-004`).

## 19. Open questions / dependencies

- OQ-09 dedupe window acceptance; OQ-11 durability settings; OQ-03 throughput tiers (no
  fabricated SLO); OQ-14 API compatibility window. `EXP-007` informs checkpoint/outbox
  delivery semantics used downstream.

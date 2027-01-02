> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-006: Bounded deduplication window

- **Decision ID / Title:** ADR-006 — Bounded deduplication window with event, message and content fingerprints
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The repository already has an `events.ingest_dedupe` table with primary key `event_id`, a unique `message_id` when present, `received_at`, `expires_at` (default `now() + 24 hours`), and nullable `content_version`/`content_hash` (v1 SHA-256 over identity and payload fields) [V: `docs/specs/02-database-schema.sql`; `CURRENT_STATE.md` §4]. The schema comments state that expiry is a minimum retention boundary and physical cleanup happens separately. Ingestion checks dedupe in the same transaction as the event insert, journey signals, segment dirty rows and analytics triggers [V: `CURRENT_STATE.md` §5]. No global exactly-once guarantee exists; SDKs retry with stable message IDs [V: `CURRENT_STATE.md` §5; `SYSTEM_INVARIANTS.md` INV-C1].

The design must make the dedupe boundary explicit and costed. Keeping every event identity forever would grow an index without bound and fight retention/erasure; keeping none would turn every network retry into duplicate events and duplicate side effects.

## Problem

What deduplication guarantee should ingestion provide, which identifiers define a duplicate, how should mismatched content and batch retries be handled, and how should the storage and correctness trade-off be bounded and documented?

## Requirements / constraints

- **Bounded window, default 24 hours, configurable per tenant/deployment.** Retries inside the window are idempotent; outside it duplicates are possible and must not be denied.
- **Identity keys:** `event_id` primary identity, unique `message_id` when present, and content fingerprint (`content_version` + hash) to detect reuse with different content. Legacy rows without a fingerprint are handled conservatively.
- **Batch idempotency:** retrying a whole batch with the same records must not create duplicate events; optional batch-level idempotency is allowed, producer sequence numbers are optional extensions.
- **No global exactly-once.** No claim or mechanism promises dedupe beyond the configured window or across independent deployments/shards.
- **Atomic with acceptance.** Dedupe entry insertion and accepted event/side-effect enqueue commit in the same transaction (INV-D1, INV-C1).
- **Stable SDK identifiers.** SDKs preserve message IDs across retries and local restarts where durable buffers exist.
- **Storage/correctness trade-off explicit.** Dedupe growth, cleanup and window extension costs are measured and configurable.

## Alternatives

1. **Bounded dedupe window (selected).** Keep identity/fingerprint rows for `W` (default 24 h, configurable). Bounded index size, predictable cleanup, matches SDK retry horizons; accepts duplicates after expiry.
2. **Unbounded/global dedupe forever.** Prevents any duplicate event ID ever seen, but requires an ever-growing table/index, complicates retention/erasure and still cannot provide end-to-end exactly-once for external side effects; cost grows with total history.
3. **No server-side dedupe.** Cheapest writes, but normal retries/timeouts duplicate events, skew analytics/segments and trigger duplicate journeys/sends; unacceptable for the product.
4. **Content-hash-only dedupe.** Catches retries regardless of ID, but collides legitimate repeated events (for example two identical page views) and does not distinguish ID reuse; useful only as a secondary fingerprint.
5. **External dedupe service / broker dedupe.** Moves state to a new dependency and still only covers the broker boundary; duplicates the PostgreSQL transaction and adds ops burden.
6. **Per-producer monotonic sequence numbers as mandatory.** Strong per-producer idempotency, but every SDK must maintain durable sequences per stream and handle resets; retained as an optional extension for producers that can supply them.

## Research evidence

- PostgreSQL unique constraints and `INSERT ... ON CONFLICT` semantics (atomic dedupe insertion): https://www.postgresql.org/docs/18/sql-insert.html and https://www.postgresql.org/docs/18/ddl-constraints.html.
- PostgreSQL transaction isolation and atomic multi-row writes: https://www.postgresql.org/docs/18/transaction-iso.html.
- Repository evidence: `docs/specs/02-database-schema.sql` (`events.ingest_dedupe`); `CURRENT_STATE.md` §4–§5; `TECHNICAL_DEBT.md` TD-03, TD-08; `SYSTEM_INVARIANTS.md` INV-C1.
- Workstream notes: `docs/engineering/research/ingestion-protocols.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/specifications/ingestion-engine.md`, `specifications/sdk-protocol.md`.

## Experimental evidence

None executed in this research goal. Dedupe table growth, index/WAL overhead and cleanup cost under representative workloads have not been measured; they belong in storage-cost/capacity modelling and later load tests (`benchmarks/experimental-results.md`). No percentage overhead or throughput number is claimed.

## Selected approach

Adopt **bounded deduplication with multiple identity signals and explicit non-guarantees**.

- **Window:** default 24 hours, configurable per deployment/tenant within operator limits. The window is measured from recorded receipt/expiry semantics consistent with existing `received_at`/`expires_at`; clock and boundary behavior is tested. Expiry is not immediate deletion: rows remain until a safe batched cleanup job runs after `expires_at` plus a configured safety margin.
- **Keys and checks:**
  - `event_id` (UUID) is the primary dedupe key.
  - `message_id` (producer-stable, length-bounded) is unique within the window when present; reusing it with different content is detected via fingerprint.
  - Content fingerprint `(content_version, hash)` is computed from the canonical event fields (ADR-002). Matching `event_id` with the same fingerprint returns duplicate; matching ID or message ID with a mismatched fingerprint is a conflict/duplicate outcome recorded explicitly (no second event). Legacy rows with null fingerprint stay conservative (`duplicate_event`).
- **Batch idempotency:** each record keeps its own stable `event_id`/`message_id`; a batch retry is deduplicated per record. Optionally, producers may send a bounded `batch_id` with a request fingerprint; a replayed batch within the window returns the stored/derived receipt summary without creating events. Batch idempotency cannot override per-record conflict detection.
- **Producer sequences:** optional per-producer sequence numbers are accepted only as additional bounded identifiers, not required by the mandatory HTTP JSON protocol (ADR-005).
- **Atomic side-effect suppression:** accepted insert + dedupe + outbox/dirty markers commit together; duplicates create none of those. If a transaction commits but the HTTP response is lost, the retry sees the dedupe row and returns duplicate; the original committed side effects are not repeated.
- **Scope:** dedupe is local to the owning database/shard and tenant; cross-shard or cross-deployment global dedupe is not provided.
- **Cleanup:** batched delete of expired rows after margin, bounded by role budgets; erasure/retention policies define handling of subject-linked identifiers and hashes; metrics expose expiry lag.

## Rejected approaches and why

- **Global forever dedupe** has unbounded storage/index cost, conflicts with long-retention economics and still cannot make external side effects exactly-once; it would also keep identifiers past retention.
- **No dedupe or content-only dedupe** causes duplicate events or suppresses legitimate repeated events.
- **Mandatory producer sequences** raise SDK complexity and fail across producer resets/version changes; optional only.
- **External dedupe store** adds a hidden dependency and cannot atomically commit with the canonical event row unless it participates in a distributed transaction.
- **Promising exactly-once ingestion** overstates the guarantee: retries after window expiry, cross-shard duplicates and ambiguous client buffers remain possible.

## Correctness implications

Within the window, retries of accepted records are idempotent for event creation and downstream enqueue. Content mismatch on a reused identifier is never silently accepted as a second event; it returns a clear conflict/duplicate result and is auditable. Dedupe relies on atomic unique-constraint inserts in the same transaction as the event, avoiding check-then-insert races between concurrent requests. After expiry or on another shard, duplicate events are possible; analytics/segmentation must tolerate them like any other late or repeated event. Deduplication does not make external side effects exactly-once (ADR-013).

## Performance implications

Every accepted event performs a bounded unique-index lookup/insert and writes a small fingerprint row in the ingest transaction, adding WAL/index cost. `message_id` uniqueness and optional batch keys add indexes; partial indexes/nullable columns limit some cost. Cleanup deletes in batches to avoid long locks and vacuum spikes. Larger windows or per-tenant overrides increase storage and lookup working set; admission and cleanup budgets bound the impact. Batch retries are cheaper than reprocessing because they only consult dedupe state.

## Storage implications

Dedupe rows exist only for the configured window plus cleanup margin, roughly one small row per accepted event with two identifiers and a 32-byte hash, plus indexes and WAL. This is counted separately in the storage-cost model; extending the window linearly increases retained dedupe rows until cleanup. Fingerprints are not raw PII, but remaining event snowflake identities can still be correlated; hashes are not for display/export. Erasure/retention must account for dedupe rows and batch idempotency records.

## Operational implications

Operators can configure the window and inspect cleanup lag; defaults remain 24 hours until OQ-09 is decided. Alerts cover dedupe cleanup failures, table/index growth and unusual duplicate/conflict rates. SDKs must document retry horizons relative to the window and keep local buffers stable across restarts. Incidentally replaying data older than the window is an operational duplicate risk that must be communicated to import/backfill operators.

## Migration implications

Keep the existing `events.ingest_dedupe` table and its semantics as the starting point; ADR-002 supplies a versioned canonical fingerprint. During migration the legacy table continues serving writes/reads behind an adapter while new batch idempotency metadata is added additively. Historical rows expire by the normal window; no bulk rewrite is needed. Existing content-v1 fingerprints remain valid; a future canonical hash version is additive (`content_version`) and comparison rules are explicit. Tests freeze duplicate/receipt behavior before legacy cleanup.

## Risks

- **R-03 / R-07:** dedupe writes/indexes contribute to ingest write amplification and single-instance pressure; bounded window and cleanup.
- **R-09:** duplicates or confusion around side effects must be handled by the side-effect ledger, not dedupe alone.
- **R-10:** parity risk if duplicate/receipt semantics drift during ingestion migration.
- **R-06:** erasure must remove or policy-handle dedupe identifiers/hashes for the subject.
- **OQ-09:** product may require a longer window than 24 hours; cost must be re-modelled before changing the default.

## Reversal strategy

Dedupe is an admission/idempotency aid, not the canonical event store; canonical events remain untouched. The window is configuration, so operators can tighten or widen it within supported bounds, and optional batch/producer-sequence features can be disabled individually. Legacy dedupe behavior remains behind the ingestion adapter during migration. Rebuilding dedupe state from recent canonical events is possible for the active window if needed, though IDs of already-purged duplicates are naturally lost.

## Remaining uncertainty / open questions

- **OQ-09:** whether 24 hours is acceptable as the documented idempotency boundary or specific integrations need longer.
- Batch idempotency key format, persisted receipt size and conflict policy require contract detail.
- Exact boundary semantics (receipt vs occurrence time) and clock-skew tolerance.
- Cleanup margin, retention/erasure behavior for dedupe keys, and whether per-tenant windows are self-service.
- Whether optional producer sequences need durable per-stream state in SDKs.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §5, §6
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C1, INV-D1
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-006
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-03, R-06, R-07, R-09, R-10
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-09
- Related ADRs: [ADR-002](ADR-002-canonical-event-model.md), [ADR-005](ADR-005-ingestion-transport-http-json.md), [ADR-013](ADR-013-unified-side-effect-ledger.md)
- Specifications: `docs/engineering/specifications/ingestion-engine.md`, `specifications/sdk-protocol.md`, `specifications/event-model.md`
- Repository evidence: `docs/specs/02-database-schema.sql` (`events.ingest_dedupe`); `docs/archive/engineering-research/plans/2026-12-30-single-postgres-engagement.md`

# ADR-013: Unified external side-effect ledger

- **Decision ID / Title:** ADR-013 — Unified intent → attempt → receipt → disposition ledger for delivery, connectors and webhooks
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

Delivery already persists `delivery.send_ledger`, `send_attempts`, `provider_events`, `provider_responses`, `operator_dispositions`, `suppressions` and channel limits; outbound webhooks use `delivery.outbound_webhook_events`; connector flows/deliveries use `delivery.connector_deliveries` [V: `CURRENT_STATE.md` §4; `TECHNICAL_DEBT.md` TD-18]. Several adapters already handle ambiguous acknowledgements, provider receipts and operator dispositions, but consistency is implemented per subsystem with varying state machines, retryability labels and idempotency handling [V: `CURRENT_STATE.md` §6; archived audit/CARD-007/CARD-008]. Consent and suppression checks exist and must be enforced at dispatch, not only when work is queued (INV-C4). Provider capabilities differ: some accept idempotency keys, some distinguish accepted vs processed, and many cannot prove remote outcome or deletion [V: `OPEN_QUESTIONS.md` OQ-15].

External calls cannot be made exactly-once by the platform. Retrying a timed-out send can duplicate a message; not retrying can lose it if the provider never received it. The platform must make that ambiguity explicit and operable rather than guess.

## Problem

How can delivery, connector syncs and outbound webhooks share one durable side-effect contract that records intent before calling a provider, classifies every attempt and receipt honestly, prevents duplicate effects where provider idempotency allows, requires manual disposition for ambiguous outcomes, and enforces consent, suppression and rate limits at dispatch time?

## Requirements / constraints

- **Unified ledger:** durable intent → claim/attempt → receipt → disposition for every external side effect; one state machine with audited transitions.
- **Idempotency keys:** deterministic per intent/attempt and passed to providers that support them; repeated attempts reuse the key where safe.
- **Ambiguous outcome handling:** timeout/connection loss after send or unclear provider response becomes `unknown/needs_review` and is non-retryable automatically unless provider capability explicitly proves idempotency or reconciliation.
- **Consent/suppression at dispatch:** read authoritative current consent/suppression immediately before the external call; never rely on stale projections or queue-time checks.
- **Provider capability matrix:** declared support for idempotency, accepted-vs-processed semantics, receipt lookup/reconciliation, remote deletion/erasure and rate limits; conservative default when unverified.
- **Rate limits:** per channel/provider, connection and tenant; honor provider limits and backpressure.
- **Preserve product:** provider adapters, routing, templates, retryability labels, callback verification, suppressions and manual disposition UX remain behind adapters.
- **No exactly-once claim:** system guarantees at-least-once attempts with idempotency where providers support it and explicit manual disposition otherwise.
- **No network call inside a long PostgreSQL transaction:** claim/commit attempt first, call provider, record outcome; crash between call and record yields recoverable ambiguity.

## Alternatives

1. **Unified side-effect ledger (selected).** One contract for all outbound effects, with provider-specific adapters and capability matrix; supports reconciliation and manual disposition uniformly.
2. **Keep per-subsystem ledgers/state machines (status quo).** Works today for existing flows but duplicates retry/fencing/unknown-outcome logic, makes audits/erasure/resolution inconsistent and slows new channels/connectors.
3. **At-least-once with automatic blind retries.** Maximizes delivery chances but duplicates messages/SMS/partner events and can violate user trust/compliance; unacceptable for non-idempotent providers.
4. **Attempt exactly-once via distributed transaction/2PC with providers.** Providers do not generally expose transactional prepare/commit; impossible and misleading.
5. **External workflow/broker with provider SDK retries only.** Adds dependency and still needs durable receipts/dispositions in PostgreSQL; not a substitute for the ledger.
6. **Check consent only at enqueue and trust provider dedupe.** Violates INV-C4 and fails when providers lack idempotency; revocation between enqueue and dispatch must block.

## Research evidence

- Transactional outbox/lease/fencing/idempotency principles in `docs/engineering/research/durable-execution.md` and `docs/engineering/specifications/integration-engine.md`, `specifications/streaming-engine.md`, `specifications/security-model.md`, `specifications/failure-model.md`.
- PostgreSQL row locking/conditional updates for claims and fencing: https://www.postgresql.org/docs/18/sql-select.html; transactions: https://www.postgresql.org/docs/18/transaction-iso.html.
- Repository evidence: `CURRENT_STATE.md` §4–§6; `TECHNICAL_DEBT.md` TD-18; `PRODUCT_CAPABILITIES.md` F6–F9; `SYSTEM_INVARIANTS.md` INV-C3, INV-C4; `OPEN_QUESTIONS.md` OQ-15.
- Archived audits/cards: `docs/archive/engineering-research/cards/CARD-007-delivery-policy-providers.md`, `CARD-008-destinations-webhooks.md`.

## Experimental evidence

None executed in this research goal. Provider capability verification (idempotency keys, receipt/reconciliation, remote deletion) is an open investigation (OQ-15) using provider documentation/tests, not a measurement performed here. Fault-injection tests (crash after provider accept before DB write, timeout ambiguity, duplicate callback) must be run before implementation acceptance; no provider performance numbers are claimed.

## Selected approach

Adopt a **single side-effect ledger and dispatch protocol**:

- **Intent:** a committed intent row records tenant/scope, channel/provider/destination references, payload/template reference, purpose/eligibility context, idempotency key, due/priority, consent/suppression check requirement, retry policy and correlation to workflow/connector. Intent creation commits before any provider call, usually in the same transaction as the triggering domain state or outbox consumption.
- **Attempt claim:** a worker claims due intents with lease/fencing (ADR-007), creates an attempt row (attempt number, lease/token, started_at, request fingerprint, idempotency key) and commits. No PostgreSQL transaction stays open across network I/O.
- **Dispatch-time checks:** immediately before the call, in a fresh authoritative read/transaction, re-check consent and suppression against their current source-of-truth tables (including channel/route policy, quiet hours/frequency caps where applicable) and rate limits. Revocation between enqueue and dispatch suppresses the send and records a terminal `suppressed` disposition; no provider call occurs.
- **Provider call:** adapter executes with timeout and passes the idempotency key when supported by the capability matrix. Provider adapters stay pure/side-effect-specific and do not own ledger state transitions.
- **Receipt classification:** record provider response, status codes, request ID and timestamp as evidence. Classify into `accepted` (provider took responsibility), `processed` (provider confirms downstream completion), `failed_retryable` (definitive no-effect or provider-proven idempotency), `failed_terminal`, or `unknown`. "Accepted" is not "processed"; callbacks/reconciliation update later evidence without erasing prior attempts.
- **Outcome rules:** automatic retry only for explicit retryable failures where duplicate risk is acceptable/controlled (for example idempotency key supported). `unknown` is non-retryable automatically; it enters manual disposition/reconciliation. Operator disposition (`resolved_sent`, `resolved_not_sent`, `retry_authorized`, `abandoned`) is audited with actor/reason and may explicitly authorize a retry that creates a new attempt; the ledger never blindly retries. If a crash occurs after call before receipt write, recovery sees an expired in-flight attempt and treats it conservatively as unknown unless provider lookup/idempotency proves state.
- **Provider capability matrix:** code/config declares, per provider/channel, supported idempotency key semantics/scope/TTL, accepted vs processed signals, receipt/callback verification, status lookup/reconciliation, remote deletion/erasure and rate limits. Unverified capabilities default to no idempotency/no automatic retry of unknown outcomes; product/engineering review updates the matrix with evidence (OQ-15).
- **Rate limiting:** token buckets/tables per provider/channel/connection and tenant fairness bound dispatch, honor provider `Retry-After`/limits and route limits; throttling defers attempts without treating them as failures.
- **Callbacks/reconciliation:** inbound provider callbacks are verified (signature/replay window) and appended as evidence; idempotent callback handlers dedupe provider event IDs. Reconciliation jobs query providers that support status lookup and update receipts/attempt states conservatively; unsupported providers remain manual.
- **Scope of use:** email/SMS/push/in-app and outbound webhooks use the ledger; connector flows (audience sync, CAPI, partner sync) use the same intent/attempt/disposition protocol. Existing operator disposition UI/data map through adapters.
- **Erasure/retention:** ledger retains evidence per compliance retention; payload PII references vault data, erasure masks payload/recipient references per policy while retaining necessary audit evidence and reporting remote deletion actions/unknowns.

## Rejected approaches and why

- **Per-subsystem ledgers indefinitely:** duplicated semantics and gaps in ambiguous-outcome handling; consolidation proceeds incrementally behind adapters.
- **Blind retries on timeout:** risk duplicate sends/partner mutations; forbidden for ambiguous outcomes.
- **Treating provider acceptance as processed:** misleads operators and callbacks/analytics; accepted vs processed are distinct evidence states.
- **Exactly-once delivery / 2PC with providers:** not generally available; any such claim is false. Provider idempotency is used where proven, otherwise manual disposition.
- **Consent checked only at queue time:** revocation before dispatch would still send, violating INV-C4.
- **Holding DB transactions during HTTP calls / no attempt record:** causes lock bloat and untrackable crashes; claim-commit-call-record is required.

## Correctness implications

Every external call is preceded by a durable intent and attempt with an idempotency key. Ambiguous outcomes cannot trigger automatic duplicate attempts (INV-C3); manual disposition is explicit and audited. Dispatch-time authoritative consent/suppression checks enforce INV-C4 even after revocation. Crash windows are recoverable: before call no effect; after call before record becomes unknown/manual; after record retries follow policy. Callback evidence is authenticated and idempotent. The ledger is honest about at-least-once limits and never claims exactly-once delivery.

## Performance implications

Each effect adds intent/attempt/receipt writes and indexes in PostgreSQL, plus conditional claim/lease updates; batching/partitioning completed rows bounds scan cost. Network calls happen outside transactions, so provider latency does not hold locks. Rate limits and tenant fairness can delay dispatch intentionally under load. Reconciliation/lookup adds provider calls for capable providers; manual review queues grow only for truly ambiguous cases. Ledger overhead is measured by capacity/storage models, not assumed.

## Storage implications

Intent, attempt, receipt evidence, callback payloads/references, dispositions and idempotency keys grow with outbound volume and may need compliance retention (OQ-19). Provider responses can contain sensitive payloads; store minimal verified evidence/redacted references, encrypted/vaulted when needed. Indexes on status/due/idempotency/provider key must be budgeted. Archive/partition completed history while preserving audit/retention requirements. Erasure policy must reach stored recipient data while retaining legally required disposition evidence.

## Operational implications

Operators get a unified view of pending, retryable, failed, accepted, processed, unknown and manually disposed effects across channels/connectors/webhooks. Alerts cover unknown-outcome rate spikes, queue lag, provider rate-limit throttling, callback verification failures, lease/fencing conflicts and reconciliation backlog. Runbooks define how to investigate unknown outcomes with providers and record dispositions. Provider capability matrix updates require review/evidence. Rate-limit configuration is per provider/channel/tenant; manual disposition actions are audited.

## Migration implications

Keep existing channel/provider adapters and delivery UX. Introduce ledger tables/state machine behind an interface, then bridge existing `send_ledger`, `outbound_webhook_events`, `connector_deliveries` one channel/connector at a time: dual-run/shadow claims without sending, backfill in-flight intents/attempts mapping statuses conservatively, validate callback parity. Dispatch remains on the legacy path for a channel until parity and fault-injection tests pass; switch behind flags; drain legacy rows and stop legacy writers before removal (ADR-022). Existing operator dispositions map to new audited disposition records.

## Risks

- **R-09:** duplicated/lost external effects on ambiguous outcomes; ledger, capability matrix, manual disposition and fault tests.
- **R-22:** provider/OAuth/security regressions during consolidation; adapter contract tests, security review, callback verification.
- **R-06:** erasure of remote/ledger payloads; policy and remote-action reporting, key destruction.
- **R-10:** migration divergence/in-flight effect loss; bridge, conservative mapping, drain gates.
- **R-14:** queue/rate-limit exhaustion; admission, fairness and bounded workers.
- **OQ-15:** capability matrix may remain conservative/manual for many providers.

## Reversal strategy

The ledger is the durable evidence/receipt layer and dispatch orchestration sits behind channel/provider adapters. During migration each channel can remain on legacy dispatch while shadowing ledger state; switching back is a per-channel flag as long as legacy tables are retained and drained work is accounted for. Ledger records are append/audit evidence and should not be deleted on rollback. Once a provider has received a call, rollback cannot undo the external effect; idempotency keys/dispositions and provider reconciliation remain the safety net.

## Remaining uncertainty / open questions

- **OQ-15:** verified provider capability matrix (idempotency semantics/TTL, accepted vs processed, reconciliation, remote deletion).
- **OQ-19:** retention/compliance policy for ledger attempts, receipts and dispositions.
- **OQ-18:** erasure remote-action SLA and what evidence must be retained.
- Exact retry policies per provider/channel and whether any provider can safely auto-retry unknown outcomes.
- Frequency-cap/quiet-hours ownership between journey orchestration and ledger dispatch.
- Whether some connector flows need batch idempotency distinct from per-record effects.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §12, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C3, INV-C4, INV-I3, INV-R2
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-013
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-06, R-09, R-10, R-14, R-22
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-15, OQ-18, OQ-19
- Related ADRs: [ADR-007](ADR-007-durable-consumption.md), [ADR-012](ADR-012-durable-workflow-execution.md), [ADR-018](ADR-018-storage-lifecycle-compaction-erasure.md)
- Specifications: `docs/engineering/specifications/integration-engine.md`, `specifications/workflow-engine.md`, `specifications/security-model.md`, `specifications/failure-model.md`
- Repository evidence: `docs/specs/02-database-schema.sql` (`delivery.*`); `docs/archive/engineering-research/cards/CARD-007-delivery-policy-providers.md`, `CARD-008-destinations-webhooks.md`

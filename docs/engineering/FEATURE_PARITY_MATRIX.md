# Feature parity and migration matrix

Historical parity and migration matrix. The capability and behavior columns remain design
context; test suites and legacy-removal gates below are not current instructions. Follow the
root `AGENTS.md` for lightweight unit-only validation. API specifications and runtime
validation remain production assets.

Legend — **Keep**: dashboard untouched; **Adapt**: wire/semantic translation needed;
**Redesign**: backend internals replaced behind preserved contract; **Replace**: legacy
implementation removed at cutover.

| ID | Capability | UI | Backend | Migration requirement | Parity acceptance test | Legacy removal gate |
| --- | --- | --- | --- | --- | --- | --- |
| F1 | Overview / diagnostics | Keep | Redesign reads (rollups + bounded SQL/DataFusion) | New read-model queries must return same envelope; unavailable/error states preserved; setup guide derived from real state | Golden fixture: compare old/new JSON for overview, usage, analytics endpoints (tolerating documented rounding) | Remove old storage queries after all consumers switched (`DASH-MIG`) |
| F2 | Profiles / directory / timeline | Keep (Adapt: filters) | Redesign query/search path; keep identity write semantics | Identity resolution/merge/unmerge semantics frozen; event timeline must include merged history; profile search must meet latency via PG indexes first, search index later | End-to-end tests for list/filter/timeline/merge/unmerge/consent/suppression/erasure; property tests for identity resolution | Remove legacy `storage::identity` query paths when adapters unused |
| F3 | Segment builder | Keep | Redesign evaluation (planner: SQL/bitmap/columnar) | Rule AST preserved (versioned); preview/count semantics preserved; freshness exposed honestly | Differential oracle: old vs new evaluator over fixture corpus (all rule node types, rolling windows, late events, merges) must produce identical membership; preview sample doc unchanged | Remove old evaluator after cutover + one release cycle |
| F4 | Static lists / snapshots / CSV | Keep | Adapt storage to any new membership layout | Preserve provenance after source deletion; identity moves; erasure consistency; row limits/streaming export | Existing `audience_http`/`dashboard_parity` tests + new snapshot/merge/erasure tests | Remove old membership tables after migration backfill verified |
| F5 | Journeys | Keep | Redesign runtime on durable-execution primitives | Versioned definitions preserved; timers/waits/exit-while-waiting/re-entry/frequency caps/quiet hours preserved; schedule fan-out bounded | Scenario tests (event/segment/scheduled triggers, waits, splits, goals, re-entry); crash/lease recovery tests; replay determinism | Old journey workers removed after signal/waiter backfill drains |
| F6 | Delivery channels | Keep | Adapt dispatch onto durable side-effect ledger | Provider adapters preserved; ambiguous acknowledgement never blindly retried; consent/suppression checked at dispatch; rate limits | Adapter contract tests; ambiguous-ack tests; consent revocation test; callback verification tests | Old dispatch/worker removed once ledger drained |
| F7 | Templates | Keep | Keep (move behind storage API) | None material | Existing template tests | n/a |
| F8 | Outbound webhooks | Keep | Adapt onto unified outbox/side-effect ledger | Signing, retry/backoff, DLQ/manual disposition preserved | Delivery/retry/DLQ tests | Old `outbound_webhook_events` worker removed |
| F9 | Integrations / marketplace | Keep | Adapt connector runtime to unified durable runtime | Provider catalogue keys/assets, OAuth, flow test/activate, sync run ledger, snapshot safety preserved | Marketplace HTTP tests + connector flow tests + OAuth state/CSRF tests | Old connector worker removed after flow/delivery drain |
| F10 | Imports | Keep | Adapt worker onto unified leases | Presets, mapping validation, dry-run diff, row errors, resumable batches, lease fencing preserved | Import HTTP tests + interruption/resume tests + error/export tests | Old import worker removed |
| F11 | Privacy/consent/erasure | Keep | Adapt erasure saga to block-aware storage | Consent source of truth; append-only history; vault key destruction; block rewrite/erasure tombstone; remote actions reporting | Erasure completeness property: no readable PII remains in blocks/log/vault/exports; crash-resume tests; audit verification | Old erasure/retention workers removed after migration |
| F12 | Governance/SSO/audit | Keep | Keep (storage API adjustments) | Scope/role enforcement unchanged; one-time secrets; audit chain | Authz matrix tests, OIDC/WebAuthn tests, audit verify tests | n/a |
| F13 | Usage/limits | Keep | Adapt to new rollups/usage counters | No stale aggregates for billing/limit decisions; honest availability states | Usage counter tests + limit enforcement tests | Remove trigger-based rollup after replacement backfilled |
| F14 | Exports/DSAR | Keep | Adapt to columnar/log reader | Streaming, bounded memory, resumable cursor; include merged history; erasure-aware | Export round-trip tests + large export memory test | Old export writer removed |
| F15 | SDKs | n/a | Preserve wire protocol (v2 + v1 fallback) | Same HTTP contract; SDKs unchanged except optional new batching if backward compatible | `sdk_pipeline` baseline + ignored live tests + web/Swift/Android unit tests | n/a (SDK v1 support kept for compatibility window) |
| F16 | API surface | n/a | Redesign internals behind `/v1` | Versioned compatibility window; problem-details codes preserved | Contract tests per endpoint group; `contracts/fixtures/wire.json` cross-SDK | Legacy route handlers removed per endpoint after consumers verified |

## Compatibility adapters and removal conditions

| Adapter | Purpose | Removal condition |
| --- | --- | --- |
| `EventStore` trait with `RowLogStore` (existing tables) and `BlockStore` (new) implementations | Dual-read during storage migration; writes go to one canonical path | After backfill checksum verification and read parity for ≥1 release; legacy partitions dropped per retention |
| Rule evaluator trait (`LegacyEvaluator` / `PlannedEvaluator`) | Differential testing and staged rollout per workspace feature flag | After oracle corpus passes and production shadow comparisons agree; legacy crate removed |
| Read-model envelope adapter | Lets unchanged dashboard consume new endpoints | After dashboard consumes new envelope directly or compatibility layer has no traffic |
| Outbox bridge (legacy `journey_signals`/`jobs` → unified outbox) | Drains in-flight legacy work during cutover | After queues are empty and no legacy writer remains enabled |
| Storage format reader v0 (row log) | Reads un-compacted rows while blocks roll out | After all retained data is in blocks or expires according to retention |

## Migration sequencing constraint

No legacy implementation may be removed until: (1) its replacement passes the parity tests
against production-shaped fixtures; (2) a dual-run/shadow comparison shows no unexplained
divergence; (3) the rollback path in `migration/rollback-strategy.md` is exercised; (4) the
legacy writer is disabled and in-flight durable work is drained or explicitly expired.

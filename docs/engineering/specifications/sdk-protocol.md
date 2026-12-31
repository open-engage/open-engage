# SDK and wire protocol specification

Status: **Recommended** (ADR-005, ADR-006). Defines the HTTP ingestion protocol, receipt
v2/v1 compatibility, error semantics, SDK buffering/retry/backoff contract and cross-SDK
conformance vectors. Preserves current wire behavior.

Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §6, [ingestion-engine.md](ingestion-engine.md),
[event-model.md](event-model.md), [ADR-005](../adr/ADR-005-ingestion-transport-http-json.md),
[ADR-006](../adr/ADR-006-bounded-deduplication.md), tasks `ING-004`, `SDK-001`.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities

- Define the external wire contract for event ingestion used by web-js, iOS, Android,
  server-rust SDKs and any third-party client: endpoints, payload shapes, compression,
  receipt versioning, errors, limits, retry/backoff, stable IDs, buffering/durability.
- **Not** server internals ([ingestion-engine.md](ingestion-engine.md)); SDKs own local
  queues and delivery loops.

Current state [V]: endpoints `POST /v1/{identify,track,page,screen,group,alias,batch}`
(`apps/openengage/src/routes/api.rs`); `ingest:write` API key auth; body 512 KB, 2,500
records/batch; receipt v2 per-record results with v1 fallback; SDKs `sdks/web-js` (IndexedDB
queue), `sdks/ios`, `sdks/android` (persistent stores), `sdks/server-rust` (synchronous,
caller-driven outbox example, no offline queue by design); `contracts/fixtures/wire.json`
fixtures; `bench/sdk-pipeline` + `apps/openengage/tests/sdk_pipeline.rs` exercise receipt
v2/v1 fallback, dedupe replay, consent/delivery gate and Node web SDK.

## 2. Transport and endpoints (preserved)

| Aspect | Contract |
| --- | --- |
| Protocol | HTTPS REST JSON; optional `Content-Encoding: gzip` or `zstd` on requests; response JSON |
| Auth | API key (`ingest:write` scope) in existing header scheme [V]; never admin/secret keys in clients |
| Endpoints | existing single-event names + `batch`; no rename without versioned deprecation (OQ-14) |
| Batch body | ≤ 512 KB compressed/transfer bytes; ≤ 2,500 records; record fields per [event-model.md](event-model.md) |
| Content-Type | `application/json` (batch NDJSON accepted only where existing fixture supports it) |
| Timeouts | client request timeout + retry; server statement/request timeouts bounded |
| Streaming/gRPC | optional future extension, not mandatory (ADR-005/023); never required for parity |

- Default single-event endpoints normalize into the same envelope and share validation;
  endpoint-specific mapping preserved from current handlers/fixtures [V].
- Server may return `429` with `Retry-After` and `503` with `Retry-After`; clients honor it.

## 3. Receipt versioning and negotiation

- Negotiation preserves existing mechanism: clients sending the v2 negotiation header receive
  **receipt v2**; absent header → **receipt v1** fallback [V]. Exact header names/shapes
  frozen from `contracts/fixtures/wire.json` by `ING-004` (no silent rename).
- Receipt v2 (shape per existing contract): top-level status + per-record results with
  original index, `accepted | duplicate | rejected`, generated/preserved `eventId` where
  accepted/duplicate, error `{ code, message, field? }` for rejected; aggregate counts.
- Receipt v1 fallback preserves old shape/semantics (accepted count/ids as today [V]); it
  must never report records rejected/duplicate incorrectly. New clients use v2.
- Per-record dispositions map exactly to committed outcomes of chunk transactions
  ([ingestion-engine.md](ingestion-engine.md) §2/§6); partial success is reported honestly.
- Error responses (non-2xx request-level): existing HTTP statuses and problem-detail JSON
  `{ type/title/status/detail/code? }` preserved (`contracts/src` problem details [V]).
  Stable codes include `validation_failed`, `payload_too_large`, `unauthorized`,
  `forbidden`, `rate_limited`, `schema_violation`, `duplicate_conflict`.

## 4. Idempotency and stable IDs

- SDKs generate a stable `messageId` per logical event **once** (before first attempt) and
  reuse it across all retries/restarts; if absent, server generates `eventId` (UUIDv7) but
  cannot dedupe client retries by `message_id` — `event_id` from the response must be
  persisted by clients that retry.
- Dedupe window default 24 h (configurable; OQ-09). Clients must document retry horizon;
  beyond the window a replay can create a duplicate (explicit non-guarantee, ADR-006).
- Receipt validation before deleting local queue entries: only `accepted`/`duplicate` (or
  explicit permanent `rejected`) remove an event; transient failures keep it buffered.
- Server never relies on client-supplied `received_at`, `customer_id`, or tenant fields.

## 5. Client buffering, retry and backoff contract

All SDKs implement the same state machine, configurable limits:

| Behavior | Contract |
| --- | --- |
| Buffer | durable local store (IndexedDB / file / SQLite / caller outbox); bounded size/age; eviction policy documented/observable |
| Batching | configurable max records/bytes below server limits; split on limits |
| Retryable | network errors, timeouts, 429, 5xx, `Retry-After`; exponential backoff with full jitter; max attempts/age configurable |
| Non-retryable | 400/401/403/413/422 validation/auth errors — drop or dead-letter with visibility, never hot-loop |
| Stable IDs | generated before enqueue; persisted with event |
| Receipt handling | parse v2 (or v1 fallback), per-record disposition; retry only transient/unresolved |
| Concurrency | bounded concurrent requests; one flush at a time per queue or ordered |
| Shutdown | flush with timeout; persisted buffer survives process/app restart |
| Security | no admin/master keys in clients; TLS required in production; PII minimization at SDK config |

- `server-rust` remains synchronous/caller-driven by design [V] but exposes the same retry/
  backoff/idempotency helpers and outbox example; it is not required to have an internal
  offline queue.
- Offline buffers (web/iOS/Android) preserve events across restart and replay with same
  message IDs; tests labelled per SDK.

## 6. Conformance vectors and tests (SDK-001)

Shared vectors in `sdks/conformance/` (or `contracts/fixtures/` extension) with expected
request/response pairs and behavior traces:

1. **Wire**: payload normalization per endpoint, batch max limits, gzip/zstd encoding,
   receipt v2 and v1 fixtures, problem-detail errors/statuses.
2. **Retry/backoff**: deterministic clock/random fixture → exact backoff schedule with jitter
   bounds; `Retry-After` honored; max attempts.
3. **Ids**: stable `messageId` across retries/restart; receipt `eventId` persistence.
4. **Dedupe**: replay same batch → duplicate dispositions, no second event; window expiry
   case documented/tested against server testkit.
5. **Buffer durability**: enqueue → restart → flush; eviction bounds; shutdown timeout.
6. **Receipt handling**: accepted/duplicate/rejected/permanent errors; v1 fallback parse.

Each SDK has a labelled test lane (`web`, `rust`, `ios`, `android`) run in CI;
`./scripts/check-sdks.sh web` (+ android/ios in SDK CI) per [IMPLEMENTATION_HANDOFF.md](../IMPLEMENTATION_HANDOFF.md).
The server-side `sdk_pipeline` integration test runs against new engine minus legacy behavior.

## 7. Correctness invariants

- Wire compatibility: existing clients work unchanged across backend reconstruction;
  `ING-004` freezes fixtures before internals change.
- Receipt-to-commit consistency: dispositions never claim acceptance for uncommitted records.
- Idempotency within window: same message ID + retries → at most one event and one side effect.
- No client depends on legacy-only behavior (e.g., trigger rollups or v1-only fields absent
  in v2).

## 8. Limits and resource behavior

- Client-side hard caps at/below server limits (512 KB / 2,500 records [V]); backoff prevents
  retry storms; jitter; bounded buffer memory/disk; no unbounded in-memory queue.
- Compression: gzip/zstd output bounded; decompression limits on server documented in
  [ingestion-engine.md](ingestion-engine.md); clients don't rely on exceeding limits.

## 9. Security

- API keys scoped `ingest:write`, rotatable/revocable; never embedded admin keys; HTTPS/TLS
  required; optional certificate pinning documented for mobile; no PII in SDK logs by
  default; debug logging redacted.
- Server-owned fields cannot be spoofed; tenant derived from credentials if shared mode.

## 10. Migration requirements

- Protocol/versions remain backwards compatible during backend migration; adapters translate
  to new engine (`ING-004`); SDK changes are additive (v2 preferred, v1 supported until
  OQ-14 window closes).
- Conformance vectors added before server cutover; SDK pipeline baseline test must pass
  against new engine before legacy removal (`PROD-*`, `LEG-*`).

## 11. Observability (client + server)

Server metrics in [ingestion-engine.md](ingestion-engine.md); SDK telemetry (optional,
privacy-safe) for queue size, oldest event age, retries, drops, flush latency; no event
payloads in telemetry. Conformance tests assert protocol behavior independent of telemetry.

## 12. Acceptance criteria

- Receipt v2/v1 adapter and error codes/statuses match frozen fixtures; mixed batch and SDK
  pipeline baseline pass (`ING-004`).
- Shared conformance vectors for retry/backoff/jitter, stable IDs, receipt validation;
  labelled web/rust/iOS/Android tests pass; offline buffers preserve events across restart;
  no client depends on legacy-only behavior (`SDK-001`).

## 13. Open questions / dependencies

- OQ-09 dedupe window and client retry horizon; OQ-14 API compatibility window; OQ-16
  packaging for SDK release pipelines. Exact negotiation header/fixture details frozen in
  `ING-004` from current contracts.

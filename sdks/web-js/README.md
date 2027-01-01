# @openengage/web-js

Open-Engage browser SDK (v0.2.0): durable event queue, multi-tab delivery,
consent safety, identity isolation, and strict receipt-v2 validation.
Plain ESM + `src/index.d.ts`; no runtime dependencies.

## Quick start

```js
import { createClient } from "@openengage/web-js";

const client = createClient({
  writeKey: "oe_write_key",
  apiHost: "https://ingest.example.com",
});

const ack = await client.track("order_completed", { order_id: "ord_1" });
// ack.queued === true means the envelope was persisted before this resolved.
await client.flush();
```

Every accepted envelope is durable before its promise resolves. Storage
failure rolls back and returns `{ queued: false, reason: "storage_failed" }`
(or another explicit reason), never a false durable success.

## API support matrix

| Capability | web-js | Contract |
| --- | --- | --- |
| `identify`, `track`, `page`, `screen`, `group`, `alias` | Supported: persisted locally, sent FIFO via `POST /v1/batch` | §4.8 / 05 §2 |
| `consent({ grants })` | Local consent gate only; returns `serverSync: "requires_backend"`, no admin/consent HTTP call | 05 §2.6 |
| `flush()` | Supported; explicit `sent/duplicates/rejected/blocked/deferred/ambiguous/errors` summary | 05 §2.10 |
| `reset()` | New epoch + rotated anonymous ID; queued rows keep original identity/epoch; granted consents dropped, revocations preserved | 05 §2.7 |
| `forgetLocal()` / `shutdown()` | Supported; local wipe / stop accepting new records | 05 §2 |
| `registerDevice`, `unregisterDevice`, `deleteDevice` | Unsupported locally; returns `requires_backend: true` | 05 §2.10 |
| `listInAppMessages`, `markInAppRead`, `trackEngagement`, `engagementSummary` | Unsupported locally; returns `requires_backend: true` | 05 §2.10 |
| Server-side consent sync, push registration, in-app inbox, journeys/triggers | Requires backend | 05 §2 |

### Event catalog and triggers

The SDK does not validate event names against a server catalog and does not
evaluate journeys or triggers locally. `track(name, props)` sends the event
name and payload as supplied (subject to client-side payload size/shape and
consent checks); ingestion validates schema, identity, timestamp and
retention server-side. Unknown event names are delivered rather than
silently dropped client-side.

## Storage, quotas and eviction

Preferred backend is **IndexedDB**: each enqueue, cap update and identity/
consent write is transactional, and batch draining uses lease tokens with
conditional completion so multiple tabs do not double-send or let a stale
ACK delete a reclaimed row. `localStorage` v2 records are the fallback when
IndexedDB is unavailable; `persist: false` uses memory only and returns
`queued: true, durable: false`.

Inspect `client.storageState` (`backend`, `available`, `reason`,
`lastError`). Blocked opens (`blocked`), version changes, quota/transaction
failures and corruption are explicit; consent checks fail closed when
storage cannot be trusted.

Browser storage is still subject to browser quota, private-mode limits,
user clearing and eviction under storage pressure. The SDK bounds its own
queue with `maxQueueEvents` (default 5000), `maxQueueBytes` (default 4 MiB)
and `queueFullPolicy` (`drop-oldest` or `reject`), and surfaces drops via
`onQueueDrop` + `droppedCount`, but it cannot prevent OS/browser eviction.
Use `persist: false` only when losing the queue is acceptable; for critical
financial events use a backend outbox/reconciliation path.

## Legacy v1 migration (explicit opt-in)

Migration is **off by default**. To import a legacy `openengage:*:v1`
localStorage queue/identity/consent, pass both:

```js
createClient({
  writeKey,
  sourceNamespace: "app",       // also scopes the new keys/DB
  migrateLegacy: true,          // or the string "app" matching sourceNamespace
});
```

The legacy v1 keys are global (`openengage:queue:v1` etc.), so only enable
migration for the tenant/app that actually owns them. Import is verified by
reading back count, order, IDs and payloads before legacy keys are removed;
any partial write, verification mismatch, old-writer change or storage
failure rolls back and leaves legacy keys untouched. A persisted marker
prevents re-import. Corrupt legacy entries are salvaged with an explicit
`storage_corrupt` diagnostic.

## Consent behavior

`consent()` stores grants locally and never calls an admin/consent endpoint.
It returns `{ queued: true, local: true, serverSync: "requires_backend" }`
when accepted. Calls lacking a granted matching `{ channel, purpose }` are
gated locally; revocation is re-checked before flush, and blocked rows are
removed without sending and reported. `alias` is not gated. If consent
storage is corrupt or unwritable, enforcement fails closed for the session;
a concurrent revocation conflict returns `stale_consent` rather than being
overwritten. Server-side privacy actions remain the application backend's
responsibility.

## Batch receipts and ambiguous outcomes

Every batch request sends `X-OpenEngage-Receipt-Version: 2`.

**Only a valid HTTP `202` receipt settles rows.**

- Negotiated v2 receipts must have numeric `receipt_version: 2`, unique
  `results[]` indexes covering `0..N-1`, matching per-index `messageId`,
  consistent totals, and per-index `errors[]` agreeing with result
  status/code. `accepted` + `identity_quarantined` settles as accepted with
  a warning; `rejected` + `id_conflict` settles as terminal rejected.
- A v1 fallback is valid only when both `receipt_version` and `results` are
  absent and v1 totals/errors/indexes/IDs are consistent.
- One rejected item may carry several same-index field errors (e.g.
  multiple `schema_violation` fields); they are grouped and settled once.

**Ambiguous outcomes never delete or treat rows as accepted.** The rows are
retained with their original `messageId`, the lease is released with
bounded backoff, and one safe code-only `invalid_response` diagnostic
(status, no envelope/PII) is surfaced via `onError`:

- malformed or invalid `202` receipt;
- **any non-202 2xx**, including HTTP `200` with a valid-shaped receipt;
- **all whole-batch `409` responses**, including `409 duplicate_event`,
  single-item batches, and empty/malformed problem bodies. A whole-batch
  409 is not proof that every row is a duplicate.

Single-ingest endpoints (`/v1/track`, etc.) are not used by this SDK; their
`409 duplicate_event` semantics remain unchanged by the contract.

Recovery happens through the normal same-ID retry path when a later valid
`202` arrives. Retries preserve IDs and respect the persisted ambiguous
budget (`retryBudgetMs` minus `retrySafetyMarginMs`, default 24 h − 5 min);
never-attempted rows expire by `unattemptedTtlMs` (default 30 d). A clock
moving backwards cannot extend the deadline. Rows past the ambiguous
deadline are surfaced as expired-ambiguous via `onError` rather than resent
under a new ID.

## Auth pause (401/403)

HTTP `401` or `403` on `POST /v1/batch` pauses the queue instead of dropping
rows. The pause is persisted in queue metadata for the current credential
fingerprint (a one-way hash of `writeKey`; raw keys are never stored, and
queue/meta storage stays scoped by `apiHost` and `sourceNamespace`).

- Every queued row and its original `messageId` is preserved. The rejected
  claim is rolled back so `401`/`403` consumes no attempt, `firstAttemptAt`
  or ambiguous-retry budget, and TTL/retry-budget sweep is suspended while
  the pause is active.
- One safe Problem is surfaced via `onError(problem, null)` with code/count
  only (no envelope, PII, or server detail text). Reloading or flushing again
  with the same fingerprint reports nothing and sends no network request.
- `flush()` reports preserved rows in `deferred`, never `rejected` or
  `ambiguous`.
- When the `writeKey` fingerprint changes (for example after reload with a
  rotated key), the persisted pause is cleared, paused time is excluded from
  queued rows' TTL/retry-budget deadlines, and the same rows/`messageId`s are
  sent. The same metadata is shared across tabs using the same storage scope.

Non-retryable `400`, `410`, `415` and `422` batch responses keep their
remove/report semantics (counted `rejected`, `onError(problem, envelope)`).

## Tests and evidence

```sh
cd sdks/web-js
npm test
node scripts/browser-idb.mjs
```

`npm test` runs all `test/*.test.mjs` (unit + durable fake-IDB regression
tests) without network or services. `test/conformance.test.mjs` applies the
shared `sdks/conformance/` vectors (backoff/Retry-After, receipts, stable IDs,
eviction/shutdown durability). `scripts/browser-idb.mjs` starts a local
HTTP server and drives real headless Chrome IndexedDB for persistence,
reload, multi-tab lease/stale-ACK, receipt-v2 and explicit v1 migration
evidence. The capture-only pipeline smoke runs from the repo root:

```sh
node apps/openengage/tests/sdk_pipeline/web_sdk_smoke.mjs
```

## Known limits

- No service worker/background sync; delivery runs while a page/client is
  alive. Browser storage can be evicted or cleared despite durable acks.
- No server-side consent, push, in-app inbox or journeys/triggers sync;
  those operations explicitly return `requires_backend`.
- Event catalog/trigger enforcement is server-side; the SDK does not block
  unknown event names or evaluate journeys locally.

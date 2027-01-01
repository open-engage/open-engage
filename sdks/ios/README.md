# Open-Engage iOS SDK (`sdks/ios`, CARD-014)

Swift SDK mirroring web-js semantics (05 §2/§3.3): durable SQLite queue in
Application Support surviving termination, verified v1 JSONL/identity migration,
strict v1/v2 batch receipt validation, foreground + background URLSession flush,
identity-ack ordering, local-only consent with explicit `requires_backend`,
`openengage-ios` library name.

## Toolchain status (authoring environment, 2026-12-30)

Verified on this machine (macOS host, Swift 6.2.4, Xcode present):

```bash
cd sdks/ios
swift test --package-path sdks/ios --scratch-path /tmp/oe-phase01.KIdPtd/swift   # 28 XCTest cases pass (macOS host)
xcodebuild test -scheme OpenEngageSDK \
  -destination 'platform=iOS Simulator,id=<fresh temp UDID>' \
  -derivedDataPath /tmp/oe-phase01.KIdPtd/derived-ios-sim                     # 28 XCTest cases pass (iOS Simulator)
xcodebuild build -scheme OpenEngageSDK -destination 'generic/platform=iOS' \
  CODE_SIGNING_ALLOWED=NO -derivedDataPath /tmp/oe-phase01.KIdPtd/derived-ios-generic  # BUILD SUCCEEDED
```

`swift test` runs the pure-logic + fake-transport suite on the Mac host
(Package.swift lists macOS 12 for that purpose) and consumes the shared
`sdks/conformance/` vectors (backoff/Retry-After, receipts, stable IDs across
retry/restart, eviction/shutdown durability). The iOS Simulator suite runs
the same 28 tests on a fresh temporary device (deleted after the run). Remaining
device-only evidence: pinned simulator integration (SDK-042 terminate offline →
relaunch → events once, FIFO), real background URLSession relaunch/`handleEvents`,
APNs device token registration against a live server, and file-protection
behavior on device.

## Durable queue, migration and receipts

- `openengage-v2.sqlite` (WAL, `synchronous=FULL`, sandbox-private) stores
  records, identity, consent, and metadata in one transactional store.
  `queue-v1.jsonl` / `identity-v1.json` are migrated line-by-line and verified
  by read-back before the legacy files are removed; corrupt/duplicate lines are
  reported as `storage_corrupt` and valid lines are kept. Failed verification
  leaves the legacy file untouched and rolls back unverified rows.
- Appends stay truthful: storage failures return `notQueued(reason:
  "storage_failed")`; an ambiguous append re-reads by `messageId` and accepts
  only the exact envelope; same ID with a different payload returns
  `id_conflict`.
- Batch drains send `X-OpenEngage-Receipt-Version: 2`. v2 receipts require
  per-index `results` with the exact submitted `messageId` (or null where the
  submitted ID is invalid), `duplicate_event` duplicate codes, accepted
  `identity_quarantined` warnings, terminal rejected `id_conflict` per item,
  and consistent field-error entries. Multiple errors for one rejected index
  (same code, different fields) are valid and preserved; contradictory or
  malformed ACKs delete nothing and retry the same IDs. Missing-header v1
  fallback is accepted only when v2 fields are absent and totals/errors are
  valid.
- `POST /v1/batch` settles accepted/duplicates/rejections only on a valid HTTP
  `202` receipt. Every whole-batch `409` (single-item and multi-item
  `duplicate_event`, empty/malformed body, other conflicts) and every non-202
  2xx (including `200` with a receipt-shaped body) is ambiguous: rows and the
  same `messageId`s are retained with bounded backoff and a safe
  `invalid_response` diagnostic (status preserved, envelope nil, no body detail
  or PII). Only a later valid `202` settles them. Single-request endpoints keep
  their `409 duplicate_event` semantics.
- Ambiguous network/5xx/malformed-ACK outcomes retry with the same `messageId`
  until `firstAttemptAt + retryBudgetMs - retrySafetyMarginMs` (default 24h -
  5min), then drop with `retry_budget_exhausted`. Never-attempted rows use the
  separate `unattemptedTtlMs` (default 30d, `queue_expired`). The persisted
  high-water mark prevents clock rollback from extending deadlines.
- Background uploads use a persisted token→messageId mapping and response
  files. Completion, release and side effects require the exact active lease
  token and exact message IDs/seqs: stale callbacks from a replaced lease or a
  forgotten/re-enqueued `messageId` cannot delete/release newer rows or claim
  success, and emit no diagnostics/counters. Background results follow the same
  strict `202` receipt rule; malformed/409/non-202 2xx stay ambiguous and retry.
  `400/410/415/422` (and single-item `413`) remain non-retryable removals.
  Host calls `client.handleBackgroundEvents(completionHandler:)` from
  `application(_:handleEventsForBackgroundURLSession:)`; the SDK reconciles
  persisted receipts, flushes, then invokes the completion handler.
- Host isolation: `apiHost` is normalized (trimmed, trailing slash removed;
  default `http://localhost:8080` keeps the legacy root paths), and every other
  host gets a hashed `hosts/host-<hex>` scope for the queue DB, identity,
  consent, background registry/responses/bodies, and a host-scoped background
  URLSession identifier. No cross-host replay.

## Consent, identity and privacy

- `consent()` persists local consent only and returns
  `serverSync: "requires_backend"`; it never calls admin consent endpoints.
  Local consent gates new capture (unknown purpose/channel fails closed once
  consent is configured), while revocations block pending matching rows before
  any wire call. Corrupt or unwritable consent fails closed.
- `reset()` best-effort flushes, rotates the anonymous ID/epoch, strips granted
  consent (keeping denials/revocations), and never rewrites queued envelopes
  with the new identity. `forgetLocal()` clears queue, identity, consent and
  background artifacts. `requestErasure` / `requestProfileExport` return
  `requires_backend`.
- `registerDevice(..., platform: "ios")` defaults `provider` to `apns`; other
  platforms omit it unless explicitly provided.
- HTTP `401`/`403` from `/v1/batch` (foreground or background) pauses the queue
  instead of dropping rows: every row and original `messageId` is preserved,
  no attempt/backoff is consumed, `400/410/415/422` keep their non-retryable
  removal semantics, and one safe code-only Problem is surfaced (no envelope
  detail/PII). The credential fingerprint (`sha256(writeKey)`) is persisted;
  the queue stays paused with no requests while the key/source is unchanged
  (including reload) and resumes the same `messageId`s when the key changes.

## Usage

```swift
let client = OpenEngageClient(config: OpenEngageConfig(writeKey: "oe_..."))
await client.identify(userId: "u_123", traits: ["plan": "pro"])
await client.track(event: "cart_item_added", properties: ["sku": "SKU-1"])
let consent = await client.consent(ConsentInput(grants: [
    ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
]))
// consent.local == true, consent.serverSync == "requires_backend"
_ = await client.flush()
```

The write key lives in app config only and is never logged. Store files are
app-sandbox private with `.completeUntilFirstUserAuthentication` protection
on iOS. No auto-capture, no extra endpoints, no third-party requests.

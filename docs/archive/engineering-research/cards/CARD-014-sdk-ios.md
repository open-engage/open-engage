# CARD-014 — SDK ios (Swift)

## Header

| Field | Value |
|---|---|
| ID | CARD-014 |
| Title | SDK ios (Swift, `sdks/ios`) |
| Priority | P1 |
| Target packages | `sdks/ios` |
| Depends on | CARD-003 |
| Status | READY |

## Outcome

Swift iOS SDK mirroring web-js semantics: `init, identify, track, page, reset,
flush, consent`; durable on-device FIFO queue surviving app termination;
foreground auto-flush; `messageId` stable across retries. Out of scope: push
(APNs), auto-capture, background modes beyond documented foreground flush.

## Contracts

- Config: `writeKey` (required), `apiHost`, `flushIntervalMs=10000`,
  `flushAt=20`, `maxQueueEvents=5000`, `maxQueueBytes=4194304`, `persist=true`,
  `onError`, `onQueueDrop` `[UNVERIFIED exact Swift API names — pin in PR,
  semantic contract = 06 §7.3]`.
- Envelopes = 06 §7 common, library `openengage-ios` (version pin in PR).
  Batch `{"batch":[…]}` ≤2500/≤512000B, FIFO drain.
- Auth `Authorization: Bearer <writeKey>`; retry matrix = CARD-012 (429
  Retry-After; 5xx backoff; 409 accepted; other 4xx drop+onError; 202 per-record).
- Queue persistence: durable on-device store (lib choice `[UNVERIFIED]`) proving
  survival across termination (SDK-042 simulator). Identity-ack ordering +
  `reset()` = web-js semantics (SDK-044/045).
- Tests: XCTest unit + simulator integration via `xcodebuild test`
  `[UNVERIFIED: runner image/simulator version — verify before READY merge]`.

## Edge Cases & Failure Modes

- Background→foreground flush once each (SDK-046); termination mid-batch resends
  same `messageId`s after relaunch (server dedupe).
- Queue caps drop oldest with callback+count (SDK-047); consent-denied queues
  nothing (SDK-048).

## Security & Privacy Controls

- Write key in app config/Keychain guidance only; never logged.
- Queue store app-sandbox private; no auto-capture; no extra endpoints.

## Mandatory Real Tests

SDK-040, SDK-041, SDK-042, SDK-043, SDK-044, SDK-045, SDK-046, SDK-047,
SDK-048, SDK-049.

## Definition of Done (DoD)

- [ ] SDK-042 simulator: terminate offline → relaunch → 3 events once, FIFO.
- [ ] XCTest suite green in CI `sdk` on pinned simulator image.
- [ ] Coverage ≥85% lines `[UNVERIFIED tool — pin in PR]`.
- [ ] All Mandatory Real Tests pass in CI `sdk`, linked.

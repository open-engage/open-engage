# CARD-013 — SDK android (Kotlin)

## Header

| Field | Value |
|---|---|
| ID | CARD-013 |
| Title | SDK android (Kotlin, `sdks/android`) |
| Priority | P1 |
| Target packages | `sdks/android` |
| Depends on | CARD-003 |
| Status | READY |

## Outcome

Kotlin Android SDK mirroring web-js semantics: `init, identify, track, page,
reset, flushNow/flush, consent`; durable on-disk FIFO queue surviving process
death; connectivity/foreground auto-flush; `messageId` stable across retries.
Out of scope: push (FCM/APNs), auto-capture, background-work guarantees beyond
documented foreground/connectivity flush.

## Contracts

- Config: `writeKey` (required), `apiHost`, `flushIntervalMs=10000`,
  `flushAt=20`, `maxQueueEvents=5000`, `maxQueueBytes=4194304`, `persist=true`,
  `onError`, `onQueueDrop` callbacks `[UNVERIFIED exact Kotlin API names — pin
  in PR description, semantic contract = 06 §7.2]`.
- Envelopes = 06 §7 common, library `openengage-android` (version pin in PR).
  Batch `{"batch":[…]}` ≤2500 items/≤512000B per request (server caps), drained FIFO.
- Auth `Authorization: Bearer <writeKey>`; retry matrix = CARD-012 (429
  Retry-After; 5xx backoff `min(60000,1000·2^n)`+jitter; 409 accepted; other
  4xx drop+onError; 202 per-record).
- Queue persistence: durable store (lib choice `[UNVERIFIED]` — file/SQLite;
  must survive process kill, proven SDK-022 on emulator). Identity-ack ordering
  and `reset()` semantics identical to web-js (SDK-024/025).
- Test strategy (locked in 06 §2): **Robolectric** PR gate for unit/queue logic;
  **instrumented emulator** for process-death persistence (nightly+release).
  `[UNVERIFIED: Robolectric/emulator versions — verify before READY merge]`

## Edge Cases & Failure Modes

- Offline→online and background→foreground flush once each, no duplicates (SDK-026).
- Queue caps drop oldest with callback+count (SDK-027); consent-denied queues nothing (SDK-028).
- Process death mid-batch: unacked envelopes re-sent with same `messageId`s (server dedupe).

## Security & Privacy Controls

- Write key in app config only; never logged. Queue store app-private.
- No auto-capture of screens/clicks; no third-party analytics endpoints.

## Mandatory Real Tests

SDK-020, SDK-021, SDK-022, SDK-023, SDK-024, SDK-025, SDK-026, SDK-027,
SDK-028, SDK-029.

## Definition of Done (DoD)

- [ ] SDK-022 emulator: kill process offline → relaunch → 3 events once, FIFO.
- [ ] Robolectric suite green on PR; emulator suite green nightly/release.
- [ ] Coverage ≥85% lines `[UNVERIFIED tooling — JaCoCo pin in PR]`.
- [ ] All Mandatory Real Tests pass in CI `sdk` (+nightly emulator), linked.

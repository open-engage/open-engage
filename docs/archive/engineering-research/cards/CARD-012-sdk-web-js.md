# CARD-012 — SDK web-js

## Header

| Field | Value |
|---|---|
| ID | CARD-012 |
| Title | SDK web-js (`sdks/web-js`) |
| Priority | P0 |
| Target packages | `sdks/web-js` |
| Depends on | CARD-003 |
| Status | READY |

## Outcome

Browser SDK: `init, identify, track, page, reset, flush, consent`; no
auto-capture. Durable offline queue in localStorage, UUID `messageId` per
envelope reused on retry, 10s batch flush, identity-ack ordering. Out of
scope: auto-capture, IndexedDB (localStorage only v0.1), push/in-app.

## Contracts

- Init opts: `writeKey` (required), `apiHost`, `flushIntervalMs=10000`,
  `flushAt=20 (1–250)`, `maxQueueEvents=5000`, `maxQueueBytes=4194304`,
  `persist=true`, `onError(problem,envelope)`, `onQueueDrop(envelope)`.
- Storage keys exactly `openengage:queue:v1`, `openengage:identity:v1`,
  `openengage:anonymous_id:v1`, `openengage:consent:v1`.
- Envelopes per 06 §7 common: `type,messageId,timestamp(Z),anonymousId,context
  {library:{name:"openengage-web-js",version:"0.1.0"},page?,userAgent,locale,
  timezone}`; `track{event,properties}`, `identify{userId,traits}`,
  `page{name?,properties}`; batches `{"batch":[…]}` drained FIFO ≤250 events
  and ≤400000B/request; per-event ≤32768B enforced pre-send.
- Auth: `Authorization: Bearer <writeKey>` (ingest scope `ingest:write`).
- Retry: 429→wait `Retry-After` (1s–3600s); 5xx→`min(60000,1000·2^n)ms`+0–200ms
  jitter; 409 duplicate→accepted/remove; 202 partial→per-record resolve;
  other 4xx→drop + `onError` per envelope. `flush()` resolves after response
  with `{sent,duplicates,rejected,errors}`; offline→events stay queued.
- Queue survives page reload **and browser restart with same profile**;
  `reset()` clears identity+rotates anon but **not** queued envelopes;
  identity-ack: track withheld until pending identify acked (SDK-006/008).
- `visibilitychange=hidden` triggers flush attempt + persistence.

## Edge Cases & Failure Modes

- Queue caps: oldest dropped with `onQueueDrop` + `droppedCount` (never silent).
- `persist:false` → memory-only, loss on reload documented (SDK-009).
- Consent all-false → every call resolves `{queued:false,reason:"consent_denied"}`,
  nothing queued/sent (SDK-015).
- Server 400 for identify → held track stays queued same messageId; non-retryable
  4xx drops with onError (SDK-006/010).

## Security & Privacy Controls

- Write key only; never logs traits/properties; storage keys hold queue+identity
  ids only (no card/PII beyond user-supplied traits the app itself passed).
- No third-party requests; no auto-capture listeners installed (SDK-011).

## Mandatory Real Tests

SDK-001, SDK-002, SDK-003, SDK-004, SDK-005, SDK-006, SDK-007, SDK-008,
SDK-009, SDK-010, SDK-011, SDK-012, SDK-013, SDK-014, SDK-015, API-018,
API-019 (server-side acceptance of real SDK + Segment fixtures).

## Definition of Done (DoD)

- [ ] SDK-003 reload persistence in real Chromium (Playwright), FIFO+ids exact.
- [ ] SDK-006 ordering proven against delayed/failing identify server.
- [ ] Coverage web-js ≥90% stmts / ≥85% branches (06 §1).
- [ ] All Mandatory Real Tests pass in CI `sdk`, linked.

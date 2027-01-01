# SDK conformance vectors

Shared, language-neutral fixtures for `docs/engineering/specifications/sdk-protocol.md` §6,
consumed by each SDK's labelled test lane (`scripts/check-sdks.sh web|rust|ios|android`).

| File | Contract | Consumed by |
| --- | --- | --- |
| `backoff.json` | Retry delay `min(60000, 1000 * 2^attempt) + jitter(0..200)`; `Retry-After` numeric seconds clamped `1..3600` (default `1`); retention budgets | All four SDKs |
| `receipts.json` | Strict v2 receipt validation and v1 fallback; invalid receipts close no rows | All four SDKs |
| `ids.json` | Stable `messageId` across retry and process restart | web-js, iOS, Android (offline queues); retry trace for server-rust |
| `durability.json` | Shared queue/batch defaults, bounded eviction (`drop_oldest`), shutdown refusal, persisted pending events | web-js, iOS, Android; server-rust checks the shared constant defaults |

Notes:

- Receipt cases derive from the frozen ING-004 fixtures in
  `crates/contracts/fixtures/wire.json` and add strict v2/v1 edge cases. A receipt is
  applied against the `submitted` message IDs in each case.
- `identity_quarantined` is an accepted-with-warning code and can never be a `rejected`
  result code; `duplicate_event` is the only valid `duplicate` code.
- `receipts_v2` batch results do not carry a per-item `eventId`; clients persist and reuse
  `messageId` as the dedupe key across retries/restarts.
- `server-rust` is synchronous caller-driven with no offline queue by design; its outbox
  example owns durability, so only the retry/backoff, receipt and budget vectors plus the
  retry trace apply.
- Clients document their retry horizon: attempted rows retry with the same `messageId` until
  `firstAttemptAt + 24 h − 5 min`; never-attempted rows expire at 30 days. Replaying after
  the dedupe window can create a duplicate (explicit non-guarantee, ADR-006).

Adding a vector is a protocol change: update the JSON here, then make every lane consume it.

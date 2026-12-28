# CARD-003 — Ingestion API + idempotency ledger + quotas

## Header

| Field | Value |
|---|---|
| ID | CARD-003 |
| Title | Ingestion API + idempotency ledger + quotas |
| Priority | P0 |
| Target packages | `apps/api`, `crates/engine`, `crates/storage` |
| Depends on | CARD-002, CARD-004, CARD-010 |
| Status | READY |

## Outcome

Segment-compatible ingest: `POST /v1/{identify,track,page,screen,group,alias,batch}`
scope `ingest:write`. Every call answers explicitly (no silent drop): single
200 or 409-duplicate or 202-quarantined; batch 202 with per-record errors.
Mandatory micro-batching ≥50 events/tx (≤500 or 5ms), ack only after commit.
Idempotency: ingest `messageId` dedupe (24h) + admin `Idempotency-Key` replay
store (`app.idempotency_keys`, mismatch → 409). Quotas via sharded
`app.usage_counters` → 429+`Retry-After`. Out of scope: journey execution
(CARD-006 reads signals), tenant scoping.

## Contracts

- Single success 200 `{accepted:true,duplicate:false,quarantined:false,
  event_id,message_id,user_id,received_at}`; `event_id`=client UUID messageId
  else server v7; raw messageId ≤100 chars in `events.message_id`.
- Duplicate single → 409 `duplicate_event` (`errors[0].field=messageId`),
  **even if payload differs**; no event/dirty/signal rows. Batch → counted
  `duplicates` + `errors[]` entry. Invariant `received==accepted+duplicates+rejected`.
- Strict-schema violation (opt-in `events.event_schemas`) → single 202
  `accepted:false,quarantined:true,errors[0].code=schema_violation`; batch
  per-record. Quarantine row in `events.event_quarantine` (redacted+sha256).
- One tx per micro-batch: validate → `events.ingest_dedupe` ON CONFLICT DO
  NOTHING → event/identity writes → `segments.segment_dirty_users` upsert →
  `journeys.journey_signals`/outbox. Fault before commit → 500, 0 rows.
- Limits (CARD-001 registry): single 32768B→413 above; batch envelope 512000B,
  2500 items (2501→422), item>32768B→per-record `payload_too_large`;
  `timestamp` future>300s→422 `invalid_timestamp`, older than retention→422
  `event_out_of_retention`; missing identity→400 `missing_identity`;
  Content-Type≠json→415. Unknown top-level fields ignored (not stored/echoed).
- Admin idempotency (`Idempotency-Key` 1–255 visible ASCII, non-ingest
  POST/PUT/PATCH/DELETE): same key+method+path+sha256(body) ≤24h → byte-identical
  replay + `Idempotent-Replayed:true`; different body → 409
  `idempotency_key_conflict`; in-flight → wait ≤5s then replay, else 409
  `idempotency_in_progress`+`Retry-After:1`; only 2xx/4xx cached.
- Rate headers on all but healthz/readyz: `X-RateLimit-Limit/Remaining/Reset`;
  429 `rate_limited` (request) / `quota_exceeded` (event/monthly quota).

## Edge Cases & Failure Modes

- Dedupe after 24h cleanup: UUID messageId still dedupes via events PK;
  non-UUID becomes new event (INT-012).
- Shared-identifier conflict → 200 `quarantined:true`, no auto-merge (CARD-004).
- kill-9/PG-restart mid-ingest: acked==persisted exactly once (CONC-007/008).
- Poison single record never fails batch mates (per-record codes, INT-013).

## Security & Privacy Controls

- Auth via CARD-010 middleware (Bearer/X-Write-Key/Basic on ingest only).
- PII-classified property keys stripped to vault (CARD-004), never in events;
  errors/logs PII-free (API-022, SEC-009). Erased-user ingest → new profile,
  suppression still blocks sends (INT-027).

## Mandatory Real Tests

API-004, API-007, API-008, API-009, API-010, API-011, API-012, API-018,
API-019, API-020, API-025, API-026, API-031, API-036, API-043, API-047,
API-048, INT-010, INT-011, INT-012, INT-013, INT-014, INT-015, INT-016,
INT-017, INT-018, INT-019, INT-116, CONC-001, CONC-002, CONC-007, CONC-008,
CONC-022, SEC-007, PERF-001, PERF-002, PERF-013.

## Definition of Done (DoD)

- [ ] INT-011: 3rd send with different payload still 409, counts==1 everywhere.
- [ ] INT-018/PERF-013: ≥50 events/commit measured via `xact_commit`, none >500.
- [ ] INT-116: same-key-different-body on segment/message/erasure → 409, 0 new rows.
- [ ] CONC-007/008: acked set == persisted set after kill/restart.
- [ ] All Mandatory Real Tests pass in CI `contract`+`integration`+`chaos`, linked.

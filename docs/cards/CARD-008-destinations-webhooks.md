# CARD-008 — Destinations: signed webhooks + Destination port + mock

## Header

| Field | Value |
|---|---|
| ID | CARD-008 |
| Title | Destinations: signed webhooks + Destination port + mock (Meta OUT_OF_SCOPE_V1 stub note only in trigger) |
| Priority | P0 |
| Target packages | `crates/connectors`, `crates/engine`, `apps/api`, `apps/worker` |
| Depends on | CARD-002, CARD-007, CARD-010 |
| Status | READY |

## Outcome

`Destination` port with exactly one real v0.1 adapter: **signed outbound
webhooks** (`delivery.destinations type=webhook`, `delivery.outbound_webhook_events`)
plus a **mock destination** used in CI/tests (records calls, `Delete(user_id)`
on erasure). Journey `webhook` nodes and direct triggers use the same path
through `ActivationPolicyGate`. Trigger note only: a Meta adapter becomes
in-scope in v0.2 when golden path is green **and** a design partner requires
Meta **and** webhook+CSV measured insufficient — no Meta code, config, or
credential handling in v0.1.

## Contracts

- CRUD scope `admin` writes / `read` reads: `POST /v1/destinations {name,
  endpoint_url,event_types[],signing_secret,concurrency_limit,timeout_ms,
  max_attempts}` → 201 (secret returned **only** here/rotation; stored as
  AES-256-GCM ciphertext under env master key, never plaintext);
  `PATCH` (rotate → audit `destination.secret.rotated`); `DELETE`→204;
  GET never returns secret (only `signing_secret_prefix`).
- `POST /v1/destinations/{id}/test` scope `admin` → signed `destination.test`
  delivery, 200 `{destination_id,delivered,http_status,latency_ms,
  response_body_preview,error}`.
- Delivery headers: `X-OpenEngage-Event-Id, -Event-Type, -Delivery-Id,
  -Attempt, -Timestamp, -Signature: v1=<64hex>` where
  `sig=HMAC_SHA256(secret_utf8, timestamp+"."+raw_body)` (API-016/017 vectors).
  Body exactly `{event_id,type,occurred_at,data}` — 9 types:
  `journey.entered|completed|exited, message.sent|delivered|bounced|failed,
  segment.membership.changed, profile.deleted` (payloads API-038). No tenant field, no raw PII.
- `ActivationPolicyGate` (webhooks/destinations only): erased→cancelled
  `user_erased`; latest `(webhook,analytics)` consent denied/revoked→cancelled
  `consent_required`; webhook suppression→cancelled `suppressed`. **Frequency
  caps and quiet hours never apply** (INT-081). Per-destination concurrency,
  retries backoff `[5,30,120,600,3600,21600,86400]±20%` (Retry-After wins,
  cap 86400), → `dead` at max_attempts with `dead_lettered_at`.
- `GET /v1/destinations/{id}/deliveries?status=` scope `read`;
  `POST …/deliveries/{delivery_id}/replay` scope `admin` → 202 new row
  `pending,attempts=0,replay_of=<orig>` same `event_id`; pending/delivered→409
  `delivery_not_replayable`; unknown→404 `delivery_not_found`.
- Outbound SSRF policy (create/update **and every delivery attempt**): 422
  `destination_url_blocked` `errors[0].field=url` exact reason codes (§06 §8.2);
  delivery-time block → `dead/ssrf_blocked`, 0 connections to private targets;
  redirects never followed; pinned vetted IP + TLS SNI; response cap 65536B.

## Edge Cases & Failure Modes

- One destination slow/dead never blocks another (INT-085); poison destination
  → DLQ `dead`, queue flows (CONC-023 pattern).
- Endpoint flaps 500→200: retries then replay delivers exactly the logical event.
- Dedupe: unique (destination, dedupe_key) per logical event; replays mint new
  rows linked by `replay_of`, never duplicate the same attempt row.
- Erasure: pending rows cancelled, mock/webhook `Delete` enqueued (INT-088).

## Security & Privacy Controls

- Write/test/replay `admin`; reads `read`. Secret ciphertext only at rest;
  rotation audited; secret never in GET/logs/errors (SEC-006/012).
- SSRF corpus SEC-002 (30 vectors) is release-blocking for this card.
- Payloads refs/hashes only — no raw email/phone anywhere outbound.

## Mandatory Real Tests

API-016, API-017, API-038, INT-081, INT-083, INT-084, INT-085, INT-086,
INT-087, INT-088, SEC-002, SEC-006, REL-03.

## Definition of Done (DoD)

- [ ] API-017 fixed signature vectors pass; 1-byte tamper fails verify.
- [ ] INT-084: 8 attempts → dead → replay → delivered, audit row present.
- [ ] INT-081: caps exhausted+quiet hours still deliver webhook (ok case).
- [ ] SEC-002: private-listener accept count == 0 for every blocked vector.
- [ ] All Mandatory Real Tests pass in CI `integration`+`security`, linked.

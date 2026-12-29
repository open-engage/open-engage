# CARD-015 — SDK server-rust

## Header

| Field | Value |
|---|---|
| ID | CARD-015 |
| Title | SDK server-rust (`sdks/server-rust`) |
| Priority | P0 |
| Target packages | `sdks/server-rust` |
| Depends on | CARD-003 |
| Status | READY |

## Outcome

Async Rust server SDK: `identify, track, page, screen, group, alias, batch,
flush` against the same ingest endpoints; typed `Problem` errors; bounded
retries honoring 429/`Retry-After`; client-side batch chunking; generated
UUIDv7 `messageId` when caller omits it. Out of scope: offline durability
(server callers own retry policy — SDK-066 makes loss explicit, never silent),
any non-ingest endpoints.

## Contracts

- Client opts: `api_host`, `write_key` (sent as `X-Write-Key` by default;
  Bearer supported), `max_retries=3`, timeout, `flush` semantics per SDK-066.
- Envelopes = 06 §7 common (`context.library.name="openengage-server-rust"`,
  version pinned in crate). Caller-supplied `messageId` honored; else UUIDv7
  generated once per call and reused across that call's retries.
- Retries: 429→wait `Retry-After` (≥1s); 5xx/network→exponential backoff to
  `max_retries`; 400/401/403→no retry, typed `Problem{type,title,status,
  detail,instance,code,request_id,errors}`; cancellation stops promptly.
  Oversized batch auto-splits ≤2500 items / ≤512000B (SDK-061); >32768B single
  event surfaces error without poisoning batch mates (SDK-069).
- 202 mixed batch → per-index accepted/rejected surfaced (SDK-067), rejected
  not retried; 409 duplicate → surfaced as duplicate result, server count==1 (SDK-062).

## Edge Cases & Failure Modes

- Accept-then-502: retry same messageId → exactly 1 server event (SDK-062).
- Drop/shutdown with queued batch: `flush().await` drains or returns explicit
  `{queued_count, message_ids}` error — zero silent loss (SDK-066).
- `read`-scope key: 403 `insufficient_scope` typed, once, no retry (SDK-068).

## Security & Privacy Controls

- Keys from caller config/env only; client never logs keys or payloads.
- TLS to `api_host` verified (no insecure default); no redirects followed silently.

## Mandatory Real Tests

SDK-060, SDK-061, SDK-062, SDK-063, SDK-064, SDK-065, SDK-066, SDK-067,
SDK-068, SDK-069, API-019.

## Definition of Done (DoD)

- [ ] SDK-060 race-clean with 32 concurrent tasks (`cargo test`, abort-safe).
- [ ] SDK-061/069 chunking+boundaries proven against real server row counts.
- [ ] SDK-066 explicit-loss contract documented in crate README (no silent drop).
- [ ] All Mandatory Real Tests pass in CI `sdk`, linked.

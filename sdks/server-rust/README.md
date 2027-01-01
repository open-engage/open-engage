# Open-Engage server-side Rust SDK (`sdks/server-rust`, A07)

Async call-and-await client over the ingest API (`X-Write-Key`, `/v1/{identify,track,page,screen,group,alias}` and `/v1/batch`) plus the authenticated consent/profile helpers. `openengage-server-rust` **has no offline queue** (0 persisted, 0 buffered): callers that need durability persist their own intent and retry with the same `messageId`; server dedupe makes that safe. `flush()` returns an all-zero result and `reset()` is a no-op (call-shape parity only).

This crate is for customer backends only. Client SDKs (web/mobile) hold local consent state, never a privileged/admin key, and report server-side operations they cannot perform as `requires_backend`.

## Test and lint

```sh
cargo test --locked -p open-engage-sdk
cargo clippy --locked -p open-engage-sdk --all-targets -- -D warnings
```

`tests/client.rs` covers envelope parity, stable IDs/timestamps, strict single and batch receipts (including the shared `crates/contracts/fixtures/wire.json` `receipts_v2` cases and multi-field rejections), partial/ambiguous/unattempted outcomes, retry budgets and 409/non-202 status handling. `tests/conformance.rs` applies the shared `sdks/conformance/` backoff, Retry-After, budget, receipt and default-limit vectors; the stable-ID retry trace is in `tests/client.rs`. `backoff_delay_with_jitter` and `retry_after_delay` expose the retry timing helpers.

PostgreSQL outbox tests (`tests/outbox_pg.rs`) create a fresh disposable database per test and skip in plain local runs when neither database env var is configured. A set `OPENENGAGE_TEST_DATABASE_URL` with no usable `psql`, or an explicitly set broken `OPENENGAGE_PSQL`, fails the tests visibly instead of skipping. Point the env var at a role that may `CREATE DATABASE`; `OPENENGAGE_PSQL` can select a non-PATH `psql` binary:

```sh
OPENENGAGE_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:5432/postgres \
  cargo test --locked -p open-engage-sdk --test outbox_pg
```

## Calls, stable IDs and timestamps

Single calls keep their original signatures and generate a UUIDv7 `messageId` when none is supplied. To make retries idempotent, pass a caller-owned `messageId` and original timestamp via the `*_with` methods and `CallOptions`, or use `send_item(BatchItem, CallOptions)`:

```rust
use open_engage_sdk::{CallOptions, Client, ClientConfig};
use serde_json::json;

let client = Client::new(ClientConfig::new("oe_...").with_api_host("https://api.example.com"));

let options = CallOptions::new()
    .with_message_id(&order_event_id)
    .with_timestamp(&occurred_at);
let ack = client
    .track_with("u_1", "order_completed", json!({"order_id": "o-1"}), options)
    .await?;
```

Retries reuse the same request body. A 2xx response must be a JSON object with a boolean `accepted` (and valid field types); empty, non-JSON or missing-`accepted` 2xx bodies return `invalid_response` instead of being coerced to success. `IngestAck` carries field `errors[]`, `duplicate`, `quarantined` and the fallback `message_id`/`user_id`. A single `409 duplicate_event` is surfaced as typed `Problem { code: "duplicate_event" }` and is not retried; it remains ambiguous about whether the original payload was identical.

`ClientConfig` defaults: `max_retries = 3`, `request_timeout = 10 s`, `max_in_flight = 16` (semaphore across concurrent calls on one cloned client). Retry matrix: `429` honors `Retry-After` (default 1, clamp 1–3600 s); `409 idempotency_in_progress` retries after 1 s; `408`, `5xx`, network and timeout use `min(60 s, 1 s * 2^attempt) + 0–200 ms` jitter within `max_retries`; other 4xx are never retried. Dropping the future cancels in-flight retries without fabricating a result; a caller outbox must keep the row until it reconciles.

**Worker retry guidance:** callers with their own outbox retry loop should set `with_max_retries(0)` so SDK and worker attempts are not multiplied. `examples/customer_outbox.rs` does this.

## Batches and per-item outcomes

`batch(Vec<BatchItem>)` keeps its `Result<BatchResult, Error>` signature and internally chunks to ≤250 items / ≤400,000 B (published envelope bytes); a single item over 32,768 B is rejected client-side as `payload_too_large` while its batch mates still send. Every chunk sends `X-OpenEngage-Receipt-Version: 2` and validates the receipt against that chunk's submitted message IDs.

For partial progress use `batch_with_outcomes(Vec<BatchItem>) -> BatchOutcome`:

- `confirmed`: terminal `BatchItemReceipt`s at original indices (`accepted`, `duplicate`, or `rejected`, with `code` such as `identity_quarantined`, `duplicate_event` or `id_conflict`; `chunk: None` for client-side rejection).
- `ambiguous`: sent (or possibly sent) but receipt not confirmed; **keep the original `message_id` for any same-ID retry**.
- `unattempted`: never sent because an earlier chunk failed.
- `result`: `BatchResult` whose counts/errors cover confirmed rows only (`received == confirmed.len()`); `problem` is the first chunk-level failure, if any.

`batch()` returns `Ok(result)` when complete, `Err(Error::Problem)` when nothing was confirmed, and `Err(Error::BatchPartial(outcome))` when earlier chunks were confirmed and a later chunk failed. Both batch entry points settle a chunk **only on HTTP 202** with a valid receipt: all whole-batch `409`s (including `duplicate_event`, single-item batches, and empty/malformed problem bodies) and all other non-202 `2xx` responses (including receipt-looking JSON) leave the chunk rows ambiguous with their original IDs and a safe diagnostic, never accepted or confirmed. Single-endpoint `409 duplicate_event` behavior is unchanged (typed `Problem`, not retried). For repeated `errors[]` entries on one rejected index (multi-field schema rejection), all entries are validated, grouped and preserved as field errors while the rejection count uses distinct indices.

### Strict receipt rules

- A valid **v2** receipt has numeric `receipt_version: 2`, `results[]` covering every index once, exact per-index `messageId` and `status`/`code`, totals `received == accepted + duplicates + rejected == len(results)`, and `errors[]` agreeing with each result. `duplicate` requires `duplicate_event`; `accepted` may carry `identity_quarantined` (accepted-with-warning, never rejected); `rejected` requires a non-warning code and cannot be `duplicate_event` or `identity_quarantined`.
- A **v1** fallback is accepted only when both `receipt_version` and `results` are absent, with valid totals, in-range errors, consistent supplied IDs, unique rejected indices and consistent rejection codes. Unmentioned items close as accepted (v1 cannot map every duplicate to an index).
- Changed-content replay on a v2 item returns `rejected` + `id_conflict`; it is terminal, never duplicate/success/auto-retried.
- Malformed or contradictory `202` receipts (including only one of `receipt_version`/`results`, wrong version, partial results, mismatched IDs/codes/counts) close **no** rows: the chunk items become ambiguous with original IDs and the safe `invalid_response` problem is reported. Non-202 `2xx` bodies are rejected before receipt parsing, even if receipt-shaped.

## Retry and retention budgets

`RetryBudget` (and `RetryDecision`) expose the budgets for caller-owned rows:

- **Ambiguous outcome (attempted rows):** retry with the same `messageId` only until `first_attempt_at + 24 h − 5 min` (dedupe window minus safety margin). Past that, surface `ExpiredAmbiguous`; never mint a new ID. A backwards clock never extends the stored deadline.
- **Never-attempted rows:** a separate local TTL of **30 days** from enqueue (`ExpiredUnattempted`), distinct from the ambiguous retry budget.

The client never queues or renumbers rows. Cancellation or an ambiguous receipt leaves the source outbox row pending/leased until the relay reclaims it; the same ID is reused until the deadline or a definite terminal receipt.

## Customer transactional outbox (PostgreSQL example)

`examples/outbox.sql` is executable customer-side SQL for PostgreSQL 18 (uses `uuidv7()` and `gen_random_uuid()`). Apply once with `psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f examples/outbox.sql`.

- `orders` and `source_outbox` are written in the **same local transaction** by `record_order_paid(...)`. A `business_transition_id` is bound immutably to `(order_id, user_id, amount_minor, currency, occurred_at)`: replaying the exact transition returns the original `message_id` with zero business mutation, while the same transition with any changed immutable field is rejected atomically (no order or outbox side effect). New transitions cannot overwrite another user's order or re-pay an already paid or cancelled order; rejected transitions roll back their speculative outbox insert. Rolling back the transaction writes no order and no event. A trigger freezes `business_transition_id`, `message_id` and `envelope` (including the SDK `context.library` member) forever.
- `claim_outbox(limit, lease_seconds)` first expires overdue rows, then claims up to `limit` pending/expired-lease rows with `FOR UPDATE SKIP LOCKED`, a short lease (default 30 s), an incremented attempt count and `first_attempt_at` fixed on first claim. A crashed relay's lease expires and the next worker reclaims the same row and `message_id`.
- `outbox_mark_sent(outbox_id, lease_id, status)` accepts only `accepted`/`duplicate`; `outbox_mark_dead(...)` records terminal rejection (including `id_conflict`), never success/duplicate/retry; `outbox_mark_ambiguous(...)` returns the row to pending with the same ID until its deadline; `outbox_mark_unattempted(...)` releases a claimed row whose later chunk was never sent and restores the unattempted TTL. Every settle function requires the current lease and fails if the lease was lost.
- `expire_outbox_rows()` uses `first_attempt_at + (24 h − 5 min)` for attempted rows and `enqueued_at + 30 days` for never-attempted rows.

`examples/customer_outbox.rs` is a runnable scheduler-invoked relay using those functions and `batch_with_outcomes`:

```sh
OPENENGAGE_DATABASE_URL=postgres://... \
OPENENGAGE_WRITE_KEY=oe_... \
OPENENGAGE_API_HOST=https://api.example.com \
cargo run --locked -p open-engage-sdk --example customer_outbox
```

It claims rows, sends the frozen envelopes with `max_retries(0)` outside any database transaction, then settles confirmed accepted/duplicate as `sent`, confirmed rejected (including `id_conflict`) as `dead`, ambiguous as pending with the same `message_id`, and unattempted as released pending. It logs only counts/codes, never envelope values. Optional settings: `OPENENGAGE_RELAY_LIMIT` (default 1), `OPENENGAGE_RELAY_LEASE_SECONDS` (default 30), `OPENENGAGE_RELAY_BACKOFF_SECONDS` (default 60), `OPENENGAGE_PSQL` (default `psql`). The example shells out to `psql` to stay dependency-free; production code should call the same SQL functions from its existing database driver.

**Other databases:** replicate the same boundary with the database's transaction and locking primitives: one ACID transaction for the business row plus outbox row, a unique `business_transition_id`, an immutable `message_id`/frozen envelope, a lease-based claim that commits before HTTP, receipt-driven settlement, the 24 h − 5 min ambiguous deadline and the separate 30-day unattempted TTL. Never create a replacement `message_id` for an attempted row.

## Consent, auth and trust boundaries

- Ingest methods use `X-Write-Key`. `consent(user_id, grants)` posts grants sequentially with `Authorization: Bearer` and stops on the first failure with `Error::ConsentPartial` reporting already-recorded grants; other profile/device/inbox helpers also use Bearer. Those calls require a server-held admin-scoped key in the customer backend; **never ship an admin key or write key in browser/mobile clients**.
- Local consent and server consent sync are distinct: client SDKs hold only local consent state and report direct server sync as `requires_backend`. Server-side sync belongs in the trusted backend (including the external-ID bridge route `POST /v1/profiles/by-external-id/{external_user_id}/consents` documented in `docs/backend-consent.md`). Client SDKs must not call admin/consent-record/privacy endpoints directly.
- Event catalog and source trust: see `docs/sdk-event-catalog.md` and `crates/contracts/fixtures/event-catalog.json`. Financial events such as `order_completed` are backend/outbox-emitted (`examples/outbox.sql`) and keyed by the outbox row's frozen `message_id`; a client-supplied "backend" context is not proof of source. Catalog enforcement is currently `not_enforced`.
- Logs/reports contain only safe codes/statuses/counts/IDs, never raw envelopes, properties/traits/context values, or keys.

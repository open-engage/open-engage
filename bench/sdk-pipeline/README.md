# V01 — SDK → PostgreSQL pipeline verification

Deterministic vertical slice proving anonymous visit → identify → purchase →
consent revocation → marketing send block against the **real** `openengage`
binary over HTTP and a fresh ephemeral PostgreSQL 18 `TestDb`. Ingestion is
never mocked; the delivery engine runs its real policy/dispatch with a fake
provider adapter.

| Piece | Path |
|---|---|
| Test (baseline + opt-in live) | `apps/openengage/tests/sdk_pipeline.rs` |
| Pure checker + receipt validator | `apps/openengage/tests/sdk_pipeline/reconcile.rs` |
| Real web-SDK producer (capture + opt-in live) | `apps/openengage/tests/sdk_pipeline/web_sdk_smoke.mjs` |
| Reference manifest | `bench/sdk-pipeline/manifest.json` |

Fixtures seeded directly in the disposable DB are only things a customer
backend/operator owns: strict `order_completed` schema, API keys (browser
`ingest:write`, trusted backend `ingest:write` allowlisted for financial
events, operator `admin+read`), a synthetic recipient email on the profile,
and the queued marketing send row. Every event reaches PostgreSQL through
`POST /v1/batch`; every consent decision goes through the trusted-backend
external-ID HTTP route; every provider send goes through the delivery engine.

## Scenario (reference expectations in `manifest.json`)

Fixed message IDs `019b0000-…-0001..0008` for the baseline; timestamps are
fixed offsets from the run base. External user `buyer_v01_001`, anonymous
`anon_<32 hex>`.

1. **initial_batch** (header `X-OpenEngage-Receipt-Version: 2`): an
   anonymous-only `checkout_started` (`-55s`), then identify (`-50s`),
   `order_completed` ord_v01_001/002, and one reject (`order_id: 42` violates
   the strict schema). Expect HTTP 202, received 5 / accepted 4 / duplicates
   0 / rejected 1, error at index 4 `schema_violation`. The anonymous track
   is attributed to the canonical profile created by the following identify
   with the same `anonymousId`; the reject writes quarantine evidence only —
   no dedupe reservation, profile, event or signal.
2. **Consent + delivery gate**: identify creates the canonical profile
   (traits `plan=pro`). The harness records email/marketing consent through
   `POST /v1/profiles/by-external-id/{external_user_id}/consents`:
   no credential → 401, browser write key Bearer → 403, `X-Write-Key` → 401,
   admin Bearer → 201 `user_id` on the canonical profile. With consent
   `granted`, a queued marketing email is `accepted` by the fake provider;
   after `revoked` the next send is `suppressed` with reason
   `consent_required` and the provider call count stays 1. Client SDKs never
   hold the admin/backend key.
3. **lost_response**: 2 orders are sent and the ACK body is discarded,
   simulating an ambiguous outcome after server commit. Replaying the
   byte-identical envelopes must return duplicates for both and create no
   second event/signal (dedupe is checked first server-side).
4. **v1_fallback_no_header**: one replay + one new order without the
   negotiation header. Response must stay v1-only (no `receipt_version` /
   `results`); totals 2 / 1 / 1 / 0.

Reconciliation then queries PostgreSQL bidirectionally: per-ID event,
dedupe, journey-signal and quarantine counts; stored content (properties,
occurred_at, type, anonymous_id); correct canonical profile for every event;
identify deduped with no event/signal; signal dedupe keys `event:<event_id>`;
global totals events 6 / dedupe 7 / signals 6 / quarantine 1 / profiles 1;
latest consent `revoked` with exactly grant + revoke rows.

Receipt rules (frozen agreement): negotiated v2 keeps v1 counts/errors and
adds numeric `receipt_version: 2` plus per-index
`results[{index,messageId,status,code}]` (`identity_quarantined` accepted).
The validator still recognizes a valid v1-only body as fallback, but once
`crates/contracts/fixtures/wire.json` carries `receipts_v2` the test requires
the negotiated phases to actually return v2. Malformed/ambiguous ACKs (bad
totals, repeated index, wrong messageId) are errors and the sent rows are
never dropped — retry uses the same IDs (first-attempt retry budget: 24h
minus 5min safety margin, no new ID).

## Opt-in live web SDK test (real SDK under Node)

`web_sdk_live_http_pipeline_reconciles_against_postgres` starts the real app
binary with `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` set to the backend key, runs
the production `sdks/web-js` client under Node against the live HTTP server,
and reconciles PostgreSQL. Only the disposable ingest write key is handed to
Node; no admin or backend credential is exposed to the browser SDK.

Live flow (fixed IDs `…-0011..0014`, fresh DB):

1. Anonymous `checkout_started` (`0011`) then identify (`0012`). The SDK's
   identify barrier flushes both rows in one POST whose first envelope has no
   `userId`; the anonymous ID is stable across identify.
2. Identified `checkout_started` (`0013`): the fetch wrapper reads the real
   202 v2 receipt (asserts `receipt_version:2`, per-index result keys
   `index/messageId/status/code`, no external user/email/anonymous PII), then
   throws to drop the ACK after server commit. The SDK keeps the row
   ambiguous; after advancing its clock past retry backoff it replays the
   byte-identical envelope, receives `duplicate`, and writes no extra row.
3. Browser writer key `order_completed` (`0014`) → HTTP 403
   `financial_source_untrusted` with no side effect; trusted backend key →
   HTTP 202 v2 receipt accepted, event attributed to the same canonical
   profile.
4. Same external consent grant/revoke + fake-provider marketing gate as the
   baseline, then DB totals events 3 / dedupe 4 / signals 3 / profiles 1 and
   latest consent `revoked`.

## Reproduce

```sh
source /tmp/oe-phase01.KIdPtd/test.env   # sets OPENENGAGE_TEST_DATABASE_URL (PG18 admin URL)
cargo test --locked -p openengage --test sdk_pipeline -- --nocapture
# opt-in genuine-SDK capture smoke (needs Node; standard suite does not):
node apps/openengage/tests/sdk_pipeline/web_sdk_smoke.mjs
cargo test --locked -p openengage --test sdk_pipeline web_sdk_smoke -- --ignored --nocapture
# opt-in live real-binary + Node web SDK + PG18 pipeline:
cargo test --locked -p openengage --test sdk_pipeline web_sdk_live_http_pipeline_reconciles_against_postgres -- --ignored --nocapture
```

`--nocapture` prints bounded per-phase metrics (`v01 metric phase=… ms=…`);
each HTTP phase is asserted ≤10s and the whole baseline flow ≤120s. No
production endpoint, key or side effect is touched; the DB is created and
dropped by `TestDb` teardown.

## Gaps / not covered here

- The live backend order is sent as a server-SDK-shaped HTTP envelope with a
  backend key, not through the Rust `sdks/server-rust` client in-process
  (adding that dev-dependency was out of scope for this slice). The receipt
  v2 wire shape is still exercised for the accepted backend order.
- The browser SDK's dropped-ACK scenario throws after reading the real
  response (server committed); proxy-level connection kill before commit,
  ambiguous 5xx and malformed-ACK injection are covered only by the pure
  validator/receipt tests and SDK unit tests, not by this HTTP harness.
- No cross-device merge/conflict or erase flow here; identity quarantine is
  only checked as an accepted receipt code in the validator fixtures.
- Local SDK consent state vs server consent divergence and the
  `requires_backend` return are covered by SDK unit tests, not by this
  pipeline; no client SDK holds admin keys.
- Downstream segment membership/journey entry/connector fan-out are not
  exercised; the reconciled hops are ingestion rows, journey signal, consent
  rows, and the fake-provider delivery send ledger.

# SDK event catalog (A02)

**Machine-readable source of truth:** `crates/contracts/fixtures/event-catalog.json`
(`catalog_version: 1`), validated by the `open-engage-contracts` tests
(`event_catalog_covers_the_five_canonical_events`,
`financial_catalog_events_require_trusted_backend_source`). This page mirrors it for
readers; if the two disagree, the fixture wins and this page is wrong.

**Enforcement status: conditional financial source only; schema validation is
`not_enforced`.** Operators may opt in to trusted-source enforcement for the two
financial events with `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS`, a comma-separated
allowlist of backend API key **UUID identifiers** (`Principal.api_key_id`), never
secret keys. Unset preserves legacy acceptance; a configured empty or malformed
value fails closed (denies untrusted financial events, leaves non-financial traffic
alone). Only an authenticated key whose `ingest:write` check passes and whose
`api_key_id` is allowlisted may ingest `track` `order_completed` / `order_refunded`.
Untrusted single requests and whole batches (v1 and negotiated v2, no partial
writes) are rejected before ingestion with `403 financial_source_untrusted`. A
client claiming to be a backend (`context`, `source`, a self-set flag) confers no
trust, and backend requests must be sent separately from client batches.

This does **not** validate catalog property schemas: `order_completed` /
`order_refunded` with missing or wrong-typed `amount_minor`/`currency` are still
accepted unless a strict `events.event_schemas` row is configured, and off-catalog
snake_case event names are still accepted. `support_status` below is
SDK/integrator guidance, not a server schema guarantee.

| Event | `support_status` | Source / trust | Consent purpose | Identity |
|---|---|---|---|---|
| `product_viewed` | supported | client observation | analytics | anonymous or user |
| `checkout_started` | supported | client observation | analytics | anonymous or user |
| `order_completed` | planned | trusted backend / `financial_backend_required` | service | user resolved by backend |
| `order_refunded` | planned | trusted backend / `financial_backend_required` | service | user resolved by backend |
| `notification_opened` | planned | verified client interaction | analytics | anonymous or user |

`supported` = may be emitted from web/mobile SDKs today, under the exact trigger and
deduplication rules below. `planned` = shape defined here, trusted emission planned
(backend/outbox for financial events; verified-interaction capture for notifications)
— generic server acceptance today does not make a client-emitted financial event
trusted.

## `product_viewed` — supported, client observation

- **Owner:** integrator (client SDKs).
- **Exact trigger:** a product detail surface becomes visible for a distinct
  route/view instance — once per view instance, never on every re-render.
- **Deduplication:** `messageId` fixed per `view_instance_id`.
- **Properties:** `product_id` (string, required), `view_instance_id` (string,
  required), `sku` (string, optional).
- **Invalid example:** a fresh event (new `messageId`) on every re-render of the
  same view.
- **Example:** see `example` in the fixture (`track` envelope, `event:
  "product_viewed"`).

## `checkout_started` — supported, client observation

- **Owner:** integrator (client SDKs).
- **Exact trigger:** a cart first transitions into checkout for a checkout attempt.
  Repeated taps on the checkout button within the same attempt do not re-fire it.
- **Deduplication:** `messageId` fixed per `checkout_attempt_id`.
- **Properties:** `checkout_attempt_id` (string, required), `cart_id` (string,
  optional).
- **Invalid example:** firing on every checkout-button tap.
- **Example:** see `example` in the fixture.

## `order_completed` — planned, trusted backend only

- **Owner:** customer backend, via the server-rust SDK / source outbox.
- **Exact trigger:** the backend commits the successful payment status transition
  for an order, in the same transaction as the source outbox row carrying the
  event. A browser/app thank-you (confirmation) page is **never** this event — a
  screen view is not payment proof.
- **Source trust:** `financial_backend_required`. When the operator configures
  `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS`, only allowlisted backend API key UUIDs
  (authenticated `Principal.api_key_id`) may ingest this track event; untrusted
  sources get `403 financial_source_untrusted`. When the variable is unset, the
  legacy server accepts any `ingest:write` key and cannot distinguish a client —
  integrators must still only emit it from the backend. Source enforcement does not
  validate the properties below.
- **Deduplication:** `messageId` = the UUID recorded on the source outbox row at
  payment-transition commit (`business_transition_id`); retries reuse it verbatim.
- **Properties:** `order_id` (string, required), `business_transition_id` (string,
  required), `amount_minor` (integer, required, minor units/cents, ≥ 0), `currency`
  (string, required, ISO 4217 uppercase).
- **Invalid example:** emitting from the confirmation page; a float major-unit
  amount; an amount with no currency.
- **Migration:** canonical money is `amount_minor` + `currency`. Existing reports
  read a legacy `total` property — renaming/replacing that shape requires a tested
  compat/read alias and currency tests first (planned, not implemented).
- **Example:** see `example` in the fixture (`openengage-server-rust` context).

## `order_refunded` — planned, trusted backend only

- **Owner:** customer backend, via the server-rust SDK / source outbox.
- **Exact trigger:** the backend commits a verified refund transaction. Each
  distinct refund, including each partial refund, is its own event at its own commit.
- **Source trust:** `financial_backend_required` (same conditional opt-in
  source-allowlist enforcement caveat as `order_completed`; properties are still
  not schema-validated).
- **Deduplication:** `messageId` fixed per `refund_id`. Partial refunds against one
  `order_id` are distinct events and must not be deduplicated by `order_id`.
- **Properties:** `refund_id`, `order_id`, `business_transition_id` (strings,
  required), `amount_minor` (integer minor units, required), `currency` (ISO 4217,
  required).
- **Invalid example:** collapsing partial refunds into one event keyed by
  `order_id`; emitting from a client-side "refund requested" tap.
- **Server enforcement:** conditional on `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS`;
  unset keeps legacy acceptance, and catalog property validation remains
  `not_enforced`.
- **Example:** see `example` in the fixture.

## `notification_opened` — planned, verified interaction

- **Owner:** integrator (client SDKs, on verified interaction) / messaging.
- **Exact trigger:** a verified tap/open interaction with a delivered notification.
  Delivery, receipt, or display is **not** an open.
- **Deduplication:** `messageId` fixed per `interaction_id`, scoped to
  (`notification_id`, `device_id`).
- **Properties:** `notification_id` (string, required), `interaction_id` (string,
  required), `device_id` (string, optional).
- **Invalid example:** counting delivery/receipt as an open.
- **Example:** see `example` in the fixture.

## Client operations that are not supported (`requires_backend`)

Client SDKs never hold privileged keys and never call admin/consent-record/privacy
endpoints directly (01 §5.2). Two catalogued unsupported operations fail explicitly
with reason `requires_backend` instead of silently succeeding:

- server privacy operations (erasure, export, retention purge) from a client SDK —
  run them through the customer's authenticated backend;
- direct client consent sync to `POST /v1/profiles/{user_id}/consents` — local
  consent gating is client-local and distinct from server sync (see 05 §2.7); until
  a user-bound backend operation exists (A03, planned), server sync is
  `requires_backend`.

## Versioning and migration

- Additive changes (new optional property, new event, widened enum) bump
  `catalog_version`; the event's `schema_version` stays, and old queued envelopes
  must remain readable.
- Breaking changes (remove/rename/retype a property, change a trigger, dedup key,
  or source trust) require a new per-event `schema_version`, a `migration` note
  with a compat window (each fixture event carries one), and fixture/test updates
  in the same change. Financial money-shape changes additionally require the
  legacy-`total` compat alias above (planned).
- All catalogued events are currently `schema_version: 1`.

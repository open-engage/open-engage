# CARD-007 — Delivery: send ledger + SendPolicyGate + SES/Twilio + provider feedback

## Header

| Field | Value |
|---|---|
| ID | CARD-007 |
| Title | Delivery: send ledger + SendPolicyGate + SES/Twilio adapters + provider feedback |
| Priority | P0 |
| Target packages | `crates/engine`, `crates/connectors`, `crates/storage`, `apps/worker`, `apps/api` |
| Depends on | CARD-002, CARD-004, CARD-010 |
| Status | READY |

## Outcome

One logical send per deterministic `message_id` in `delivery.send_ledger`;
`SendPolicyGate` decides before any provider call; SES (email, required) and
Twilio (SMS, required) adapters behind `ChannelAdapter`; provider webhooks
persist-first (503 on persist failure) then drive ledger/suppression/signals.
Template rendering (minimal Liquid subset) is part of this card's send path.
Out of scope: SendGrid (later), push/in-app, provider failover.

## Contracts

- Ledger: `message_id` PK 64hex; journey
  `sha256hex(run_id:node_id:decimal(journey_version))`, idempotency_key
  `journey:{run_id}:{node_id}:{journey_version}`; API
  `sha256hex("api:"+K)` (`K`=Idempotency-Key header or `auto_<uuidv7>`),
  key `api:{K}` UNIQUE. Status §0: `queued→sending|suppressed|failed;
  sending→accepted|failed|reconciled; accepted→delivered|bounced|failed;
  delivered→opened|bounced; opened→clicked; reconciled→accepted|delivered|
  bounced|failed` (late webhook only). Provider call **outside** tx, after
  committing `sending`+lease. Rendered bodies/PII never in ledger/jobs.
- `SendPolicyGate` order (journeys+API sends only): suppression → consent
  (`identity.consents` latest per channel×purpose) → global cross-journey cap →
  per-channel cap (sharded `app.usage_counters`, bucket 1s/1m/1h) → quiet hours
  hold/reschedule+jitter+**re-check at wake** → provider 429/`Retry-After`.
  Block reasons exact: `suppressed, consent_required, frequency_cap_global,
  frequency_cap_channel`; quiet hold stays `queued` w/ `scheduled_at`.
  Gate+counter increment in claim tx (fault ⇒ nothing). Gate p95 ≤100ms.
- `POST /v1/messages/send` scope `admin` → 202 SendLedgerRecord; suppressed→422
  `recipient_suppressed`, no-consent→422 `consent_required` (0 rows/provider);
  same-key replay/different-body per CARD-003 (INT-092/116). `GET /v1/messages`
  scope `read`, filters `user_id,status,channel`.
- SES v2 `POST /v2/email/outbound-emails` (`FromEmailAddress, Destination.ToAddresses,
  Content.Simple.Subject/Body{Html,Text}`, tags, `List-Unsubscribe` +
  `List-Unsubscribe-Post: List-Unsubscribe=One-Click`); 200→`accepted`+
  `provider_message_id`; `MessageRejectedException`→`failed/provider_rejected`;
  429→retry ≥Retry-After. Twilio `POST /2010-04-01/Accounts/{sid}/Messages.json`
  form (`From,To,Body,StatusCallback={PUBLIC}/webhooks/providers/twilio`, Basic);
  201→accepted; 20429 retry; 21211 permanent; 21610→failed `recipient_suppressed`
  +suppression `sms/twilio_opt_out`; 30001 retry; 30007 permanent.
- Templates: `POST /v1/templates {name,channel email|sms,subject?,body}` scope
  `admin`, status draft|active|archived>422 `invalid_template`; preview scope
  `read`. Minimal Liquid subset per 01 §9.2 (tags if/for/assign/capture;
  filters default…json); email body `{{}}` HTML-escaped default, `escape`
  idempotent; limits body ≤512000B, loop ≤10000, render ≤500ms, output ≤1MiB →
  ledger `failed/template_render_error`.
- Provider receivers: `POST /webhooks/providers/ses` (SNS verify: cert URL
  https+`sns.*.amazonaws.com`+`.pem`, 5s/64KiB/cache24h, string-to-sign order,
  SigV1 SHA1/SigV2 SHA256, TopicArn==env) and `/twilio` (form only else 415,
  HMAC-SHA1/SHA256 shared key over url+sorted params, constant-time).
  Persist `delivery.provider_events` **before** 200; persist/config failure →
  **503 `service_unavailable`**; bad sig→401 `invalid_signature`; signed
  unparseable→400 `invalid_provider_payload`; dup→200, 1 row. Mappings per
  INT-076/077 (first terminal wins; bounce/complaint→suppression+signals; STOP→
  `sms/twilio_opt_out`, START removes). Retry: job backoff `min(1h,4^attempt s)±10%`
  → `dead` at max_attempts, ledger `failed/provider_unavailable`.
- Unsubscribe: `GET /unsubscribe/{token}` 200 html no-op; `POST` form
  `List-Unsubscribe=One-Click` → 200 text `unsubscribed`, consent denied/system,
  suppression, runs exited (API-044).

## Edge Cases & Failure Modes

- Ambiguous `sending` (kill after provider accept): reconcile via webhook/
  query, never blind-resend (CONC-006, REL-02). Zombie lease: provider call
  re-fenced by lease before calling (CONC-024).
- Poison provider payload/job: quarantine to `dead`, queue keeps flowing (CONC-023).
- DST quiet hours computed in workspace TZ, asserted UTC (INT-080); no slot
  ≤24h → `suppressed/quiet_hours_hold`.
- Duplicate/out-of-order provider events never regress ledger (CONC-010).

## Security & Privacy Controls

- `recipient_hash` only in ledger; recipient PII from vault at send time only.
- Webhook secrets/config missing → 503, never 200; signatures constant-time.
- Suppression check precedes consent/caps; erased user → `user_erased` block, 0 calls.
- Subject/body CRLF stripped/rejected before provider (SEC-019).

## Mandatory Real Tests

API-015, API-035, API-044, INT-061, INT-070, INT-071, INT-072, INT-073,
INT-074, INT-075, INT-076, INT-077, INT-078, INT-079, INT-080, INT-090,
INT-091, INT-092, INT-093, CONC-004, CONC-005, CONC-006, CONC-009, CONC-010,
CONC-011, CONC-014, CONC-018, CONC-023, CONC-024, SEC-006, SEC-017, SEC-019,
SEC-020, REL-01, REL-02, REL-04, PERF-004, PERF-006, PERF-007, PERF-008.

## Definition of Done (DoD)

- [ ] INT-070 gate order/reasons exact incl. multi-block precedence; fault→no increment.
- [ ] INT-061 message_id/idempotency_key recomputed in test match DB rows.
- [ ] INT-076/077 mapping tables exact; dup ×10 → 1 provider_event.
- [ ] CONC-006/024: ≤1 provider acceptance under kill/zombie; PERF-008 == 0 dup.
- [ ] API-015 persist failure → **503** (never 200) proven by CONC-018.
- [ ] All Mandatory Real Tests pass in CI `integration`+`chaos`+`security`, linked.

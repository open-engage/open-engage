# Integration engine specification

Status: **Recommended** (ADR-013, ADR-020). One unified side-effect ledger for delivery
channels, outbound webhooks, connectors/marketplace and remote erasure actions. Provider
adapters stay pure in `crates/connectors` [V]; runtime/ledger lives in `engine`/`storage`.
Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §12, [ADR-013](../adr/ADR-013-unified-side-effect-ledger.md),
[workflow-engine.md](workflow-engine.md), [streaming-engine.md](streaming-engine.md),
[customer-identity.md](customer-identity.md), [customer-erasure.md](customer-erasure.md),
[security-model.md](security-model.md), ADR-007/012/020.

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and source of truth

- Own durable **intent → attempt → receipt → disposition** for every outbound external
  effect: channel sends, signed outbound webhooks, connector audience/event sync, partner
  step webhooks, and remote erasure removal actions.
- Preserve provider catalogue, routing, templates, gating, callback verification and
  retryability labels (FEATURE_PARITY F6/F8/F9/F11).
- **Not** source of truth for consent/suppression or payload content; reads canonical
  sources at dispatch time (INV-C4). External exactly-once is not promised: at-least-once +
  idempotency keys + unknown-outcome manual disposition (INV-C3).

| Data | Owner | Source of truth |
| --- | --- | --- |
| Side-effect intents/attempts/receipts | integration ledger | `integration.*` |
| Consent / suppression | identity/delivery | `identity.consents`, `delivery.suppressions` [V] |
| Provider adapters/capabilities | connectors crate | code manifests + verified capability table |
| Connector flow config/snapshots | integration | `delivery.connector_*` / ledger |
| Send ledger (compat) | delivery | existing `delivery.send_ledger` migrated behind ledger |

## 2. Ledger data model

```sql
CREATE SCHEMA IF NOT EXISTS integration;

CREATE TABLE integration.side_effects (
    side_effect_id  uuid PRIMARY KEY DEFAULT uuidv7(),
    kind            text NOT NULL CHECK (kind IN
                    ('channel_send','outbound_webhook','connector_operation','remote_erasure','journey_step')),
    provider_key    text NOT NULL,             -- ses, twilio, resend, meta, google_ads, webhook, ...
    connection_id   uuid,
    channel         text,                      -- email|sms|push|in_app|webhook|connector
    subject_ref     text,                      -- user_id or pseudonymous subject reference, nullable
    dedupe_key      text NOT NULL,             -- logical idempotency identity (see §3)
    idempotency_key text NOT NULL UNIQUE CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
    payload_ref     jsonb NOT NULL DEFAULT '{}'::jsonb, -- claim-check refs/non-PII; never bodies or raw PII
    payload_sha256  bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    status          text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','claimed','attempting',
                    'accepted','processed','failed','unknown','manual_required','cancelled','suppressed')),
    due_at          timestamptz NOT NULL DEFAULT now(),
    attempts        integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts    integer NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 50),
    lease_id        uuid,
    lease_until     timestamptz,
    fencing_token   bigint NOT NULL DEFAULT 0,
    replay_of       uuid REFERENCES integration.side_effects(side_effect_id) ON DELETE NO ACTION,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kind, dedupe_key),
    CHECK ((status = 'claimed' OR status = 'attempting') = (lease_id IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX side_effects_due_idx ON integration.side_effects (due_at, side_effect_id)
    WHERE status IN ('pending','failed');
CREATE INDEX side_effects_lease_idx ON integration.side_effects (lease_until)
    WHERE status IN ('claimed','attempting');
CREATE INDEX side_effects_subject_idx ON integration.side_effects (subject_ref)
    WHERE subject_ref IS NOT NULL;

CREATE TABLE integration.attempts (
    attempt_id      uuid PRIMARY KEY DEFAULT uuidv7(),
    side_effect_id  uuid NOT NULL REFERENCES integration.side_effects(side_effect_id) ON DELETE CASCADE,
    attempt_no      integer NOT NULL CHECK (attempt_no >= 1),
    outcome         text NOT NULL DEFAULT 'dispatching' CHECK (outcome IN ('dispatching',
                    'accepted','processed','failed_retryable','failed_permanent','ambiguous','suppressed')),
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    http_status     integer,
    provider_ref    text,                      -- provider message/request id when returned
    error_code      text, retryable boolean,
    response_excerpt text,                     -- bounded, credential/PII-redacted
    UNIQUE (side_effect_id, attempt_no)
);

CREATE TABLE integration.receipts (
    receipt_id      uuid PRIMARY KEY DEFAULT uuidv7(),
    side_effect_id  uuid REFERENCES integration.side_effects(side_effect_id) ON DELETE SET NULL,
    attempt_id      uuid REFERENCES integration.attempts(attempt_id) ON DELETE SET NULL,
    provider_key    text NOT NULL,
    provider_receipt_id text,
    status          text NOT NULL CHECK (status IN ('accepted','processed','delivered','bounced','clicked',
                                                    'opened','failed','unsubscribed','unknown')),
    verified        boolean NOT NULL DEFAULT false, -- callback signature/receipt authenticity
    occurred_at     timestamptz NOT NULL,
    payload         jsonb NOT NULL DEFAULT '{}'::jsonb, -- normalized, PII-stripped
    received_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider_key, provider_receipt_id)
);

CREATE TABLE integration.dispositions (
    side_effect_id  uuid PRIMARY KEY REFERENCES integration.side_effects(side_effect_id) ON DELETE CASCADE,
    disposition     text NOT NULL CHECK (disposition IN ('accept_risk','resend_new_intent','discard','mark_delivered')),
    reason          text NOT NULL CHECK (char_length(btrim(reason)) BETWEEN 1 AND 500),
    actor           text NOT NULL,
    original_status text NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE integration.capabilities (
    provider_key    text PRIMARY KEY,
    idempotent_send text NOT NULL DEFAULT 'unknown'
                    CHECK (idempotent_send IN ('verified','supported_unverified','unsupported','unknown')),
    supports_delete text NOT NULL DEFAULT 'unknown'
                    CHECK (supports_delete IN ('adapter_op','verified','unsupported','unknown')),
    receipt_status_verified boolean NOT NULL DEFAULT false,
    reconcile_query text NOT NULL DEFAULT 'unknown'
                    CHECK (reconcile_query IN ('supported_unverified','unsupported','unknown')),
    deletion_reported_basis text NOT NULL DEFAULT 'unknown'
                    CHECK (deletion_reported_basis IN ('provider_ack','adapter_only','unknown')),
    verified_at     timestamptz, notes text,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE integration.oauth_states (
    state_hash      bytea PRIMARY KEY CHECK (octet_length(state_hash) = 32),
    provider_key    text NOT NULL,
    actor_id        text NOT NULL,
    connection_intent jsonb NOT NULL DEFAULT '{}'::jsonb,
    expires_at      timestamptz NOT NULL,
    consumed_at     timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX oauth_states_expiry_idx ON integration.oauth_states (expires_at) WHERE consumed_at IS NULL;
```

`delivery.send_ledger`, `send_attempts`, `provider_events`, `outbound_webhook_events`,
`connector_deliveries` and `operator_dispositions` [V] migrate behind this ledger with
compatibility views/adapters; existing dashboards/logs keep reading. Legacy tables are removed
only after ledger drain + parity (legacy removal gate).

## 3. Idempotency keys

Deterministic per logical effect; stored with payload hash so the same key cannot carry a
different payload (mismatch → explicit error, never overwrite):

| Kind | Key derivation |
| --- | --- |
| channel send | existing `message_id` (64-hex) / `(journey_id, run_id, node_id, journey_version)` [V] |
| outbound webhook | `sha256(destination_id, dedupe_key)` (dedupe e.g. `journey.completed:<run_id>`) [V] |
| connector operation | `sha256(flow_id, dedupe_key)` (existing unique flow/dedupe [V]) |
| journey webhook step | `sha256(run_id, node_id, entry_epoch)` ([Journey execution specification](workflow-engine.md)) |
| remote erasure | `sha256(request_id, provider_key, subject_hash, erasure_generation)` |

Retries reuse the same key. A manual "resend" creates a **new** side effect with
`replay_of=original` and new key; allowed only from terminal unambiguous failure or after an
explicit disposition (never automatically from `unknown`).

## 4. State machine and retry policy

```
pending → claimed → attempting → accepted | processed
                                   ├→ failed (retryable: back to pending with due_at; permanent/DLQ: dead)
                                   ├→ unknown (ambiguous; never auto-retried)
                                   └→ suppressed (consent/suppression gate blocked before provider call)
unknown → manual_required → disposition (accept_risk | resend_new_intent | discard | mark_delivered)
```

- **Definitive success** (2xx with provider acceptance/receipt) → accepted, then
  processed/delivered via verified receipts/callbacks.
- **Retry only when retryable AND unambiguous:** definitive retryable error (429 with
  Retry-After, 5xx before acceptance) or connection failure proven before transmission;
  backoff `min(1h, 4^attempt s) ± 10% jitter` [V pattern], honor `Retry-After`, DLQ at max.
- **Ambiguous acknowledgement** (timeout/reset/5xx after send, lease expiry while
  `attempting`, missing response) → `unknown`, **never blind retried** (INV-C3). Only
  exception: capability `idempotent_send='verified'` with the same key, explicit and recorded.
- **Reconciliation** only where provider lookup/webhook proves the outcome
  (`receipt_status_verified`); otherwise operator disposition. Dispositions block automatic
  replays; replay creates a new intent referencing the original.
- **Pre-write the attempt** (`outcome='dispatching'`) in the claim transaction *before* the
  provider call; recovery of an open `attempting` attempt → ambiguous/unknown, not
  retryable unless verified idempotent.

### Provider capability matrix (conservative, evidence-labelled)

| Provider | Idempotent send | Supports removal/delete | Receipts verified | Notes |
| --- | --- | --- | --- | --- |
| SES (email) | unknown [U] | n/a | webhook SNS signature verified [V] | bounces/complaints callbacks |
| Twilio (SMS) | unknown [U] | n/a | webhook HMAC-SHA1 signature verified [V] | opt-out keywords |
| Resend (email) | supported via `Idempotency-Key` [V] | n/a | adapter metadata `idempotent_replayed` [V] | replay detection |
| OneSignal (push) | idempotency-keyed create-message [V] | n/a | receipts not verified [U] | |
| Push (APNs/FCM/web) | unknown [U] | n/a | unknown [U] | device token invalidation |
| Custom webhook bridge | unknown [U] | n/a | signing per config [V] | |
| Meta | unknown [U] | adapter remove op [V] | unknown [U] | erasure removal payload [V] |
| Google Ads | unknown [U] | adapter remove op [V] | unknown [U] | erasure removal payload [V] |
| TikTok | unknown [U] | adapter remove op [V] | unknown [U] | erasure removal payload [V] |
| Mailchimp | unknown [U] | adapter DELETE/remove op [V] | unknown [U] | unsubscribe_on_remove option [V] |
| GA4 | unknown [U] | unknown/unsupported [U] | unknown [U] | |
| Slack | unknown [U] | n/a (messages) | unknown [U] | |
| HubSpot | unknown [U] | unknown [U] | unknown [U] | |
| Outbound webhook | n/a (own protocol) | n/a | receiver-side; HMAC signed [V] | replay window |

Anything unverified defaults to conservative `unknown`; the table updates only with evidence
(OQ-15), and runtime reads capabilities rather than assuming idempotency.

## 5. Dispatch-time eligibility and rate limits

- **Consent/suppression gate at dispatch** (INV-C4): inside the claim transaction (or
  immediately before the provider call under the same fenced claim) on **every attempt
  including retries**. Reads current effective consent for the resolved merge group and
  suppression by recipient hash (`customer-identity.md`); connector flows also check erasure
  intent/active identity/advertising-vs-analytics policy families [V]. Revocation after
  queueing blocks delivery; failure writes `suppressed` attempt + terminal side effect with
  reason, no provider call.
- **Rate limits per channel/provider:** token buckets per connection/provider/channel
  (sharded counters [V pattern]); concurrency caps from connection/destination config
  (`concurrency_limit`, `timeout_ms`, `max_attempts` [V]); when limited, reschedule `due_at`
  without consuming an attempt where the provider received nothing; honor `Retry-After`;
  fair admission across tenants/channels.
- Payloads carry claim-check refs/hashes only; bodies/raw PII never in payloads [V]; rendering at dispatch.

## 6. Callbacks, OAuth, connectors

- **Callback verification:** validate signature/authenticity before any state change (SES SNS
  RSA, Twilio HMAC-SHA1 [V], custom webhook signatures [V]), enforce timestamp/replay window,
  store raw hash, normalize PII-stripped payload, dedupe by `(provider, provider_event_id)`
  [V], update receipts/ledger/suppression/journey signals idempotently. Invalid signature →
  401, no mutation; late receipts follow documented terminal-state transitions only.
- **OAuth single-use state + configured public URL:** authorization state is HMAC-signed,
  short TTL (600s [V]) with nonce; its hash is stored in `integration.oauth_states` and
  **consumed atomically** on callback (`UPDATE ... SET consumed_at=now() WHERE state_hash=$
  AND consumed_at IS NULL AND expires_at>now() RETURNING *`); replay/second use rejected.
  Redirect/callback URLs derive only from configured public base URL (`OPENENGAGE_PUBLIC_URL`),
  never request Host headers. Credentials encrypted at rest (AES-GCM, 12-byte nonce [V]),
  refresh rotation where provider allows [V].
- **Connector snapshots/reconciliation honesty:** audience snapshots pin a consistent view
  (single transaction view + shared lock on segment definition [V]), expand into linked
  bounded child batches, aggregate only terminal outcomes, parent stays processing until all
  children finish, resume from durable child rows after restart [V]. Partial results report
  `success_count`/`failed_count`/failure summary honestly. Remote reconciliation claims only
  what a provider query/webhook proves; otherwise `unknown`/`manual_required`, surfaced in
  the run ledger.
- **Remote erasure reporting:** the erasure saga enqueues `remote_erasure` side effects for
  providers with hashed removal support (meta/google_ads/tiktok/mailchimp [V]) using
  hashed-only payloads marked as erasure removals (normal replay handlers refuse them [V]).
  Completion records ack basis (`provider_ack` vs `adapter_only` vs `unknown`);
  failed/unsupported/unknown deletions are reported explicitly in the erasure bundle — never
  as deleted unless proven (`customer-erasure.md`). Erasure replays require the same
  idempotency key and hashed payload; ambiguity stays `unknown` for operator follow-up.

## 7. Interfaces, transactions, failure behaviour

```rust
pub struct DispatchIntent { pub side_effect_id: Uuid, pub kind: SideEffectKind, pub provider_key: String,
    pub connection_id: Option<Uuid>, pub idempotency_key: String, pub payload_ref: Value }

pub enum DispatchOutcome {
    Accepted { provider_ref: Option<String>, http_status: Option<u16> },
    Processed { receipt: Value },
    Failed { retryable: bool, error_class: String, http_status: Option<u16> },
    Ambiguous { reason: String },                 // never auto-retried
    Suppressed { reason: String },                // gate blocked before provider call
}

#[async_trait]
pub trait ProviderDispatcher: Send + Sync {
    fn capabilities(&self) -> ProviderCapability;
    async fn dispatch(&self, intent: &DispatchIntent, ctx: &DispatchContext)
        -> Result<DispatchOutcome, ProviderError>;
    fn verify_callback(&self, req: &RawCallback, ctx: &CallbackContext) -> Result<VerifiedCallback, ProviderError>;
}

#[async_trait]
pub trait SideEffectLedger: Send + Sync {
    async fn claim_due(&self, limit: usize, lease_ttl: Duration) -> Result<Vec<ClaimedIntent>, StorageError>;
    async fn record_outcome(&self, tx: &mut PgConnection, side_effect_id: Uuid, attempt_id: Uuid,
        fence: Fence, outcome: DispatchOutcome) -> Result<RecordResult, StorageError>;
    async fn record_receipt(&self, tx: &mut PgConnection, receipt: NewReceipt) -> Result<RecordResult, StorageError>;
    async fn dispose(&self, side_effect_id: Uuid, disposition: Disposition, actor: &str, reason: &str)
        -> Result<SideEffect, StorageError>;
}
```

- **Claim transaction:** select due (skip locked) + lease/fencing increment + `dispatching`
  attempt row + consent/suppression gate + eligibility state in one transaction; commit
  before the external call. Provider call happens outside the transaction.
- **Outcome transaction:** fenced update `WHERE side_effect_id=$ AND lease_id=$ AND
  fencing_token=$` sets status + closes attempt + inserts receipt/outbox events (e.g.
  `message.sent`, journey signal, receipt webhook); zero rows → stale worker result
  discarded (INV-R2). Crash after provider accept before outcome commit → recovery sees
  open dispatching attempt → ambiguous/unknown (no second automatic send).
- **Failure behaviour:** storage/claim errors surface explicitly; missing adapter →
  permanent failure; lease expiry reclaims claimed but not-yet-dispatched work (safe, attempt
  still `claimed`, no provider call recorded); expired `attempting` attempts become
  `unknown`. DLQ/dead rows need operator retry/disposition; operator transitions audited.

## 8. Resource limits, observability, testing

Limits: bounded claim batches and per-checkout concurrency, per-provider/channel rate
buckets, response capture truncation/redaction [V], payload size bounds, lease TTLs, per-role
connection pools, configurable provider HTTP timeouts.

Metrics: `side_effects_total{kind,provider,status}`, `side_effect_attempts_total{outcome}`,
`side_effects_unknown_total`, `side_effects_dlq_depth`, `dispositions_pending`,
`dispatch_attempt_duration_seconds{provider}`, `consent_suppressed_total{reason}`,
`rate_limit_deferrals_total{provider}`, `callback_verification_failures_total`,
`oauth_state_replay_rejections_total`, `connector_delivery_partial_total`,
`erasure_remote_actions_total{outcome}`, `side_effects_due_lag_seconds`. Traces carry
side_effect_id/attempt_id without PII; readiness covers worker progress and callback health.

Tests:

- **Adapter contract:** fake-server tests for validate/send/error classification/retryability/
  capability manifest/callback signature; unknown capabilities conservative.
- **Ambiguous-ack crash:** accept-before-outcome-commit crash → recovery marks unknown; no
  automatic second call; verified-idempotent replays with the same key only.
- **Consent revocation:** queue → revoke → dispatch → suppressed, zero provider calls;
  merge-group consent and suppression hash resolution; every retry re-checks.
- **Callbacks:** valid/invalid signatures, replay window, dedupe, receipt transitions, late
  events, invalid signature no mutation.
- **OAuth:** state single-use (second callback rejected), expiry, tampered state, redirect from
  configured public URL not Host header.
- **DLQ/replay scope:** retry only unambiguous retryable failures; ambiguous never auto-retried;
  disposition blocks replay; `resend_new_intent` uses a new key; erasure removal marker cannot be
  copied by normal replay.
- **Connector snapshot/reconciliation:** paged child batches, crash resume, partial outcomes
  honest, no early success; erasure reporting distinguishes provider ack from adapter-only/unknown.
- **Migration parity:** ledger behavior matches legacy delivery/webhook/connector tests.

## 9. Dependencies, limitations, acceptance criteria

Depends on: outbox/tasks (`streaming-engine.md`), journey orchestration, identity consent/merge groups
and suppression, erasure saga, channel/connector adapters, resource roles. No global exactly-once
external delivery; provider capabilities vary and are mostly unverified (OQ-15); reconciliation
only where the provider proves outcomes.

Acceptance criteria:

1. All outbound effects use the unified ledger intent/attempt/receipt/disposition model
   with durable claim before call and fenced outcome commits.
2. Idempotency keys are deterministic per kind, payload-hash checked, unique; retries reuse
   the key; resend creates a new intent with `replay_of`.
3. Ambiguous outcomes → `unknown`, never blindly retried; retries only for retryable
   unambiguous errors or verified idempotent providers; dispositions gate replays.
4. Consent/suppression (incl. connector policy families) checked at every dispatch attempt
   from current authoritative sources; revocation blocks delivery with no provider call.
5. Provider capability matrix is honest (unknown default), goes through adapters; rate
   limits/concurrency per provider/channel enforced with backoff/Retry-After.
6. Callback signature verification + replay/dedupe, single-use OAuth state, configured
   public URL, and encrypted credential handling implemented.
7. Connector snapshot/reconciliation and remote erasure reporting are honest (partial/unknown not
   success); legacy parity tests pass before old workers/tables are removed.

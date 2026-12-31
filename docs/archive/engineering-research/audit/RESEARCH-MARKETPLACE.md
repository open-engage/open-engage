# Research: Integrations marketplace & connector lifecycle

Open-Engage (self-hosted, single Rust process + PostgreSQL 18 only).
Labels: **[Local]** verified in this repo · **[Doc]** vendor-documented ·
**[Infer]** inferred from the above · **[Rec]** recommendation.
External claims carry inline official links; local claims carry `path:symbol`.

## 1. Honest availability today — there is no marketplace

**[Local]** No catalog, install registry, plugin loader, OAuth-app flow, or
third-party listing exists. `grep marketplace` hits only spec/index prose
deferring it (`docs/specs/00-SPEC-INDEX.md:61`, `docs/cards/README.md:68-69`).
What exists is three disjoint mechanisms:

| Capability | Really available | How configured | How it fails when absent |
|---|---|---|---|
| Email — Amazon SES v2 | Code-complete; live send needs operator AWS keys + verified identity | Env only: `OPENENGAGE_SES_*`/`AWS_*` (`crates/connectors/src/ses.rs:SesAdapter::from_env`) | Typed `SesError::Config`; gated sends retry then dead-letter (`crates/engine/src/delivery/adapters.rs:SesChannelAdapter`, `MissingAdapter`) |
| SMS — Twilio | Code-complete; live send needs operator Twilio SID/token/from-number | Env only: `TWILIO_*` (`crates/connectors/src/twilio.rs:TwilioAdapter::from_env`) | Same: `Config` → retry → `failed/provider_unavailable` (`crates/engine/src/delivery/dispatch.rs:retryable_outcome`) |
| Push — FCM / APNs | Adapter code exists; **not live-verified** (legacy FCM `key=` scheme, generic APNs payload in `crates/connectors/src/push.rs:PushAdapter`) | Env only: `OPENENGAGE_FCM_SERVER_KEY`, `OPENENGAGE_APNS_BEARER_TOKEN`+`OPENENGAGE_APNS_ENDPOINT` | Per-device `PushError::Config` → ledger `failed/push_provider_unconfigured` (`dispatch.rs:677`) |
| Outbound webhook destination | **The only DB-managed, user-installable connector** | PG row `delivery.destinations` (`crates/storage/src/delivery/model.rs:DestinationRecord`), secret AES-GCM under `OPENENGAGE_MASTER_KEY`, returned only on create/rotate | SSRF-blocked at create/test → `422 destination_url_blocked`; at delivery → `dead` (`crates/connectors/src/webhooks.rs:validate_url,deliver`) |
| In-app messages | Internal, no external provider | DB (`workflows::insert_in_app_message`) | `failed/in_app_store_failed` |
| Import sources | Generic CSV/NDJSON only; provider presets **removed** | `crates/engine/src/import_presets.rs:PRESETS` (3 generic), `catalog()` | No live pull connectors by design (`docs/specs/03-migration-and-import.md:53`) |
| OIDC identity providers | DB-managed, owner-only — closest lifecycle precedent | `app.identity_providers`, encrypted `client_secret` (`crates/storage/src/workflows.rs:upsert_identity_provider`, `apps/openengage/src/http/handlers/console_accounts.rs:upsert_identity_provider`, `require_owner`) | `disabled` default; no test-connection probe |

Explicitly **not** present: SendGrid/Postmark, Meta/Google/TikTok audiences,
Slack, warehouse/reverse-ETL, webhooks-as-source, CRM sync, SSO-as-marketplace
item. Spec defers SendGrid/Meta to v0.2 with numeric triggers
(`docs/cards/README.md:68-69`, `docs/specs/00-SPEC-INDEX.md:58,61`).

**[Local] Dashboard honesty:** Governance `channel_rows`
(`apps/openengage/src/http/handlers/dashboard/governance.rs:channel_rows`)
already labels SES/Twilio/push `configured`/`not_configured` from **env
presence only — "Provider connectivity is not probed"** — and webhooks from
count of active destinations. Any marketplace UI must keep that wording;
"installed" must never imply "verified working".

## 2. Local trace: adapters, settings, routes, worker

### 2.1 Adapter contracts

- **Channel port** `ChannelAdapter::send(OutboundMessage)->SendOutcome|AdapterError`
  (`crates/engine/src/delivery/adapters.rs:59`): `Config | Retryable{retry_after_secs,reason}
  | Permanent{reason,opt_out} | Ambiguous`. SES/Twilio implement it directly
  and via wrappers (`SesChannelAdapter`, `TwilioChannelAdapter`); `MissingAdapter`
  turns absent credentials into `Config`, never a panic. **[Local]**
- **Provider crates** (`crates/connectors/src/{ses,twilio,push,webhooks}.rs`):
  hand-rolled SigV4 SNS-RSA verify, Twilio HMAC-SHA1, webhook HMAC-SHA256
  `v1=`, SSRF guard, backoff tables. Each maps HTTP → `Config/Retryable/Permanent/Ambiguous`
  (SES: 429/5xx retry, 400/403/404 permanent, timeout `Ambiguous`; Twilio:
  20429/30001 retry, 21610 permanent+opt-out suppression, 21211/30007 permanent).
- **Destination port is not a trait dispatch.** Only `type='webhook'` exists
  (DB CHECK, `docs/specs/02-database-schema.sql:1801`; handler rejects other
  types, `destinations.rs:183`). `MockDestination` (`webhooks.rs:681`) records
  `deliver`/`delete` for tests/erasure only — **[Infer]** this, not SES/Twilio,
  is the seed of a general destination port.
- **Capture:** `capture_response` (`crates/connectors/src/lib.rs:33`) allow-lists
  headers (drops token/secret/signature/key `x-*`), truncates body to 4096 chars.

### 2.2 Settings — env vs PG split (the core gap)

| Concern | Env (process, restart to change) | PG (hot, audited) |
|---|---|---|
| SES/Twilio/push credentials, endpoints | ✅ all (`ses.rs:81`, `twilio.rs:80`, `push.rs:52`) | — |
| SNS topic / Twilio webhook token | `OPENENGAGE_SES_SNS_TOPIC_ARN`, `TWILIO_AUTH_TOKEN` → receiver 503 if unset (`provider_callbacks.rs:185,267`) | — |
| Webhook SSRF policy | `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS`, `OPENENGAGE_WEBHOOK_DENY_CIDRS`, `..._EGRESS_ALLOWLIST` (`webhooks.rs:SsrfPolicy::from_env`; `apps/openengage/.env.example:37`) | — |
| Destination endpoint/secret/limits | — | ✅ `delivery.destinations` (`signing_secret_ciphertext/nonce`, prefix-only read) |
| OIDC client secret | — | ✅ encrypted, owner-only |
| Channel caps | — | `app.settings`/`app.limits`, read-only in console (`governance.rs:200`) |

**[Local] Restart trap:** `default_adapters()` caches SES/Twilio in
`OnceLock` (`crates/engine/src/delivery/recovery.rs:22`) — env credential
rotation needs a process restart and is invisible to the dashboard until then.

### 2.3 Routes (all `/v1`, `apps/openengage/src/routes/api.rs:register`)

Destinations — the only installable lifecycle today
(`apps/openengage/src/http/handlers/delivery.rs:310` `register`,
`destinations.rs`, `outbound.rs`):

```
POST   /v1/destinations                          admin   201, secret once
GET    /v1/destinations?status=active|disabled   read
GET    /v1/destinations/{id}                     read    (prefix only, never secret)
PATCH  /v1/destinations/{id}                     admin   status active|disabled, rotate→audit destination.secret.rotated
DELETE /v1/destinations/{id}                     admin   204; pending→cancelled, FK cascade deletes history
POST   /v1/destinations/{id}/test                admin   live signed destination.test; stores last_tested_at/status
GET    /v1/destinations/{id}/deliveries          read    ?status=&event_type=
POST   /v1/destinations/{id}/deliveries/{did}/replay  admin + can_dlq_retry  202 new row, replay_of
POST   /v1/delivery-logs/discard                 admin + can_dlq_retry
POST   /webhooks/providers/ses|twilio            public, signature-verified, persist-before-200 else 503
GET|POST /unsubscribe/{token}
POST   /v1/console/identity-providers            owner only (console_accounts.rs:1030)
```

Console UI: `resources/js/pages/Destinations.tsx` (create/edit/test/toggle/
delete/replay, secret shown-once dialog) — gate is `canManage`, mirroring `admin`.
**[Local] No routes exist for SES/Twilio/push install, test, disable, or rotate.**

### 2.4 Worker contract (PG is the only queue)

- Cadence: 1 s ticks per module (`apps/openengage/src/app.rs:41` `register_worker!`).
- `delivery::tick_with_adapters(pool,cfg,email,sms)` (`recovery.rs:41`):
  reconcile stale `sending` → `recover_webhooks` (expired leases) → claim ≤20
  jobs/tick, 300 s lease, kinds `delivery.send` | `delivery.webhook`
  (`FOR UPDATE SKIP LOCKED` via `store::claim_jobs`).
- Send path (`dispatch.rs:process_send_job`): gate+counters+`sending` lease in
  one tx → provider call **outside** tx → fenced finish. `Ambiguous` never
  blind-resends: stays `sending`, reconciler marks `reconciled/ambiguous_unresolved`.
- Webhook path (`crates/engine/src/delivery/webhooks.rs:process_webhook_job`):
  disabled destination → `cancelled/destination_disabled`; `ActivationPolicyGate`
  (erased→`user_erased`, webhook/analytics consent denied→`consent_required`,
  suppression→`suppressed`; **caps/quiet-hours never apply**); per-destination
  concurrency reschedule; backoff `[5,30,120,600,3600,21600,86400]±20%`,
  `Retry-After` wins, cap 86400 → `dead` at `max_attempts` (default 8).
- Fan-out: `enqueue_outbound_for_event` (`crates/storage/src/delivery/outbox.rs:224`)
  inserts per active subscribed destination, `UNIQUE(destination_id,dedupe_key)`;
  journey `webhook` nodes target one destination and reject inactive ones
  (`crates/storage/src/journeys/actions.rs:161`).

## 3. Competitor catalogs (primary sources)

### Segment (Twilio) — source→destination binding, Actions framework

- **[Doc]** Catalog of sources/destinations; add flow = pick destination →
  bind **source** → enter credentials → **toggle enable** — a destination
  created but not enabled receives nothing, and disabled destinations block
  all data; replay (Business tier) can resend the disabled window, even to a
  currently-disabled destination ([Destinations Overview](https://www.twilio.com/docs/segment/connections/destinations),
  [Add a destination](https://www.twilio.com/docs/segment/connections/destinations/add-destination)).
- **[Doc]** Two generations: classic destinations and **Destination Actions**
  (global auth settings + per-action triggers/mappings; ≥1 enabled mapping
  required for data to flow; warn against running both → duplicates)
  ([Destination Actions](https://www.twilio.com/docs/segment/connections/destinations/actions)).
- **[Doc]** Cloud-mode (server-translated; retries/replays/privacy blocking
  available) vs device-mode (SDK on device; richer features, bypasses Segment
  visibility). Segment recommends cloud-mode ([Connection modes](https://www.twilio.com/docs/segment/connections/destinations#connection-modes)).
- **[Doc]** Retries between Segment and destinations: ~4 h randomized
  exponential backoff; separate client-library retry table
  ([Retries](https://www.twilio.com/docs/segment/connections/destinations#retries)).
- **[Doc]** Testers are first-class: **Event Tester** (all enabled mappings,
  real event lands in end tool, shows request/response/status per API call;
  write-access required; bypasses destination filters) and **Mappings Tester**
  (single mapping, editable fields) ([Testing connections](https://www.twilio.com/docs/segment/connections/test-connections)).
- **[Doc]** Per-call routing: `integrations:{All:false, X:true}` object and
  schema-level blocking ([Schema controls](https://www.twilio.com/docs/segment/connections/sources/schema/destination-data-control));
  hashing of PII for ad destinations ([Hashing](https://www.twilio.com/docs/segment/connections/destinations#hashing)).

### Customer.io — directory + actions + API-call tester

- **[Doc]** Directory splits **Data In / Data Out / Web** (web = browser-direct,
  bypasses Customer.io servers, no action log — harder to debug); warehouse
  integrations are batched, others real-time ([Data-out overview](https://docs.customer.io/integrations/data-out/getting-started/),
  [Integration directory](https://docs.customer.io/integrations/directory/)).
- **[Doc]** Setup: Add integration → settings (OAuth/API key inline) →
  optionally bind data sources → **Enable Integration**; "Save and connect
  later" leaves it inert ([Data-out overview](https://docs.customer.io/integrations/data-out/getting-started/)).
- **[Doc]** **Actions** = editable source→destination field mappings (can be
  disabled individually); **API Call Tester** sends formatted test calls before
  sources are connected; Overview tab shows completed/failed volume + latency.
- **[Doc]** Retries: up to 14 attempts, ~3 h window; **no retry on definitive
  400/403**; retry on 429/5xx/network; fixed settings are picked up on next retry
  ([Retries](https://docs.customer.io/integrations/data-out/getting-started/#retries-how-we-handle-outages)).
- **[Doc]** Granular permissions: Integrations **View/Edit/Create/Delete**
  accumulated in order; Edit = enable/disable/edit existing + enable/disable
  actions; some integrations (warehouses, Mixpanel/Amplitude) additionally need
  "Export data"; removing an integration deletes its settings and its public
  keys ([Create & assign custom roles](https://docs.customer.io/accounts/settings/team/create-roles/),
  [Amplitude metrics example — toggle vs remove](https://docs.customer.io/integrations/data-out/connections/amplitude-metrics/)).
- **[Doc]** UI-disabled destination **cannot** be re-enabled per-call via the
  `integrations` object — workspace switch is a hard gate, call flag is a filter
  ([Go source: Selecting Destinations](https://docs.customer.io/integrations/data-in/connections/servers/go/)).

### Klaviyo — app marketplace, statuses, OAuth review gate

- **[Doc]** Integrations tab lists installed (incl. disabled) with **statuses:
  Enabled / Disabled / Setup incomplete / Action required**; marketplace at
  `marketplace.klaviyo.com` searchable/by category, mixes Klaviyo-built and
  vetted third-party apps; install = Install → follow platform flow → return
  and **Complete setup** if incomplete ([Understanding the integrations tab](https://help.klaviyo.com/hc/en-us/articles/16741902158491)).
- **[Doc]** One integration **per type per account** is a stated constraint
  ([Integrations FAQ](https://help.klaviyo.com/hc/en-us/articles/115005081007)) —
  **[Infer]** the opposite of Segment/Customer.io multi-instance.
- **[Doc]** Third-party apps: **OAuth required for marketplace listing**,
  least-permissive scopes enforced at review, app review + listing requirements,
  mandatory help docs (install guide, data reference, use-case how-to)
  ([Make API calls using OAuth](https://developers.klaviyo.com/en/docs/set_up_oauth),
  [Join the ecosystem](https://developers.klaviyo.com/en/docs/build_your_integration),
  [Help-doc templates](https://developers.klaviyo.com/en/docs/drive_integration_adoption)).
  Account-managed (once per account) vs user-managed apps (per-user tokens,
  auto-revoked on role change) ([Build a user-managed app](https://developers.klaviyo.com/en/docs/user_scoped_apps)).
- **[Doc]** Permissions: Analysts view-only on integrations; Owner/Admin/Manager
  or custom "API keys and integrations: Edit" manage them
  ([Static roles reference](https://help.klaviyo.com/hc/en-us/articles/115005231648),
  [Custom roles](https://help.klaviyo.com/hc/en-us/articles/40493034144795)).

### Comparison distilled

| Axis | Segment | Customer.io | Klaviyo | Open-Engage today |
|---|---|---|---|---|
| Catalog unit | Destination bound to a Source | Data-out integration + Actions | App/integration per type | Webhook destination row only |
| Multi-instance | Yes (per source) | Yes (per workspace+source) | **No** (1/type/account) | Yes (webhooks); env-singleton SES/Twilio |
| Enable gate | Toggle after credentials | Enable Integration / state toggle | Enabled/Disabled/Setup incomplete/Action required | `status active|disabled`; SES/Twilio none |
| Test before enable | Event/Mappings Tester (real event) | API Call Tester + Test connection | Developer tools sample data/logs | `POST …/test` live probe (webhooks only) |
| Mappings | Actions triggers+mappings | Editable Actions | Fixed per built-in app | 9 fixed webhook event types, no mapping |
| Retry | ~4 h exp. backoff | 14 tries/~3 h, no 4xx retry | Provider-side (n/a, inbound pull) | Webhook ≤8 default, to 24 h; send `min(1h,4^n)` |
| Replay/DLQ | Replay (paid tier) | Retry with fixed settings | — | Replay + discard, `can_dlq_retry` gate |
| Credential still | API key/OAuth in settings | API key/OAuth inline | OAuth scopes, least-privilege review | Webhook secret PG-encrypted; providers env-only |
| Remove semantics | Disable blocks data; delete via API | Remove deletes settings+public keys | Disconnect per account/user | Delete cascades delivery history |

## 4. Honest lifecycle specification for Open-Engage [Rec]

Smallest complete model that reuses what exists — **no plugin runtime, no
second store, PG only**. Definitions stay in code (like `PRESETS`); installations
live in PG (like destinations/OIDC). Do not build a third-party marketplace
until ≥1 external connector ships — that is Klaviyo's review/OAuth apparatus,
unjustified for a self-hosted single-tenant product.

### 4.1 Objects

```
connector_definition   (code, not a table)  key, kind: channel|destination|source|identity,
                                            fields[] {name,label,secret?,required,env_fallback?},
                                            events[] (destinations), test: probe|live_event|none
delivery.connector_installations (new PG table, mirrors destinations+identity_providers)
  installation_id, definition_key, name, kind,
  status: draft|testing|active|disabled|action_required|removed (tombstone, keep for audit),
  config jsonb (non-secret), secret_ciphertext/nonce (one blob per field or per installation),
  secret_prefix, last_tested_at, last_test_status, last_error_class,
  created_by/updated_by, created_at/updated_at
```

- Migrate SES, Twilio, FCM, APNs from env to installations with encrypted
  secrets; **keep env as bootstrap/fallback** so existing compose installs
  don't break, and delete the `OnceLock` singleton assumption: worker resolves
  the active installation per tick from PG (cheap indexed read) or caches keyed
  by `updated_at`. **[Rec — fixes §2.2 restart trap]**
- Webhook destinations become `kind=destination, definition_key=webhook`
  installations; keep `delivery.destinations` rows readable behind the new
  API or migrate them in one PG migration. Do not run both writers.
- One **active** installation per channel by default (Klaviyo-like, simpler);
  allow multiple webhook destinations (today's behaviour). State this in UI.

### 4.2 Flows

**Install** (`draft`) → enter non-secret config + secrets (write-only fields,
blank = keep) → validate (SSRF for URLs; shape checks per definition) →
**Test** (does not enable) → **Enable** → `active`.
**Test**: channel = provider "ping" that sends nothing billable where possible
(e.g. SES `GetAccountSendingEnabled`/identity check, Twilio account fetch);
destination = existing live `destination.test` probe
(`destinations.rs:test_destination`) with synthetic non-PII payload.
Record `last_tested_at/status/error_class`; a failed test never flips status.
**Disable**: `active→disabled` keeps config+secrets, stops fan-out at claim
time (exactly today's `destination_disabled` path, `webhooks.rs:95`); pending
rows cancel, in-flight finish or lease-expire. **Enable** re-validates URL/
secret decryptability first. **Remove**: hard-delete row + secrets, cancel
pending, keep audit row + tombstone status in audit log only (history cascade
is today's webhook behaviour — call it out in confirm dialog; prefer soft
`removed` for channels with ledger history so `provider` names stay resolvable).
**Rotate secret**: PATCH with new secret → re-encrypt, audit
`connector.secret.rotated`, old secret invalid immediately (single-secret v1;
dual-secret overlap is a later feature, say so).

### 4.3 Permissions (reuse the 5 scopes, don't invent a 6th yet)

`crates/domain/src/lib.rs:Scope` is closed at 5 values and role ceilings derive
from it (`Role::scopes`). **[Rec]**

| Action | API key | Console role | Notes |
|---|---|---|---|
| View installations (no secrets, prefix only) | `read` | Analyst+ | Mirror `list_destinations` |
| Create/edit/test/enable/disable | `admin` | Admin, Growth (has `admin`) | Analyst/Member cannot |
| Remove / rotate secret | `admin` | Admin+ | Owner-only is today's OIDC precedent — use owner for **remove** if cheap |
| Replay/discard deliveries | `admin` + `can_dlq_retry` | same | Keep `outbound.rs:require_dlq_capability` exactly |

### 4.4 Failure states (map 1:1 onto existing error classes — no new taxonomy)

| State shown | Trigger | Worker behaviour (already implemented) |
|---|---|---|
| `not_configured` | No active installation / env absent | `AdapterError::Config` → retryable job → `failed/provider_unavailable` at max attempts; push: `push_provider_unconfigured` |
| `action_required` | Test failed, secret undecryptable, SSRF re-block at delivery | Webhook: `dead/secret_undecryptable`, `dead/destination_url_blocked:<reason>`; set `last_error_class`, never auto-disable |
| `rate_limited` | Provider 429/`Retry-After` (in `last_error`, transient) | `retry_after` wins, cap 3600 s (send) / 86400 s (webhook) |
| `ambiguous` | Timeout after possible provider accept | Stay `sending`; reconciler → `reconciled` or `failed/ambiguous_unresolved` + manual review. **Never blind-resend** |
| `dead` (DLQ) | `attempts ≥ max_attempts`, permanent 4xx, SSRF | Visible in Delivery Logs; replay only via §2.3 gated route |
| `disabled` | Operator toggled off | Pending → `cancelled/destination_disabled`; no new fan-out |

### 4.5 Privacy & security invariants (non-negotiable, all already local)

1. Secrets: AES-256-GCM under `OPENENGAGE_MASTER_KEY`, ciphertext+nonce in PG,
   plaintext returned **only** on create/rotate, prefix on read, never in
   logs/errors/audit payloads (`destinations.rs:destination_json`).
2. Outbound payloads: refs/hashes only — 9 webhook event types carry ids,
   `message_id`, `provider_message_id`, timestamps; no raw email/phone
   (`dispatch.rs:enqueue_message_event`, `outbox.rs:outbound_envelope`).
   **[Infer]** any future ad/CRM destination must hash PII there, Segment-style,
   and state it in its definition's data reference.
3. Gates at claim time, every attempt: suppression → consent → (channels only)
   caps/quiet-hours; webhooks/destinations skip caps/quiet-hours by design.
   Erased user → `user_erased`, zero provider calls.
4. Erasure propagates: `destination_delete` step enqueues a signed
   `profile.deleted` webhook per destination that received the user
   (`crates/engine/src/security/erasure.rs:292`, `storage/.../erasure.rs:insert_destination_delete`);
   provider channels have no delete API — suppression-by-hash is the record.
   A new destination definition **must** declare its erasure behaviour
   (`webhook_delete | suppression_only | none`) or it cannot be enabled.
5. SSRF: validate at create/update/**test and every delivery attempt**,
   pinned vetted IP, ≤3 re-validated redirects, 64 KiB response cap
   (`webhooks.rs:validate_url,deliver`); egress allowlist env still applies.
6. Inbound provider webhooks: signature verify + persist-before-200, else
   `503` so provider retries; missing config → `503`, never `200`
   (`provider_callbacks.rs`). New providers must follow this or state why not.

## 5. Acceptance tests [Rec — name them before building]

Reuse existing suites where noted; new ids prefixed `MKT-`.

| ID | Assertion | Existing anchor |
|---|---|---|
| MKT-01 | Install SES/Twilio from PG secret; send succeeds with env unset; secret absent from GET/list/logs/audit | `destinations.rs` secret tests; `API-017,SEC-006` |
| MKT-02 | Test with bad credential → `action_required`, installation stays `draft/disabled`, zero customer messages sent | `test_destination` |
| MKT-03 | Disable mid-queue: pending cancelled `destination_disabled`, in-flight lease finishes once, other destinations unaffected | `INT-085,CONC-023` |
| MKT-04 | Rotate secret: in-flight deliveries signed with old secret complete; new deliveries verify with new only; audit `connector.secret.rotated` without secret | `API-016/017` |
| MKT-05 | Scope matrix: `read` cannot test; `analyst` cannot enable; replay without `can_dlq_retry` → 403 | `outbound.rs:require_dlq_capability` |
| MKT-06 | Secret undecryptable (wrong master key) → `dead/secret_undecryptable`, no panic, queue flows | `webhooks.rs:174` |
| MKT-07 | Ambiguous provider timeout → exactly ≤1 provider acceptance; ledger `reconciled|ambiguous_unresolved`, never duplicate | `CONC-006,CONC-024,PERF-008` |
| MKT-08 | SSRF corpus against install+test+delivery (private/metadata/DNS-rebind/redirect-to-private) → 0 connections to private listener | `SEC-002` (30 vectors, in `webhooks.rs:824`) |
| MKT-09 | Erasure: each active destination gets exactly one `profile.deleted` (dedupe), pending cancelled, canary reads = 0 | `INT-088` |
| MKT-10 | Consent denied (webhook/analytics) → cancelled `consent_required`; caps exhausted + quiet hours still deliver webhook | `INT-081` |
| MKT-11 | Remove installation: secrets gone, pending cancelled, audit tombstone remains, replay of its dead rows → 409/gone | `destination.deleted` |
| MKT-12 | Env-fallback precedence documented & tested: PG active wins over env; removing PG installation falls back only if env present, else `not_configured` (stated in UI) | `governance.rs:channel_rows` |
| MKT-13 | Worker picks up PG credential rotation **without restart** (next tick) and caches HTTP clients (no per-send client rebuild) | `recovery.rs:default_adapters` (regression guard) |
| MKT-14 | One poison destination/provider → DLQ `dead`, ticks keep flowing for others within same minute | `CONC-023,REL-03` |

## 6. Top priorities & caveats

**Priorities (in order):**
1. **[Rec] Unify SES/Twilio/push into PG installations** (encrypted secrets,
   test/disable/rotate, no-restart rotation) — closes the biggest honesty gap:
   today the dashboard can only say "env present".
2. **[Rec] Fold webhook destinations into the same lifecycle/status model**
   (`draft/testing/active/disabled/action_required`) without breaking the
   existing API, DLQ replay, or `can_dlq_retry` gate.
3. **[Rec] Ship one new destination only behind its definition contract**
   (data reference, test probe, erasure behaviour, failure mapping) — Meta
   audiences remain gated by the existing numeric trigger (§1), not by enthusiasm.
4. **[Rec] Keep definitions in code; defer any third-party/OAuth marketplace**
   until a second-party connector needs listing/review. Klaviyo's apparatus
   (§3) is the reference, not the starting point.

**Caveats:**
- **[Infer]** Push (FCM legacy scheme in `push.rs`) and SES/Twilio live sends
  are code-complete but **not live-verified in this repo** — no credentials,
  no provider sandbox evidence. Label them "implemented, unverified live" in UI.
- **[Local]** `OnceLock` adapters + env reads in `push.rs` per-device loop mean
  current behaviour differs from §4.2's no-restart target; MKT-13 must pass
  before claiming hot rotation.
- **[Doc]** Vendor pages move (Segment docs now under twilio.com; Customer.io
  "Web" integrations bypass server logs entirely) — re-fetch before quoting
  counts/limits in release notes. Retry windows above are as documented on
  the fetched dates, not SLAs.
- **[Local]** `delivery.destinations.config jsonb` exists in DDL
  (`02-database-schema.sql:1804`) but is unused by handlers — **[Infer]** free
  room for destination config, but verify against actual migrations before use.
- Scope: research only. No product code changed; only this file written.

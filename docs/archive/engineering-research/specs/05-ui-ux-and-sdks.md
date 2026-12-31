---
title: "Open-Engage v0.1 — Dashboard UI/UX & SDK Contracts (web-js, Android, iOS, server-rust)"
status: "Authoritative for dashboard UX and SDK client behaviour; wire fields owned by 01-api-contracts.md"
date: 2026-12-28
owner: "Reviewer 4 (Dashboard UI/UX & Native SDK Auditor)"
inputs:
  - docs/specs/00-SPEC-INDEX.md
  - docs/specs/01-api-contracts.md (re-read at write time, 2026-12-28)
  - docs/specs/02-database-schema.sql
  - docs/specs/03-migration-and-import.md
  - docs/specs/04-security-and-reliability.md
  - docs/specs/06-test-strategy.md
  - docs/specs/07-runtime-and-workspace.md
ground-truth-overrides:
  - "Single-tenant/single-org: no tenant field, switcher, or picker in UI text, URLs, payloads, or SDK events"
  - "SDKs are exactly sdks/web-js, sdks/android (Kotlin), sdks/ios (Swift), sdks/server-rust; mobile specs are v0.1 specs (implementation sequenced in cards)"
  - "Dashboard is read-only for authoring in v0.1; assets embedded in the single binary served by apps/api (07-runtime-and-workspace.md §1.1)"
---

# 05 — Dashboard UI/UX & SDKs

This document owns (a) **SDK client behaviour** for the four v0.1 SDKs on top of the wire
contracts in `01-api-contracts.md`, and (b) **dashboard UX** for the read-only console.
It never restates a wire field differently from `01-api-contracts.md`: every wire name
below is copied verbatim from the current `01` (re-read immediately before writing) and
cited as `01 §x`. Behaviour that `01` leaves open and this file decides is labelled
**05-defined** and collected in §7.3; platform facts verified via Context7 carry citations,
everything else is behaviour-level and tagged where unverified.

## 1. Scope & locks

### 1.1 Single-organisation lock

- One self-hosted instance, one organisation (`01 §1.4`: no tenant entity/parameter in
  any path, query, body, or header). The dashboard has **no switcher, picker, or tenant
  label**; the header shows only the product name and the signed-in user's name/role.
- No tenant identifier appears in dashboard URLs, API payloads consumed by the UI, or SDK
  event envelopes. If an API response ever carries one, the UI ignores the field (clients
  must ignore unknown fields, `01 §1.2`) — it is never rendered, persisted, or sent back.

### 1.2 Read-only authoring boundary (v0.1)

The dashboard is a **read-only console** (`04 §2.2`; `07 §1.1`). Authoring — creating or
editing segments, journeys, templates, destinations, imports, profiles, consents — is via
the HTTP API (and CLI for bootstrap/settings) only. The browser session may invoke exactly
these operational mutations and nothing else:

| Mutation | Endpoint (`01`) | Gate (§1.3) | Dashboard treatment |
|---|---|---|---|
| Erasure request create | `POST /v1/privacy/erasure` (§11.1) | `privacy:erase` | Form + type-to-confirm (§4.5) |
| Retention purge, `dry_run: true` | `POST /v1/privacy/retention/purge` (§11.4) | `privacy:erase` | Default; shows candidates counts |
| Retention purge, execute | same, `dry_run: false` | `privacy:erase` + `owner` role | Type-to-confirm (§4.5); hidden for non-owners |
| Outbound delivery replay | `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` (§10.1.8) | `admin` | Confirm dialog (§4.5); only when real service returns `409 delivery_not_replayable`-eligible states (`failed`/`dead`/`cancelled`) |
| Segment preview | `POST /v1/segments/{segment_id}/preview` (§7.4.6) | `read` | Read-only by contract ("Idempotency: Read-only") |

Every other browser `POST`/`PUT`/`PATCH`/`DELETE` is out of contract: the server must not
accept a console session for non-enumerated mutations (see §7.1 for the `04 §2.2` /
`06 SEC-014` reconciliation this requires), and the UI offers no button for it.
Destination **delete** (`DELETE /v1/destinations/{destination_id}`, `01 §10.1.5` exists
API-side) is **not** offered in the v0.1 dashboard; its confirm pattern is specified in
§4.5 only so the pattern is settled if the orchestrator enables it later.

### 1.3 Embedded assets, no frontend container

- Dashboard front-end source is built at build time and its assets are **embedded in the
  single `openengage` binary** and served by the API loop (`07 §1.1`: "`app` … Dashboard is
  static assets embedded in the binary/image and served by the API loop — there is no
  `apps/dashboard` service/container"). Embedding mechanism (e.g. a rust-embed-style crate)
  is `[UNVERIFIED]` — card-level choice, not specified here.
- `docker compose` stays 2 services (`postgres`, `app`); there is no separate frontend
  container, dev server, or runtime CDN dependency. The bundle must work fully offline
  from the binary (no external fonts/scripts).
- The browser never holds an API key. Authentication is the `oe_session` cookie only
  (`04 §2.2`, §4.2 below); the JS bundle contains no secrets.

### 1.4 SDK set and phasing

| SDK | Directory | Spec status | Implementation phase |
|---|---|---|---|
| Web JS (TypeScript) | `sdks/web-js` | v0.1 (`01 §5.1` + §2–3 here) | Build first (contract already in `01`) |
| Server Rust (async) | `sdks/server-rust` | v0.1 (`01 §5.2` generic wire + §2–3 here) | Build second |
| Android (Kotlin) | `sdks/android` | **v0.1 spec now** (§2–3 here): contracts + offline queue + batching | Build after web-js/server-rust, order in cards |
| iOS (Swift) | `sdks/ios` | **v0.1 spec now** (§2–3 here): contracts + offline queue + batching | Build after web-js/server-rust, order in cards |

Mobile SDK *specifications* are in scope for v0.1 even where implementation lands in a
later card sequence; do not tag the Android/iOS specs themselves out of scope (see §7.2
for the conflicting tag in `07 §7`). All four SDKs speak the identical wire contract
(`01 §4`, §5.2: "there is no separate wire format").

### 1.5 Banned stale reference

Any Flutter/Dart SDK mention (directory, placeholder package, toolchain, or test) is a
stale reference and a defect in v0.1 — occurrences found at read time are listed in §7.1
for their owning reviewers to remove; this document adds no placeholder.

### 1.6 Authority map

| Concern | Owner |
|---|---|
| Wire paths, fields, status/error codes, limits | `01-api-contracts.md` |
| Import job/DLQ/dry-run report shapes | `03-migration-and-import.md` (§8, §9.4, §10) |
| Console session, roles, CSRF, scopes enforcement | `04-security-and-reliability.md` (§2.2–2.3) + `01 §1.3` (5 scopes) |
| Runtime topology / embedded dashboard | `07-runtime-and-workspace.md` (§1.1) |
| SDK client behaviour, queue/retry semantics | this file (§2–3) |
| Dashboard IA, pages, states, a11y | this file (§4) |
| Test IDs for new scenarios | this file §6 proposes; **Reviewer 5 registers them in `06`** |

## 2. SDK common contract (all four SDKs)

Unless a row says otherwise, this section applies identically to `sdks/web-js`,
`sdks/android`, `sdks/ios`, and `sdks/server-rust`.

### 2.1 Surface matrix

| Capability | Wire (`01`) | web-js | android | ios | server-rust |
|---|---|---|---|---|---|
| init/config | — | `init(options)` (§5.1) | `OpenEngage.init(context, config)` | `init(config:)` | `Client::new(config)` (async) |
| identify | `POST /v1/identify` (§4.2) | yes | yes | yes | yes (awaited) |
| track | `POST /v1/track` (§4.3) | yes | yes | yes | yes (awaited) |
| page | `POST /v1/page` (§4.4) | yes | yes | yes | yes (awaited) |
| screen | `POST /v1/screen` (§4.5) | yes (§2.10) | yes | yes | yes (awaited) |
| group | `POST /v1/group` (§4.6) | yes (§2.10) | yes | yes | yes (awaited) |
| alias | `POST /v1/alias` (§4.7) | yes (§2.10) | yes | yes | yes (awaited) |
| consent | `POST /v1/profiles/{user_id}/consents` (§6.10) | `consent(input)` (§5.1) | `consent(...)` | `consent(...)` | `consent(user_id, ...)` (§3.4) |
| reset | — | yes (§5.1) | yes | yes | documented no-op (§3.4) |
| flush | `POST /v1/batch` (§4.8) | yes (§5.1) | yes | yes | documented no-op (§3.4) |
| batch | `POST /v1/batch` (§4.8) | internal drain only | internal drain only | internal drain only | explicit `batch(...)`, internally chunked |

Notes:

- There is **no `setConsent` name in `01`**; the web contract name is `consent`
  (`01 §5.1`). All SDKs use `consent` to avoid inventing a second name. (If a future `01`
  revision adds a setter alias it will be adopted verbatim then.)
- `group` is accepted and stored as a plain event (`type = "group"`,
  `properties.group_id = groupId`, `properties.traits = traits`, `01 §4.6`); there is no
  B2B/group model in any SDK (no group cache, no group traits state beyond the stored-event
  `traits` argument).
- `alias(previousId, newId)` maps `previousId → previousId` and `newId → userId` on the
  wire (`01 §4.7` field table). Argument order at SDK level is previous-first on all four.
- Server-rust methods are **awaited per call** (no offline queue, §3.4); queued SDKs
  (web/mobile) resolve at enqueue per `01 §5.1`. Identity-ack ordering (§2.4) therefore
  applies to queued SDKs directly and to server-rust via normal `await` sequencing.

### 2.2 Init / config

Config field names are `01 §5.1`-verbatim (`writeKey`, `apiHost`, `flushIntervalMs`,
`flushAt`, `maxQueueEvents`, `maxQueueBytes`, `persist`, `onError`, `onQueueDrop`).
There is no `baseUrl` field in `01`; `apiHost` is that field (``/v1/...` appended`,
`01 §5.1` Options). Platform-idiomatic spellings in Kotlin/Swift/Rust map 1:1 in meaning
(Kotlin/Swift camelCase as-is; Rust snake_case `api_host`).

| Option | Default (web) | Mobile default | Server-rust | Constraints |
|---|---|---|---|---|
| `writeKey` (**required**) | — | — | — | Key with `ingest:write` (`01 §5.1`, §1.3). Never logged. |
| `apiHost` | `http://localhost:8080` | same | same | Base URL; SDK appends `/v1/...`. Trailing slash tolerated (normalised). |
| `flushIntervalMs` | `10000` (`01 §5.1`) | **30000** (05-defined, §3.2/3.3) | n/a (no timer; §3.4) | Web range 1,000–600,000 (`01 §5.1`); mobile same range applied by parity |
| `flushAt` | `20` | `20` | n/a | 1–250; also splits at 250 events/batch (`01 §5.1`) |
| `maxQueueEvents` | `5000` | `5000` | n/a (§3.4) | ≥ 1 |
| `maxQueueBytes` | `4194304` | `4194304` | n/a | ≥ 65536; measured on serialised envelope bytes |
| `persist` | `true` | always persist (no option) | n/a | `false` = memory-only queue, documented loss on reload (`01 §5.1` semantics; mobile has no memory-only mode in v0.1) |
| `onError` | no-op | no-op | n/a (errors returned) | Called `(problem, envelope)` on non-retryable failures (`01 §5.1`); see §2.8 logging limits |
| `onQueueDrop` | no-op | no-op | n/a | Called with dropped envelope when a cap/TTL drop occurs (`01 §5.1` + §2.5) |

Auth on the wire is unchanged: queued SDKs send `X-Write-Key` (or `Authorization: Bearer`)
per `01 §5.1`; server-rust sends `X-Write-Key` for ingest and `Authorization: Bearer` for
consent (§3.4), both per `01 §5.2`. `init` is idempotent per app/page/process: a second
call returns the existing client and ignores new options (`01 §5.1` web rule, applied to
mobile; server-rust `Client` construction is cheap and each instance is independent).

### 2.3 Event envelope (verbatim from `01 §4.1`, §4.2–4.8, §5.1)

Every queued envelope — and every server-rust request item — is exactly the `01` ingest
object. No SDK adds fields of its own at top level.

| Field | Type | Required | Rule |
|---|---|---|---|
| `type` | string | yes | `identify` \| `track` \| `page` \| `screen` \| `group` \| `alias` (`01 §4.1`, §4.8 item types). `01 §5.1` web table lists only three; §7.1 flags the gap — wire `01 §4` governs |
| `userId` | string | conditional | At least one of `userId`/`anonymousId` (`01 §4.1`); ≤256 chars |
| `anonymousId` | string | conditional | As above; queued SDKs generate `anon_<uuidv7hex>` and persist it (`01 §5.1` web; §3.2/3.3 mobile) |
| `messageId` | string | yes (SDK-generated) | Generated **once at enqueue/call time**, never regenerated on retry (`01 §5.2`); ≤100 chars (`01 §4.9`). Generation: UUIDv7 preferred; web uses `crypto.randomUUID()` when available, else a `crypto.getRandomValues` UUID (`01 §5.1`) — both are valid UUIDs so `01 §1.6` adopts them as `event_id` |
| `timestamp` | string | yes (SDK-set) | RFC 3339 UTC `Z` at enqueue time unless caller supplied one via options; must satisfy `01 §1.10` (≤ now+300 s, within retention) server-side |
| `context` | object | yes | `{ library: { name, version }, ... }`; web adds `page {path, referrer, title, url}`, `userAgent`, `locale`, `timezone` (`01 §5.1`); mobile adds `locale`, `timezone`; server-rust sends `library` only plus caller context. Accepted but **not persisted** on the event row (`01 §4.1`, §3.2 note) |
| `integrations` | object | no | Caller-supplied passthrough; accepted and ignored server-side (`01 §4.1`) |
| `event` | string | track only | `^[a-z][a-z0-9_]{0,99}$`, stored as event `type` (`01 §4.3`) |
| `name` | string | page/screen, optional | ≤256 chars; copied to `properties.name` (`01 §4.4`, §4.5) |
| `properties` | object | track/page/screen | Permissive by default; ≤500 top-level keys (`01 §4.9`) |
| `traits` | object | identify; group | identify: merged into profile (`01 §4.2`); group: stored as `properties.traits` (`01 §4.6`) |
| `groupId` | string | group only | ≤256 chars; stored as `properties.group_id` (`01 §4.6`) |
| `previousId` | string | alias only | ≤256 chars (`01 §4.7`) |

Per-call options (all SDKs, names verbatim from `01 §4.1` envelope): `messageId`,
`timestamp`, `context`, `integrations`. A caller-supplied `messageId` is used as-is and
preserved across retries (dedupe depends on it, `01 §5.2`). Non-JSON-serialisable
`properties`/`traits`/`context` values are rejected client-side before enqueue with
result `notQueued(reason: "invalid_payload")` (queued/mobile) or a typed error
(server-rust) — never partially queued. Batch drains go to `POST /v1/batch` as
`{"batch":[…], "context"?, "integrations"?}` with root-context merge semantics of
`01 §4.8` (item-level keys win); SDKs never set a root `context`/`integrations` unless the
caller supplied per-call values that differ — default drains send only `batch`.

### 2.4 Identity semantics & identity-ack ordering

- **Stored identity (queued SDKs):** `identify(userId, traits)` persists the identity
  locally (`01 §5.1` web keys, §3.2/3.3 mobile equivalents) and enqueues an `identify`
  envelope carrying both `anonymousId` and `userId`. Subsequent envelopes created after
  the `identify` call carry that `userId`.
- **Identity-ack ordering (normative, `01 §5.1`):** after an `identify` enqueue, no later
  envelope is put on the wire until that `identify` is acknowledged (accepted batch item,
  `202` accepted, or `409 duplicate_event` treated as accepted). If `identify` is
  non-retryable-rejected (`400/401/403/410/413/415/422`, §2.6), held envelopes are
  reported via `onError` and removed with it (never sent under a half-applied identity);
  if retryable-failed, held envelopes stay queued in order. Ordering is by enqueue
  sequence number, which is also the wire order in every batch.
- **`reset()`:** best-effort `flush()` first, then clears stored `userId`/`traits` and
  **rotates** `anonymousId`; already-queued envelopes keep the identity they were created
  with (`01 §5.1`). Consent state is **not** cleared by `reset()` (05-defined: rotating
  identity must not silently lift a consent denial; only an explicit `consent()` call
  changes it). Calls made during an in-flight pre-reset flush keep their creation-time
  identity and sequence position.
- **`alias` vs `identify` races:** whichever is enqueued first applies first (sequence
  order); the server's deterministic-merge/quarantine rules (`01 §4.1`) decide conflicts —
  SDKs never pre-merge, rewrite queued `userId`s, or drop a queued `alias`.
- **Server-rust:** stateless; every method takes `user_id` explicitly (§2.10). Ordering is
  the caller's `await` order; concurrent futures are not reordered or serialised by the
  SDK (documented, §3.4).

### 2.5 Offline queue, batching & bounds (queued SDKs)

| Bound | web-js | android | ios | Source |
|---|---|---|---|---|
| Storage | localStorage keys `openengage:queue:v1`, `openengage:identity:v1`, `openengage:anonymous_id:v1`, `openengage:consent:v1` | Room/SQLite queue table + private identity store (§3.2) | Persistent queue file + identity file (§3.3) | `01 §5.1` (web); mobile 05-defined mechanism, same semantics |
| Persist-before-resolve | yes | yes | yes | `01 §5.1`: persisted before `{queued:true}` resolves |
| `maxQueueEvents` | 5000 | 5000 | 5000 | `01 §5.1` default, parity |
| `maxQueueBytes` | 4194304 | 4194304 | 4194304 | `01 §5.1` default, parity |
| Queue TTL (never-attempted rows only) | **30 days** (05-defined) | **30 days** | **30 days** | Envelopes with `timestamp` older than 30 d are pruned at init/enqueue via the drop path (`onQueueDrop`, `droppedCount`). Rationale: server rejects older than retention with `422 event_out_of_retention` (`01 §1.10`, default 30 d) — pruning at the same bound loses nothing the server would accept; if a deployment sets retention <30 d the earlier cutoff arrives via the non-retryable `422` path instead (§2.6), still surfaced, never silent. **This TTL never applies to a row that has been attempted** — see the next row |
| Ambiguous-outcome retry budget (attempted rows) | `first_attempt_at + 24 h − 5 min` default | same | same | `first_attempt_at` is persisted atomically *before* the first network attempt (`01 §1.6`). After any ambiguous outcome (network/timeout/`5xx`/malformed `2xx` receipt, §2.6) the row keeps its original `messageId` and may be retried only until that deadline (server dedupe window, default 24 h, minus safety margin, default 5 min — §7.3). Past the deadline: no new-ID resend; surface as expired-ambiguous via `onError` (code/count only, no envelope) and retain the record per the drop path above (`onQueueDrop` + `droppedCount`) — never silent, never renumbered. A clock moving backwards never extends the deadline |
| Overflow policy | drop **oldest**, `onQueueDrop(envelope)` + `client.droppedCount` | same (`droppedCount` property) | same (`droppedCount`) | `01 §5.1`: "Dropping is never silent" |
| Flush trigger | every `flushIntervalMs` (10 s), at `flushAt` (20), `visibilitychange`→hidden, explicit `flush()` | timer 30 s, at `flushAt`, app-background, WorkManager, explicit `flush()` | timer 30 s, at `flushAt`, app-background, background URLSession, explicit `flush()` | `01 §5.1` (web); mobile 05-defined |
| Wire batch cap | ≤250 events **and** ≤400,000 serialised bytes per `POST /v1/batch` | same | same | `01 §5.1` drain rule; server caps are 2,500 / 512,000 / 32,768-per-event (`01 §4.9`) and must never be approached by queued SDKs |
| Oversized single event | >32,768 serialised bytes: not enqueued; `onError` once with synthetic `payload_too_large` problem, call resolves `notQueued(reason:"payload_too_large")` (05-defined client guard mirroring `01 §4.9` per-record rule) | same | same | — |
| FIFO | strict enqueue order, single in-flight drain at a time | same | same | `01 §5.1` |

`persist: false` (web only): memory-only queue; reload loses everything — documented
behaviour (`01 §5.1` option), still FIFO/bounded in memory. Mobile/server-rust have no
memory-only queue mode in v0.1 (`shortcut: mobile persistence is always on; add a
memory-only mode only if a host app demonstrates the need`).

### 2.6 Retry / backoff / status handling (verbatim rules from `01 §5.1`, §5.2, §2.3)

Applies to queued SDK drains and, where noted, server-rust calls.

| Response | Queued SDKs (web/mobile) | Server-rust |
|---|---|---|
| `202` batch (valid receipt) / `200` single | Remove **only** items a *valid* receipt closes. Queued SDKs send `X-OpenEngage-Receipt-Version: 2` (`01 §2.4`): apply either a valid v2 receipt (numeric `receipt_version: 2`, `received == accepted+duplicates+rejected == len(results)`, unique `results[].index` values covering exactly `0..received−1`, per-index `messageId` == submitted id, per-status counts == totals, `errors[].index` in range and agreeing with each result status/code) or a valid v1 fallback **only when `receipt_version` and `results` are both absent** (valid totals, in-range errors with consistent IDs, unique rejected indexes counted == `rejected`; v1 may omit duplicate errors). Only `results[]` indexes must be unique: `errors[]` may repeat an index for distinct field-level entries of one rejection (same code, e.g. multiple `schema_violation` fields); reject contradictory codes, statuses, or IDs. `identity_quarantined` closes its row as accepted-with-warning (never rejected); `id_conflict` is a rejected outcome (same `messageId`, changed canonical payload), never silently duplicate. **Only HTTP `202` with a valid receipt confirms any batch row: a non-`202` `2xx` (including `200`/`204`, even if the body looks like a receipt) and every whole-batch `409` (including `duplicate_event`, even for a 1-item batch) are ambiguous** — remove nothing, keep the batch with original `messageId`s under the §2.5 ambiguous budget, back off, one safe `invalid_response` via `onError` (code only, no envelope/PII). A malformed/ambiguous `202` (only one of `receipt_version`/`results` present, wrong `receipt_version`, partial/invalid v2, or invalid/contradictory v1 fallback) removes nothing the same way. Canonical fixtures: `crates/contracts/fixtures/wire.json` → `receipts_v2.{partial,id_conflict,multi_field,invalid_index,invalid_id}` and the pre-existing v1 `receipts.*` fixtures/state (`receipts.partial` valid fallback, `receipts.invalid_total` invalid) | Return ack / `BatchResult` counts (`01 §2.4`, §5.2): same validation; a malformed receipt is safe `invalid_response`, never coerced to an empty/positive result, and multi-chunk calls keep per-chunk confirmed/ambiguous/unattempted outcomes at original indexes. Only HTTP `202` confirms a batch chunk; non-`202` `2xx` and all chunk `409`s stay ambiguous with original `messageId`s |
| `409 duplicate_event` (single ingestion only) | Treated as accepted; remove | Single ingest keeps `duplicate_event` as a typed `Problem` (no retry) or duplicate ack per `01 §1.6`; batch `duplicate_event` arrives in a `202` receipt, never as whole-batch `409` duplicate semantics |
| `401` / `403` (credentials/source policy) | Pause the queue instead of silently dropping rows: preserve every row and `messageId`, report the safe Problem once (code/count only, no envelope/PII), and resume only after the credential/key or source-policy fingerprint changes; same key stays paused with no hot-loop retry | No retry: return typed `Problem` (§2.8); the synchronous SDK has no queue to pause or drop |
| `429` (`rate_limited` / `quota_exceeded`) | Read `Retry-After` (default 1, min 1, max 3600); pause queue until then; **do not drop**; preserve `messageId`s (`01 §5.1`) | Wait `Retry-After` (same clamp) then retry, within `max_retries` |
| `408`, `5xx`, network error, timeout | Exponential backoff `min(60000, 1000 * 2^attempt)` ms + 0–200 ms jitter; keep queued; retry on next timer/OS tick. Request timeout 10 s (`01 §5.1` web `AbortController`; mobile/server-rust apply the same 10 s budget, 05-defined parity) | Same formula; bounded by `max_retries` (default **3** retries after the first attempt, 05-defined below) |
| `413` | Split when possible: batch with >1 item halves its batch cap and retries the same rows/`messageId`s; a single-item/unsplittable `413` is non-retryable — remove, `onError(problem, envelope)`, counted `rejected` (§2.5 pre-split makes this a bug) | Return typed `Problem`; no dynamic re-split (chunks are already ≤250 items / 400,000 bytes, below the server envelope cap) |
| `400`, `410`, `415`, `422` | Non-retryable: remove batch/envelope(s), `onError(problem, envelope)` each, counted `rejected` in `flush()` (`01 §5.1`). Includes `invalid_timestamp` / `event_out_of_retention` clock-skew rejections (§5) | No retry (ever): return typed `Problem` (§2.8). `01 §5.2`: "never retry other `4xx`" |
| `409` (non-ingest/non-duplicate, e.g. `idempotency_in_progress`) | Not produced by ingest drains; every ingest batch `409` is ambiguous (above); if `Retry-After` is present on another call, pause-and-retry per header, else non-retryable | Return typed `Problem`; retry only if `code == "idempotency_in_progress"` after 1 s, within `max_retries` |

- **Backoff formula (normative):** `delay_ms = min(60000, 1000 * 2^attempt) + uniform(0, 200)`,
  `attempt` starting at 0 for the first failure (`01 §5.1`). `Retry-After` on `429`
  overrides the formula upward (paused until header time, capped 3600 s) per `01 §5.1`.
  Mobile OS schedulers may deliver *later* than the formula (WorkManager minimum backoff
  10 s, inexact — §3.2); the formula is the SDK's floor/target, never a promise of exact
  timing, and tests assert floors/caps, not exact fire times (§6).
- **Queued SDKs retry indefinitely** until success, non-retryable removal, cap-drop, or
  TTL prune (§2.5) — there is no attempt ceiling to strand events silently. The one
  bounded exception is the *ambiguous-outcome* budget (§2.5, `01 §1.6`): once a row's
  first attempt may have committed, same-ID retries stop at
  `first_attempt_at + 24 h − 5 min` (default) and the row is surfaced as
  expired-ambiguous rather than renumbered or silently dropped. Server-rust
  is bounded: `max_retries` default 3 (05-defined; mirrors the prior server-client
  expectation previously recorded for SDK tests) because a server caller must surface
  failure to its own outbox/operator instead of looping in-process forever.

### 2.7 Consent behaviour

- Single API on all SDKs: `consent(input)` (01 name, §2.1). Input shape (05-defined,
  using `01 §6.10` vocabulary verbatim): a list of grants
  `{channel: "email"|"sms"|"webhook", purpose: string, status: "granted"|"denied"|"revoked"}`.
  `01 §5.1` leaves `input` unstructured; §7.1 asks Reviewer 2 to record this shape in
  `01 §5.1` so the four SDKs cannot drift.
- Queued SDKs: persist consent locally first — **local consent state, not server sync**.
  The local gate below is authoritative for queueing. Recording consent server-side
  (`POST /v1/profiles/{user_id}/consents`, `01 §6.10`) requires the `admin` scope and
  the internal `user_id`, so a client SDK holding only `ingest:write` must **never**
  call it directly (no privileged keys in client SDKs, `01 §5.2`): server sync goes
  through the customer's authenticated backend, and until that user-bound operation
  exists (A03, planned) the SDK reports server sync as unsupported with explicit
  reason `requires_backend` — distinct from the local persisted state, never a silent
  success. Return `{queued: true}` once persisted locally (+ `reason` only on the
  gated path below; a `requires_backend` server-sync note is surfaced via `onError`
  with code only, without rolling back local state).
- **Gate:** if consent has been set at least once and **no** grant is `granted`, then
  event-producing calls — `track`, `page`, `screen`, `group`, `identify`
  (`01 §5.1` names track/page/identify; this spec extends the same gate to screen/group
  for parity) — resolve `{queued:false, reason:"consent_denied"}` and enqueue nothing.
  `alias`, `consent`, `reset`, `flush` are never gated. Empty grant list = no change,
  returns `{queued:true}`, gate untouched.
- Server-rust: `consent(user_id, grants)` posts sequentially in list order and returns
  the last `ConsentRecord`; first failure returns its typed `Problem` and stops (earlier
  grants in the list may already be recorded — documented partial application, no local
  state to roll back). No local gate: server-rust callers decide what to send.

### 2.8 Errors, logging, thread-safety

- **Typed error shape everywhere:** `Problem {type, title, status, detail, instance,
  code, request_id, errors[]}` with `errors[] = {field, code, message}` — verbatim
  `01 §2.1`. Server-rust returns it as `Err(Problem)`; queued SDKs deliver it to
  `onError`. Per-record batch errors use the `01 §2.4` shape
  (`{index, messageId, field, code, message}`) inside `BatchResult`/`FlushResult.errors`.
- **No PII in SDK logs.** SDKs log only `{code, status, messageId, type}` (event/call
  type name) — never `properties`/`traits`/`context` values, never the write key, never
  `userId` beyond what the host app already knows. Default logger is silent except the
  web `onQueueDrop`/drop counters; host-supplied loggers/callbacks receive envelopes only
  through `onError`/`onQueueDrop`, whose docs must warn that envelopes may contain
  host-supplied trait values and must be handled accordingly. (Extends the no-PII rule
  already required of server logs, `06 SEC-009`, to mobile loggers.)
- **Thread-safety:** web — JS single thread; all public calls serialise through one
  internal promise chain so enqueue order is call order. Android — public suspend
  functions callable from any thread; internal `Mutex` serialises queue mutation;
  `onError`/`onQueueDrop` are dispatched on the **main thread** (confined, documented).
  iOS — client is `@MainActor` (§2.10); queue I/O and the background-session delegate run
  on internal serial queues, never blocking the main actor. Server-rust — `Client` is
  `Clone + Send + Sync` (interior `Arc`); concurrent calls may be in flight together,
  each independent, cancellation via the caller's future/`timeout` (dropping the future
  cancels retries — host `select!` patterns keep working).
- **Background/battery (mobile):** no wake locks, no periodic alarms of its own, no
  background fetch entitlement assumed. Flush work is handed to the OS schedulers
  (§3.2/3.3); when the OS grants no window, events simply wait in the persistent queue.
  Timer-based flush only runs while the process is alive.

### 2.9 Versioning

- Package versions are independent semver per SDK (initial `0.1.0`); wire compatibility
  is against API `v1` (`01 §1.1`). `context.library.version` is the SDK's own version
  string (web: `"0.1.0"` per `01 §5.1` example; Android `openengage-android`, iOS
  `openengage-ios`, server-rust `openengage-server-rust` — 05-proposed library names,
  to be recorded in `01 §5` by Reviewer 2).
- Breaking wire changes require a new API version; SDK minor releases must remain able to
  talk to any v0.1.x server.
- **Batch receipt v1→v2 (A01, additive):** SDKs send `X-OpenEngage-Receipt-Version: 2`
  and accept *either* a valid v2 receipt (`receipt_version: 2` + per-index `results[]`,
  `01 §2.4`) or a valid v1 fallback **only when both `receipt_version` and `results` are
  absent** (old servers answer v1), applying a malformed/ambiguous `2xx` to **no** row
  (§2.6). Servers without v2 support answer v1 — an old server is never an error for a
  new SDK, and a new server keeps answering unnegotiated requests with the unchanged
  v1 shape. Single ingest calls stay v1.
- **Event catalog (A02):** SDK docs/examples follow
  `crates/contracts/fixtures/event-catalog.json` (`docs/sdk-event-catalog.md`): emit
  `supported` events only under their exact trigger/dedup rules; treat `planned`
  financial events as backend-emitted (server-rust/outbox), never as client screen
  observations. Enforcement is conditional financial source only (`enforcement:
  conditional_source_only`, schema `not_enforced`): restrict `track`
  `order_completed`/`order_refunded` to allowlisted backend API key UUIDs when
  `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` is configured (`403
  financial_source_untrusted`, whole batch rejected for v1/v2 with no partial
  writes; unset preserves legacy acceptance, empty/malformed fails closed for
  financial events). SDKs must not claim catalog schemas or off-catalog event
  names are rejected. Registry coordinates (npm is already exemplified in
  `01 §5.1` as `@openengage/web-js`) for Maven/SPM/crates.io are `[UNVERIFIED]` —
  directory names in §1.4 are the current identity; publishing is a card decision.

### 2.10 Public API signatures

Wire-compatible only; platform idioms noted. `QueuedAck` below is the queued-SDK enqueue
result (`{queued:true, messageId}` / `{queued:false, reason}` per `01 §5.1`);
`IngestAck` is the verbatim single-ingest server ack (`01 §4.1`:
`{accepted, duplicate, quarantined, event_id, message_id, user_id, received_at}`).

**web-js (TypeScript)** — `01 §5.1` surface plus the three wire calls §5.1 omits
(screen/group/alias, §7.1):

```ts
export interface OpenEngageOptions {
  writeKey: string; apiHost?: string; flushIntervalMs?: number; flushAt?: number;
  maxQueueEvents?: number; maxQueueBytes?: number; persist?: boolean;
  onError?: (problem: Problem, envelope: QueuedEnvelope) => void;
  onQueueDrop?: (envelope: QueuedEnvelope) => void;
}
export interface CallOptions { messageId?: string; timestamp?: string;
  context?: Record<string, unknown>; integrations?: Record<string, unknown>; }
export type QueuedAck = { queued: true; messageId: string } | { queued: false; reason: string };
export interface FlushResult { sent: number; duplicates: number; rejected: number; errors: BatchErrorEntry[] }

export function init(options: OpenEngageOptions): OpenEngageClient;
export function identify(userId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export function track(event: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export function page(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export function screen(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export function group(groupId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export function alias(previousId: string, newId: string, options?: CallOptions): Promise<QueuedAck>;
export function consent(input: ConsentInput): Promise<ConsentResult>;
export function reset(): Promise<void>;
export function flush(): Promise<FlushResult>;
export const droppedCount: number; // on the client returned by init(), per 01 §5.1
```

**android (Kotlin)** — suspend-first; callbacks confined to Main:

```kotlin
data class OpenEngageConfig(
  val writeKey: String, val apiHost: String = "http://localhost:8080",
  val flushIntervalMs: Long = 30_000, val flushAt: Int = 20,
  val maxQueueEvents: Int = 5_000, val maxQueueBytes: Int = 4_194_304,
  val onError: (Problem, QueuedEnvelope) -> Unit = { _, _ -> },
  val onQueueDrop: (QueuedEnvelope) -> Unit = {},
)
data class CallOptions(val messageId: String? = null, val timestamp: String? = null,
  val context: Map<String, Any?> = emptyMap(), val integrations: Map<String, Any?> = emptyMap())
sealed interface QueuedAck { data class Queued(val messageId: String) : QueuedAck
  data class NotQueued(val reason: String) : QueuedAck }

class OpenEngageClient internal constructor(/* config */) {
  val droppedCount: Long
  suspend fun identify(userId: String, traits: Map<String, Any?> = emptyMap(), options: CallOptions? = null): QueuedAck
  suspend fun track(event: String, properties: Map<String, Any?> = emptyMap(), options: CallOptions? = null): QueuedAck
  suspend fun page(name: String? = null, properties: Map<String, Any?> = emptyMap(), options: CallOptions? = null): QueuedAck
  suspend fun screen(name: String? = null, properties: Map<String, Any?> = emptyMap(), options: CallOptions? = null): QueuedAck
  suspend fun group(groupId: String, traits: Map<String, Any?> = emptyMap(), options: CallOptions? = null): QueuedAck
  suspend fun alias(previousId: String, newId: String, options: CallOptions? = null): QueuedAck
  suspend fun consent(input: ConsentInput): ConsentResult
  suspend fun reset()
  suspend fun flush(): FlushResult
}
object OpenEngage { fun init(context: Context, config: OpenEngageConfig): OpenEngageClient }
```

**ios (Swift)** — `@MainActor` facade; persistence/transport on internal serial queues:

```swift
public struct OpenEngageConfig {
  public var writeKey: String; public var apiHost: String = "http://localhost:8080"
  public var flushIntervalMs: Int = 30_000; public var flushAt: Int = 20
  public var maxQueueEvents: Int = 5_000; public var maxQueueBytes: Int = 4_194_304
  public var onError: ((Problem, QueuedEnvelope) -> Void)?
  public var onQueueDrop: ((QueuedEnvelope) -> Void)?
}
public struct CallOptions { public var messageId: String?; public var timestamp: String?
  public var context: [String: Any] = [:]; public var integrations: [String: Any] = [:] }
public enum QueuedAck { case queued(messageId: String); case notQueued(reason: String) }

@MainActor public final class OpenEngageClient {
  public private(set) var droppedCount: Int
  public init(config: OpenEngageConfig)
  public func identify(userId: String, traits: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck
  public func track(event: String, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck
  public func page(name: String? = nil, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck
  public func screen(name: String? = nil, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck
  public func group(groupId: String, traits: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck
  public func alias(previousId: String, newId: String, options: CallOptions? = nil) async -> QueuedAck
  public func consent(_ input: ConsentInput) async -> ConsentResult
  public func reset() async
  public func flush() async -> FlushResult
}
```

**server-rust (Rust)** — async inherent API (chosen over a trait/async-trait and over a
blocking client; see §3.4):

```rust
pub struct ClientConfig {
    pub api_key: String,                                  // ingest:write key (§1.3)
    pub api_host: String,                                 // default "http://localhost:8080"
    pub request_timeout: std::time::Duration,             // default 10s (§2.6)
    pub max_retries: u32,                                 // default 3 (§2.6)
}
pub struct IngestAck { pub accepted: bool, pub duplicate: bool, pub quarantined: bool,
    pub event_id: String, pub message_id: Option<String>, pub user_id: String,
    pub received_at: String }                             // verbatim 01 §4.1 ack fields
pub struct BatchResult { pub request_id: String, pub received: usize, pub accepted: usize,
    pub duplicates: usize, pub rejected: usize, pub errors: Vec<BatchErrorEntry> } // 01 §2.4
pub enum BatchKind { Identify, Track, Page, Screen, Group, Alias }
pub struct BatchItem { pub kind: BatchKind, pub user_id: Option<String>,
    pub anonymous_id: Option<String>, pub message_id: Option<String>,
    pub timestamp: Option<String>, pub event: Option<String>, pub name: Option<String>,
    pub group_id: Option<String>, pub previous_id: Option<String>,
    pub traits: serde_json::Value, pub properties: serde_json::Value,
    pub context: serde_json::Value }

impl Client {
    pub async fn new(config: ClientConfig) -> Self;
    pub async fn identify(&self, user_id: &str, traits: serde_json::Value) -> Result<IngestAck, Problem>;
    pub async fn track(&self, user_id: &str, event: &str, properties: serde_json::Value) -> Result<IngestAck, Problem>;
    pub async fn page(&self, user_id: &str, name: Option<&str>, properties: serde_json::Value) -> Result<IngestAck, Problem>;
    pub async fn screen(&self, user_id: &str, name: Option<&str>, properties: serde_json::Value) -> Result<IngestAck, Problem>;
    pub async fn group(&self, user_id: &str, group_id: &str, traits: serde_json::Value) -> Result<IngestAck, Problem>;
    pub async fn alias(&self, user_id: &str, previous_id: &str) -> Result<IngestAck, Problem>; // user_id = newId (§4.7)
    pub async fn batch(&self, events: Vec<BatchItem>) -> Result<BatchResult, Problem>;       // chunked internally (§3.4)
    pub async fn consent(&self, user_id: &str, input: ConsentInput) -> Result<ConsentRecord, Problem>;
    pub async fn reset(&self);                    // documented no-op: stateless (§3.4)
    pub async fn flush(&self) -> FlushResult;     // documented no-op zeros: nothing queued (§3.4)
}
```

## 3. Per-SDK specifics

### 3.1 web-js (`sdks/web-js`)

- **Queue:** localStorage per `01 §5.1` (keys in §2.5). IndexedDB is **rejected for
  v0.1**: `01 §5.1`/`06` pin the four localStorage keys, and an async-store migration
  would silently change persistence semantics under existing tests. Revisit only if the
  4 MiB cap proves binding in production. Caveat (Context7 `/websites/developer_mozilla_en-us`,
  Storage quotas/eviction): localStorage-class storage is *best-effort* by default and may
  be evicted under storage pressure unless persistent storage is granted — the SDK must
  therefore treat a missing/corrupt queue key as an empty queue (§5), never crash init.
- **Page unload:** `visibilitychange`→hidden (attached at `init`, `01 §5.1`) and
  `pagehide` kick a flush attempt. **`navigator.sendBeacon` is not used**: it cannot set
  `X-Write-Key`/`Authorization` headers (`01 §1.3` requires key auth on ingest) and gives
  no response to apply §2.6 semantics to — a beacon would either 401 or lose events
  silently, both forbidden. Durability on unload comes from persist-before-resolve
  (§2.5), not from the beacon.
- **SSR guard:** when `window`/`document`/`localStorage` are unavailable (server-side
  rendering, workers without DOM storage), `init` returns an **inert client**: every
  call resolves `{queued:false, reason:"ssr"}`, no timer/network/storage access, one
  console warning without payload data. `crypto.randomUUID()` absence falls back to a
  `getRandomValues` UUID (§2.3), not to SSR mode.
- **No auto-capture** (`01 §5.1`): no history/click/scroll listeners; `page()` is only
  ever called explicitly by the host.

### 3.2 android (Kotlin, `sdks/android`) — spec now, build sequenced (§1.4)

- **Queue:** Room (SQLite) table, behaviourally:
  `oe_queue(seq INTEGER PRIMARY KEY AUTOINCREMENT, message_id TEXT NOT NULL UNIQUE,
  envelope_json TEXT NOT NULL, enqueued_at_ms INTEGER NOT NULL)`; drains delete by `seq`
  range only after §2.6 acceptance. Identity/consent/anonymous-id in a private
  app-private store (DataStore or SharedPreferences — card choice, private mode only).
  Enqueue, cap enforcement (delete-oldest), and counter updates happen in one transaction.
- **Flush scheduling:** in-process coroutine timer (30 s / `flushAt`) while the process
  lives **plus** WorkManager unique work `openengage-flush-v1`
  (`ExistingWorkPolicy.KEEP`, `Constraints(NetworkType.CONNECTED)`) enqueued on flush
  triggers and app-background. Context7 `/websites/developer_android` (WorkManager):
  `Result.retry()` reschedules with the work's backoff criteria; `Constraints` with
  `NetworkType.CONNECTED` waits for network; exponential backoff criteria exist with a
  10 s minimum. Therefore: the SDK's §2.6 formula governs **in-process** retries; when
  deferred to WorkManager, retry uses `Result.retry()` with EXPONENTIAL criteria
  (initial ≥10 s) and the OS may deliver later than the formula — §2.6 is a floor there.
  WorkManager's own database makes the work survive process death; the Room queue is the
  durable source of truth either way. No wake locks; expedited work is not required
  (quota behaviour `[UNVERIFIED]`).
- **Lifecycle:** `init` called from `Application.onCreate` (documented recommendation);
  backgrounding enqueues WorkManager flush and attempts an immediate coroutine drain;
  process restart reloads identity/queue and resumes ordering (§2.4). All `onError`/
  `onQueueDrop` callbacks fire on the main thread (§2.8).

### 3.3 ios (Swift, `sdks/ios`) — spec now, build sequenced (§1.4)

- **Queue:** persistent file(s) in Application Support (never tmp/caches):
  `queue-v1.jsonl` — one JSON line per envelope `{seq, envelope}` — plus an identity file
  (`identity-v1.json`: userId/traits/anonymousId/consent). Append-per-enqueue with
  synchronise; drain rewrites via temp-file + atomic rename; a corrupt/truncated final
  line on load is discarded with one `onError` and valid lines retained (§5). File
  protection `.completeUntilFirstUserAuthentication` (05-defined; queue may contain trait
  values — exact background-lock interplay `[UNVERIFIED]`), with deferred load: if the
  file is unreadable at init, calls queue in memory and merge on first successful load
  (sequence order preserved).
- **Transport/background:** `URLSessionConfiguration.background(withIdentifier:)` for the
  single in-flight drain batch, serialised one task at a time so wire order equals seq
  order. Context7 `/websites/developer_apple_de` (URLSession background): the system can
  relaunch the app for `application(_:handleEventsForBackgroundURLSession:)`; the app
  recreates the session with the same identifier and calls the completion handler after
  processing. If the app is suspended before the response is processed, the batch is
  simply re-sent on next launch — preserved `messageId`s make server dedupe (`01 §1.6`)
  absorb it. Foreground drains may use a default session; background drains always the
  background configuration. No `BGTaskScheduler` entitlement is required in v0.1
  (availability/registration `[UNVERIFIED]`; flush-on-background + background URLSession
  is the specified mechanism).
- **Lifecycle:** flush trigger on `willResignActive`/`didEnterBackground` (best effort,
  OS-bounded); `didBecomeActive` resumes the timer and any deferred load. Public API is
  `@MainActor` (§2.8); the session delegate and file I/O run on serial queues.

### 3.4 server-rust (`sdks/server-rust`) — decision: no queue, caller owns durability

**Decision:** server-rust is a **call-and-await thin client with in-process bounded
retries and no queue** (queue bound = 0 persisted, 0 buffered). Each method maps to its
`01 §4` endpoint, retries per §2.6 (`max_retries` default 3), and returns the typed
result. `flush()` resolves all-zero `FlushResult` and `reset()` is a no-op — both exist
only for cross-SDK call-shape parity and are documented as such in the crate docs.

*Justification:* a server process that needs durability already has a database/outbox;
an SDK-internal volatile queue would imply durability it cannot provide across restarts
(losing queued-but-unsent events while appearing reliable) and would need its own
persistence story. Callers who need at-least-once behaviour persist their *intent*
(with the envelope's `messageId`) in their own store and retry the call — server dedupe
(`01 §1.6`, 24 h window) makes that safe. This matches `01 §5.2` ("thin HTTP clients …
`Batching/flush semantics mirror §5.1 **where the SDK queues offline**`" — server-rust
does not queue offline) and the `shortcut:` rule in §2.5.
`shortcut: server-rust has no offline queue; upgrade only if a server caller needs buffered telemetry (add a bounded in-memory queue behind config, default off)`.

- **Async shape (chosen):** inherent `pub async fn` on a cloneable `Client`
  (`Clone + Send + Sync`); no async-trait object, no blocking variant in v0.1.
  HTTP transport lives behind an internal port; the concrete crate is `[UNVERIFIED]`
  (card decision — behaviour above is crate-independent).
- **Auth:** `X-Write-Key` on ingest calls; `Authorization: Bearer` on `consent`
  (`01 §5.2`); same configured key, presented per endpoint class.
- **`batch(...)`:** accepts any-length `Vec<BatchItem>`, generates missing `messageId`s
  (UUIDv7, `01 §5.2`), and chunks internally to ≤250 items / ≤400,000 bytes **and**
  never above server caps (2,500 items / 512,000-byte envelope, per-event 32,768,
  `01 §4.9`); a single oversized item fails client-side with a typed `Problem`
  (`code: "payload_too_large"`) before any request. Results merge per-record entries
  (`01 §2.4`, indexes re-based to the caller's original positions). Each chunk request
  negotiates receipt v2 (`X-OpenEngage-Receipt-Version: 2`) and validates it against
  that chunk's submitted `messageId`s before merging (§2.6; valid v2, or valid v1
  fallback only when both v2 fields are absent): a malformed/ambiguous chunk receipt
  yields safe `invalid_response` for that chunk (all its original IDs reported
  ambiguous to the caller for same-ID retry from the caller's outbox — never
  silently confirmed, never renumbered), while already-confirmed chunks stay
  confirmed.
- **Cancellation:** dropping the future cancels in-flight retries; `Problem`s are never
  fabricated for cancellation (the future simply resolves to pending-drop — host code
  owns its `timeout`/`select!`).

## 4. Dashboard UX spec

Assets embedded in the binary (§1.3); routes below are `/console/*` paths served by
`apps/api` with an index fallback for client-side routing (mechanism per `07 §1.1`).
All data shapes are `01` objects cited per page; field names are never renamed in UI
code. The removed tenant field (`01 §3` current objects carry none) is never rendered.

### 4.1 Information architecture & URLs

Primary nav (single-org, no switcher): **Overview · Profiles · Segments · Journeys ·
Sends · Destinations · Privacy · Imports · Settings/Audit**.

| Route | Page | Backing GETs (all `read` scope, `01 §1.3`) |
|---|---|---|
| `/console/login` | Login (§4.2) | `POST /console/login` (`04 §2.2`) |
| `/console/overview` | Overview (§4.4) | usage/limits/health/audit panels |
| `/console/profiles` | Profile lookup by `user_id` | — (lookup form; see note) |
| `/console/profiles/{user_id}` | Profile detail + timeline | §6.1, §6.2, §6.11, §9.5.2 |
| `/console/segments` | Segment list | §7.4.2 |
| `/console/segments/{segment_id}` | Segment detail + preview + members | §7.4.3, §7.4.6 (POST, read-only), §7.4.7 |
| `/console/journeys` | Journey list | §8.9.2 |
| `/console/journeys/{journey_id}` | Journey detail (definition, read-only) | §8.9.3 |
| `/console/journeys/{journey_id}/runs` | Run list for a journey | §8.9.9 |
| `/console/journey-runs/{run_id}` | Run viewer/timeline | §8.9.10 (+ sends filtered by `run_id`) |
| `/console/sends` | Send log | §9.5.2 |
| `/console/destinations` | Destination list | §10.1.2 |
| `/console/destinations/{destination_id}` | Destination detail + deliveries | §10.1.3, §10.1.7 |
| `/console/privacy` | Erasure list + retention purge card | §11.2, §11.4 (dry-run) |
| `/console/privacy/erasure/{request_id}` | Erasure detail/status | §11.3 |
| `/console/imports` | Import list | `03 §8.2` |
| `/console/imports/{import_id}` | Import detail + dry-run diff | `03 §8.2`, report `03 §8.2`/`§9.4` |
| `/console/imports/{import_id}/errors` | Import DLQ viewer | `03 §8.2` errors + export |
| `/console/settings` | Limits & usage | §12.5, §12.6 |
| `/console/settings/audit` | Audit log | §12.8 |

Known API gaps the UI must not paper over (flagged in §7.1, not invented here):
there is **no profile-list endpoint** (Profiles landing is a lookup-by-`user_id` form
only — `user_id` format `^usr_[0-9a-f]{32}$` per `01 §6.1`, client pre-validates and
still surfaces server `422`s), **no single-send GET** (send detail = expanded list row;
no deep link to one send), **no profile→segments or profile→runs listing** (those sections
show an explanatory empty state linking to Segments/Journeys, never fabricated data), and
**no per-node run history** (run timeline is built from the `01 §3.6` fields only).

### 4.2 Auth & session states

- Credential is the `oe_session` cookie (`04 §2.2`: HttpOnly, SameSite=Lax, 12 h absolute;
  payload carries no tenant field in the current `04`). Login via `POST /console/login`;
  logout via `POST /console/logout`. All browser POSTs (incl. preview, purge, replay,
  erasure-create, logout) echo the session CSRF token (`X-CSRF-Token` or `_csrf`,
  `04 §2.2`) obtained from `GET /console/session`.
- `GET /console/session` principal consumed by the UI (05-proposed minimal shape —
  `04` currently says only "JSON principal"; §7.1 asks Reviewer 3 to pin it):
  `{user_id, email, display_name, role, scopes[], csrf}`.
- **Logged out / expired:** any protected route or `401` from session/data calls →
  redirect to `/console/login?next=<relative /console path>` (only same-origin
  `/console/...` values honoured; anything else → `/console/overview`). Login failures
  show the generic server message (no account-existence oracle, `04 §2.2`) and `429`
  shows the `Retry-After` countdown (§4.3).
- **Insufficient scope/role:** actions the session cannot perform are **hidden** (not
  merely disabled) with the reason available in adjacent helper text when the element's
  absence could confuse (e.g. purge-execute for non-owners: shown disabled with
  "Requires owner role" — the one deliberate exception, because the dry-run counts are
  still useful). Server `403 insufficient_scope` responses render `detail` verbatim
  (it names the required scope, `01 §1.3`) plus `request_id`. `404` is never relabelled
  as a permission problem (§4.3).
- **Permission change mid-session:** role is re-read server-side per request (`04 §2.2`);
  on any `403`, the UI re-fetches `/console/session`, hides now-forbidden actions, and
  shows a one-time banner "Your permissions changed — actions were updated." Data already
  on screen stays (it was authorised when fetched); no optimistic re-rendering of
  unmasked PII (§4.4 Profiles).

### 4.3 Global page states, tables, pagination, URL state

Every page/panel implements the same state machine (per-panel, so one failing panel
never blanks the page — **partial failure**):

| State | Behaviour |
|---|---|
| loading | Skeleton with `aria-busy="true"`; no spinner-only content; focus stays on the page heading |
| empty | Icon + plain-language reason + next step (e.g. "No segments yet — create one via `POST /v1/segments`, see API docs"; never a dead-end blank table) |
| error | Problem Details card: `title`, `detail`, `code`, `request_id` (copyable); **Retry** button only for retryable classes (`429` after wait, `5xx`); `403/404/410/422` show guidance text instead of retry |
| permission-denied | §4.2 rendering; the rest of the page still renders |
| rate-limited (`429`) | Banner with countdown from `Retry-After` (`01 §1.7` headers also shown: limit/remaining/reset); refresh controls disabled until reset; GETs are **not** auto-retried in a hot loop (one user-triggered retry after countdown) |
| not-found / erased | `404 <resource>_not_found` → "Not found" state (identical wording for any unknown id); profile `410 user_erased` → dedicated erased state (§4.4) |

- **Pagination is cursor-only** (`01 §1.8`: `limit` default 50/max 200, `{data,
  next_cursor}`, no totals): "Load more" appends the next page; there are no page
  numbers. Filters + `limit` + `cursor` live in the URL query (deep-linkable, back-button
  safe); the opaque cursor is copied verbatim and never decoded by the UI. A
  `422 invalid_cursor` resets to the first page with a notice ("Link expired — showing
  most recent results"). Table headers use `scope="col"`, rows link to detail routes.
- **Filters** are the exact query params of the backing endpoint (cited per page in
  §4.4); unknown params are ignored server-side (`01 §1.2`) — the UI only emits known ones.
- Times render as UTC ISO-8601 `Z` strings from the API (with `title` showing the raw
  value); the UI never converts to local time silently (operators triage across regions;
  a local-time secondary label is allowed only alongside the UTC value).

### 4.4 Page specifications

**Overview** — panels (each independently stateful, §4.3): readiness pill from
`GET /readyz` (`checks` object, `01 §12.2`); usage cards from `GET /v1/usage`
(`events_ingested`, duplicates/rejected/quarantined, per-channel
`messages_*`, `segments`/`journeys`/`profiles` counts, quota bar from
`monthly_event_quota_remaining`/`monthly_event_quota`, `api_keys_expiring_soon` names +
prefixes only — `01 §3.13`, tenant field absent/ignored); recent audit (10 rows,
`GET /v1/audit-log`, links to Settings/Audit); limits highlights (`GET /v1/limits`,
`registry_version` shown). Empty-instance state points at the quickstart fixture
(00 §7 golden path) instead of zeros.

**Profiles** — lookup form (`user_id`); detail from `01 §3.1`: status badge,
`suppressed` + `suppression_reasons`, `merged_into` link when present (`410 user_erased`
renders the erased state with `erased_at` if present, never a retry). Identifiers table
shows masked `email`/`phone` exactly as API returns them (§3.1 masking); an
**Unmask** toggle appears only for `owner`/`admin` sessions, calls
`?include_pii=true` (`01 §6.1`), shows a persistent banner ("Unmasked PII visible —
this access was audit-logged"), and unmasked values are cleared on any navigation and
never written to web storage. `attributes` as a definition table + raw JSON expander.
Consents tab: latest-per-pair by default (`history=false`, `01 §6.11`) with a history
toggle. Events timeline: `GET /v1/profiles/{user_id}/events` with `type`/`from`/`to`
filters (§6.2), columns `type`, `occurred_at`, `received_at`, `properties` (expandable
JSON), `event_id`/`message_id` (copyable, truncated with title). Sends tab:
`/v1/messages?user_id=` (§9.5.2). Segments/runs sections: explanatory empty states (§4.1 gaps).

**Segments** — list (`q`, `kind` filters, §7.4.2): name, `kind`, `status`,
`member_count` **with exactness badge**: `member_count_exact:true` → plain count;
`false` → "≈ count (estimate, computed {member_count_computed_at})" (`01 §3.3` derived
fields verbatim). Detail: rule rendered as a read-only nested list from the Rule IR
(`01 §7.1` node types `attribute`/`event`/`and`/`or`/`not`) plus raw JSON viewer;
freshness block (`mode`, `rule_version`, `evaluated_at`, `reconciled_at`,
`freshness_slo`); `last_run` summary when present. **Preview** panel:
`POST …/preview` with `limit` (1–50) and `estimate` toggle (§7.4.6); renders `count`,
`count_exact`, `estimate`, `job_id`, and `sample[]` (`user_id`, `attributes`,
`matched_at`). When `estimate:true`/`count_exact:false`, the badge reads
"Estimate — exact count running" and the UI polls the segment detail (respecting `429`)
until `member_count_exact` flips, then announces via `aria-live` (§4.8). Members tab:
cursor list (§7.4.7). No create/edit/delete/snapshot/reconcile/export buttons (API only);
a "Manage via API" hint shows the endpoint.

**Journeys** — list (§8.9.2): name, `status`, `version`/`active_version`. Detail
(§8.9.3/§3.5): definition shown read-only — trigger, entry/exit conditions, goals,
nodes/edges as a structured list (node_id, node type) with JSON viewer; an SVG graph is
permitted only as a non-interactive rendering of the same `nodes`/`edges` arrays.
Runs list (§8.9.9: `status`, `user_id` filters) and **run viewer** (§8.9.10/§3.6):
status, `journey_version`, `entry_epoch`, `started_at`/`updated_at`/`ended_at`,
`end_reason`, `current_node_id`, `waiting_on {node_id, wait_type, event_type, due_at}`
rendered as "Waiting for {event_type} (due …)" when present, `goal_name` badge, `context`
key/value table, linked sends (`/v1/messages?run_id=`), and a profile link. Timeline =
these fields in chronological order; no invented per-node history (§4.1). Cancel is
API-only (§1.2) — no button.

**Sends** — send log (§9.5.2 filters `user_id`, `journey_id`, `run_id`, `status`,
`channel`): columns `created_at`, `channel`, `origin`, `status` + `status_reason`
(text, never colour-only), `provider`, `attempts`. Row expansion shows the full
`SendLedgerRecord` (`01 §3.7`): `message_id`/`idempotency_key` (copyable),
`provider_message_id`, all timestamps, `recipient_hash` truncated (hash only — raw
recipient is never in the API), `scheduled_at` labelled "held until" when set (quiet-hours
holds, §9.4). Terminal states render their reason verbatim (e.g. `consent_required`,
`frequency_cap_global`).

**Destinations** — list/detail (§3.9): `endpoint_url`, `event_types` (empty = all nine
per `01 §10.1.1` note — display "All events" in that case), `concurrency_limit`,
`timeout_ms`, `max_attempts`, `signing_secret_prefix` displayed as `whsec_…` prefix
only; the UI must tolerate (ignore) any full-secret field and never request one.
Deliveries (§10.1.7, `OutboundDelivery` §3.15): `event_type`, `status`, `attempts`,
`due_at`, `last_status_code`, `last_error`, `dead_lettered_at`, `replay_of` link;
payload viewable as JSON (it is the `01 §10.2` 4-field envelope). **Replay** button per
§1.2/§4.5 when status is `failed`/`dead`/`cancelled`; server `409
delivery_not_replayable` for other states renders as guidance, not an error crash.
Destination health summary derives from last test fields (`last_tested_at`,
`last_test_status`) — no test button (API-only `POST …/test`, §1.2).

**Privacy** — erasure list (§11.2 `status`/`user_id` filters): `request_id`, `user_id`,
`status`, `reason` (`user_request`\|`legal`\|`admin`, `01 §3.10` current enum),
`requested_at`, `completed_at`. Detail (§11.3): step timeline over the nine
`step_name`s in `step_order` with per-step `status`/`attempts`/`error`, `canary_result`
table (`profile_absent`, `events_count`, `pii_unreadable`, `sends_blocked`),
`key_destroyed_at`, `related_user_ids` links, `error` banner on `failed`.
**New erasure request** form (gated §1.2): `user_id` + `reason` select + type-to-confirm
(§4.5); `409 erasure_in_progress` links to the open request. **Retention purge card**:
"Report candidates" calls purge `dry_run:true` (default) and renders
`RetentionPurgeResult` (`01 §3.15`: `retention_days`, `candidates.*_rows`,
`events_partitions`, `executed:false`); execute (owner-only) requires §4.5 confirm and
re-runs with `dry_run:false`, then shows the executed result + audit link.

**Imports** — list (`state`, `dry_run`, `source_type`, `provider` filters, `03 §8.2`):
`import_id` (short), `state`, `dry_run` badge, counters `rows_read`/`rows_ok`/
`rows_errored`, `percent_complete` progress bar (with `aria-valuenow`), created/completed.
Detail: full counters using `03 §3.2` names verbatim (`rows_read`, `rows_ok`,
`rows_skipped`, `rows_errored`, `events_filtered`, `profiles_created`,
`profiles_matched`, `profiles_merged`, `profiles_quarantined`, `events_ingested`,
`events_duplicate`), `error_summary.by_code` table, `warnings`, `files[]` (detail-only,
`03 §8.1`), `dry_run`/`dry_run_id`/`dry_run_passed` badges, `parity_status`.
**Dry-run diff view** (§4.6) on the report. DLQ tab (§4.7). No upload/pause/resume/cancel
buttons (API/CLI only, §1.2); `409 import_report_not_ready` on the report renders
"Report not ready" with retry-after-refresh guidance.

**Settings/Audit** — Settings: full limits registry rendered generically from
`GET /v1/limits` (`01 §3.12` groups `ingest`, `api`, `admin`, `retention`, `webhooks`,
`rules`, `journeys`, `entities`, `quotas`; unknown/new keys render automatically — the
UI must not hardcode the key list) and the usage table/period from `GET /v1/usage`.
No editable settings controls (CLI/SQL only). Audit: filters `event_type`, `actor_type`,
`subject_type`, `subject_id`, `from`, `to` (§12.8); columns `created_at`, `event_type`,
`actor_type`/`actor_id`, subject link (routes to the resource when the type is known),
`seq`; `payload` JSON expander (contractually non-PII, `01 §3.11`); `entry_id`/`prev_hash`/
`entry_hash` shown truncated-copyable in detail expansion. Owner/admin gating follows the
endpoint scope (`read` in current `01 §12.8` — server decides; UI hides on 403 per §4.2).

### 4.5 Destructive confirmations (type-to-confirm)

Applies to: erasure-request creation, retention-purge **execute**, delivery replay
(confirm-only), and the destination-delete pattern if ever enabled (§1.2). Rules for all:

- Native-feeling modal `role="alertdialog"`, `aria-modal="true"`, labelled by title and
  described by the consequence text (what will happen, irreversibility, affected id).
  Initial focus on **Cancel**; `Esc` cancels; focus returns to the invoking control on
  close; focus is trapped while open (§4.8).
- Type-to-confirm variants (erasure, purge-execute): the confirm button stays disabled
  until the input **exactly** matches (case-sensitive, no trimming): the full `user_id`
  for erasure; the literal `PURGE` for purge-execute. Helper text states the exact
  string. Destination-delete pattern (dormant): exact destination **name**.
- Replay variant: no typing; dialog shows delivery summary (`event_type`, destination,
  original `webhook_event_id`, `attempts`, `last_error`) and states a *new* delivery row
  is created (`replay_of`, `01 §10.1.8`); confirm = "Replay delivery".
- The purge-execute dialog must show the most recent `dry_run:true` candidates counts
  ("This will purge …") and refuse to arm if no dry-run has been run in this session.
- API failures inside the dialog (e.g. `409 erasure_in_progress`, `403`) keep the dialog
  open with an inline `role="alert"` error; success closes and navigates/polls the
  resulting resource (erasure detail; deliveries list with the new row highlighted).

### 4.6 Dry-run diff view (imports & purge)

On an import detail with `dry_run_id` set (or a completed dry-run itself):

- Fetch the report (`GET /v1/imports/{id}/report`, `03 §9.4`): counters are *would*
  counts for dry-runs (`profiles_created` = would-create, `events_ingested` =
  would-ingest, `events_duplicate` = would-dedupe), plus `error_summary.by_code`,
  `estimate {total_rows, total_rows_source, rows_per_second_sampled, estimated_seconds}`,
  `warnings[]`, and `sample_errors` (first 50 DLQ rows). Render side-by-side columns
  **Dry-run (would) | Run (actual)** when both jobs exist, with per-counter delta;
  mismatches (actual errors > dry-run errors) highlighted with text + icon.
- Before/after framing: left column is labelled with the dry-run `import_id` +
  `dry_run_passed` outcome; right column with the real run's `import_id`. A dry-run with
  `dry_run_passed:false` shows a blocking banner ("Real run requires
  `allow_errors` — see API") mirroring `03 §8.2` error codes
  (`import_dry_run_has_errors` etc.) — the UI never offers a "run anyway" button (§1.2).
- Retention purge uses the same pattern smaller-scale: `dry_run:true` result
  (`executed:false`, `candidates`) is the "before" panel; post-execute result is "after".

### 4.7 DLQ / retry screens

Two DLQs, two treatments — never conflated in the UI:

| Surface | Data | Inspect | Retry | Export |
|---|---|---|---|---|
| Import DLQ (`app.import_errors` via `03 §8.2/§10`) | `GET …/errors` filters `error_code`, `file_index`, `row_min`, `row_max`: `error_id`, `file_name`, `row_number`, `byte_offset`, `error_code`, `field`, `message`, `raw_row` (redacted, truncated), `dry_run`, `created_at` | Row detail shows `raw_row` **as text only**, `[REDACTED]` segments preserved, `raw_row_truncated` badge when true; copy button copies the redacted text | **None** — rows are terminal diagnostics; fixing means a new import via API (UI says so) | `GET …/errors/export?format=csv\|jsonl` (`03 §10.2` columns/headers); honour `X-OpenEngage-Export-Truncated` with a banner if present |
| Outbound webhook DLQ (deliveries `status:"dead"`, §10.4) | Destinations → deliveries (§4.4) | Payload JSON, `last_status_code`, `last_error`, attempts history (`due_at`/`attempts`), `dead_lettered_at` | **Replay** (§4.5) creates a new delivery row — the original stays visible as `replay_of` target | n/a (no export endpoint in `01`; do not fabricate) |

### 4.8 Accessibility & keyboard basics

Target **WCAG 2.1 AA**: text contrast ≥4.5:1, large text/UI components ≥3:1
(`[UNVERIFIED]` palette values — implementation must measure, §6 UI-409); status always
conveyed by text+icon, never colour alone. Requirements:

- Skip link ("Skip to main content") first in tab order; header → nav → main → dialogs
  logical order; route changes move focus to the page `h1` (`tabindex="-1"`).
- Every control labelled (`label`/`aria-label`); icon-only buttons named; tables have
  captions/`aria-label`s and header cells; progress bars expose `aria-valuenow` (§4.4).
- Visible focus indicator on all interactive elements; full keyboard operability:
  `Tab`/`Shift+Tab` everywhere, `Enter`/`Space` activation, `Esc` closes dialogs/menus,
  arrow keys not required anywhere (no widgets that demand them).
- Async completions (preview exact count ready, import completed, replay queued) use a
  single `aria-live="polite"` region; error summaries use `role="alert"`.
- `prefers-reduced-motion`: skeleton pulse, transitions, and progress animation disabled.
- Type-to-confirm inputs: `autocomplete`/`autocorrect` off, `aria-describedby` pointing
  at the consequence text + exact string to type.

## 5. Failure-mode tables

### 5.1 SDK surfaces

| Failure | Expected SDK behaviour |
|---|---|
| Offline queue full (events or bytes cap) | Drop oldest; `onQueueDrop` per envelope; `droppedCount` increments; newest retained (§2.5, `01 §5.1`). Server-rust: n/a (no queue) |
| Queue TTL expiry (never-attempted, queued >30 d) | Prune at init/enqueue via same drop path (§2.5) — never sent to be rejected. Attempted rows are exempt (§2.5 ambiguous budget instead) |
| Malformed/ambiguous batch response (bad/contradictory totals/indexes/`messageId`s/errors, wrong `receipt_version`, only one of `receipt_version`/`results` present, any non-`202` `2xx` including `200`/`204`, or **any** whole-batch `409` including `duplicate_event` on a 1-item batch; a valid v1 fallback with both v2 fields absent is not this case) | Drop **no** rows: keep batch, original `messageId`s, backoff; one safe `invalid_response` (code only) via `onError`; past the §2.5 ambiguous deadline surface expired-ambiguous, never renumber (§2.6). Server-rust: per-chunk `invalid_response`, chunk IDs ambiguous to caller |
| Persisted queue corrupt/evicted (web storage cleared, Room open failure, truncated iOS file line) | Init never crashes host app: treat unparseable entries as dropped (valid entries kept where separable), one `onError` per corrupt entry/run with code/message only (no payload), regenerate `anonymousId` only if the identity record itself is lost (web: eviction is expected under pressure, MDN §3.1) |
| `429` storm (repeated `rate_limited`/`quota_exceeded`) | Pause until `Retry-After` (clamp 1–3600 s), jittered resume, zero drops, `messageId`s preserved; backoff does not shorten on each new `429` below the header value (`01 §5.1`, §2.6) |
| `5xx` / network loss / timeout | Formula backoff (§2.6), events retained; mobile defers to OS scheduler (§3.2/3.3). Server-rust: retries bounded by `max_retries`, then typed `Problem` returned |
| Clock skew (device clock > server now+300 s or older than retention) | Envelopes keep device `timestamp` (SDKs do not rewrite history); server `422 invalid_timestamp`/`event_out_of_retention` follows the non-retryable path: removed + `onError` (visible loss, never silent) / server-rust typed error. No SDK time-sync endpoint exists in `01` — flagged §7.1 |
| Large-batch rejection (`413`, or per-record `payload_too_large`) | Queued SDKs pre-split ≤250/≤400,000 B and pre-check single events (§2.5), but still split on server `413`: a batch with >1 item halves its batch cap and retries the same rows/`messageId`s; a single-item `413/415` is non-retryable with `onError` (do not loop). Per-record `payload_too_large` closes only that row. Server-rust `batch` chunks (§3.4); a server `413` surfaces as typed `Problem` without dynamic re-split |
| Identity race (track during in-flight identify; reset mid-flight; alias racing identify) | Sequence-order processing (§2.4): later envelopes held until identify ack; reset never rewrites queued identity; failed identify reports held envelopes instead of sending them misattributed |
| Permission/scope change (key revoked/downgraded; `401`/`403` from credentials or financial-source policy) | Queued: **pause** instead of dropping — preserve all rows and `messageId`s, report the safe Problem once (code/count only, no envelope/PII), and resume only when the credential/key or source-policy fingerprint changes; same key remains paused with no hot-loop retry. Server-rust: typed `Problem`, no retry (no queue). SDKs never retry `401/403` in a loop hoping scope returns |
| Destination unreachable (server-side sends/webhooks) | Not an SDK concern at ingest; surfaced in dashboard via delivery `attempts`/`last_error`/`dead` (§4.7) per `01 §10.4` retry schedule `[5,30,120,600,3600,21600,86400]` s ±20% |

### 5.2 Dashboard surfaces

| Failure | Expected UI behaviour |
|---|---|
| Permission change mid-session | §4.2: on `403`, refetch session, hide actions, banner; `detail` scope name rendered |
| Session expiry mid-session (12 h, `04 §2.2`) | `401` → login redirect preserving relative `next` (§4.2); in-flight form input (erasure/purge dialogs) is not auto-resubmitted after re-login |
| Destination unreachable / dead deliveries | Deliveries show `pending→…→dead` progression, `last_status_code`/`last_error`/`dead_lettered_at`; replay offered per §4.5; no UI-side retry polling faster than `Retry-After`/15 s (§4.3) |
| Import DLQ errors / threshold failure | Detail banner from `rows_errored` + `error_summary.by_code`; `state:"failed"` with `last_error` (no raw values, `03 §10`); DLQ tab + export (§4.7); dry-run diff flags error growth (§4.6) |
| Segment count estimate pending | Estimate badge + polite live announcement when exact (§4.4); never present estimate as exact |
| `429` on dashboard reads | §4.3 banner + countdown; panels keep last-good data labelled stale instead of blanking |
| Invalid/expired cursor deep link | `422 invalid_cursor` → reset to first page + notice (§4.3) |
| Erased profile opened | `410 user_erased` dedicated state (§4.4); erasure-in-progress conflicts (`409`) link to the open request |
| Partial panel failure (e.g. usage `500`, audit ok) | Per-panel error cards with Retry (§4.3); overview still usable |

## 6. Mandatory test hooks

Existing IDs (in `06-test-strategy.md` at read time) stay authoritative where they cover
this file; **all new IDs below are proposals for Reviewer 5 to register in `06`**
(new §7.4 for UI tests, additions to §7.1–7.3) — cards must not cite them until registered.

| Area | Existing (keep) | Notes |
|---|---|---|
| web-js | `SDK-001`…`SDK-015` (`06 §7.1`) | Still valid; SDK-004/006/010/013/014/015 map to §2.5/2.4/2.6/3.1/2.7 here |
| server-rust | `SDK-020` (retries/429/typed problem/concurrency), `SDK-021` (chunking), `SDK-022` (idempotent retry), `SDK-023` (envelope parity) — **retargeted from the deleted Go SDK to `sdks/server-rust`** (same IDs/scenarios, Rust harness; §7.2 asks Reviewer 5 to execute the retarget despite the ID-permanence rule) | New Rust-only cases in SDK-420s below |
| banned-SDK placeholder | `SDK-030` — **retire** (no directory, no test; §1.5) | Reviewer 5 removes the row + §7.3 |
| console/security | `SEC-014` (console auth — amended per §1.2 enumerated mutations), `SEC-003`/`SEC-004` (roles/scopes, now 5-scope), `SEC-009` (no PII in logs — extended to SDK loggers §2.8), `SEC-020` (consent) | Amendments in §7.2 |

**Canonical test IDs (Revision 3 ruling):** `06-test-strategy.md` §7 is authoritative — web-js `SDK-001…015`, android `SDK-020…029`, ios `SDK-040…049`, server-rust `SDK-060…069`. The `SDK-401…434` / `UI-401…415` numbers below are **superseded proposal labels**: map Android proposals onto `SDK-020…029`, iOS onto `SDK-040…049`, server-rust onto `SDK-060…069`, and register any uncovered scenario (corrupt-queue recovery, thread-safety, background drain, SSR inertness, unload-no-beacon) as a new row in `06` before cards cite it. Do not cite `SDK-4xx` IDs in cards.

**Proposed SDK-401… (Android):**
`SDK-401` envelope parity vs `01 §4` fixtures (all six types, `library.name/version`, `timestamp` Z, `anon_<uuidv7hex>`); `SDK-402` Room queue survives process kill/restart, FIFO + messageId-stable redelivery; `SDK-403` WorkManager flush on network regain + app-background (unique-work dedupe, CONNECTED constraint); `SDK-404` identity-ack ordering (delayed identify ack holds track; non-retryable identify reports held envelopes); `SDK-405` backoff formula floor/cap in-process (`min(60000,1000*2^attempt)`+jitter bounds, 10 s request timeout); `SDK-406` 429 `Retry-After` pause (≥ header, ≤3600 clamp), no drops, same messageIds; `SDK-407` bounds (5000/4 MiB drop-oldest + callback + counter) and 30 d TTL prune; `SDK-408` consent gate (all-non-granted → `NotQueued("consent_denied")`, nothing persisted; grant → queues + POSTs per `01 §6.10`); `SDK-409` clock-skew `422 invalid_timestamp` removal + `onError`, no retry loop.

**Proposed SDK-410… (iOS):**
`SDK-410` envelope parity (as SDK-401); `SDK-411` queue-file persistence across terminate/relaunch + corrupt-tail recovery (valid lines kept, one error reported); `SDK-412` background-URLSession drain completes while suspended / relaunch via `handleEventsForBackgroundURLSession` recreates session, dedupe-safe redelivery; `SDK-413` identity-ack ordering; `SDK-414` backoff + 429 caps (as SDK-405/406); `SDK-415` bounds + TTL prune; `SDK-416` consent gate; `SDK-417` `@MainActor` + concurrent-call thread-safety (Thread Sanitizer clean, sequence order preserved); `SDK-418` clock skew (as SDK-409).

**Proposed SDK-420… (server-rust, beyond retargeted SDK-020…023):**
`SDK-420` all-endpoint envelope parity incl. `X-Write-Key` ingest vs Bearer consent; `SDK-421` retry matrix (429 honouring `Retry-After`, 5xx/network backoff caps, `max_retries` exhaustion → typed `Problem` with all `01 §2.1` fields); `SDK-422` 4xx no-retry matrix (each of 400/401/403/410/413/415/422 = exactly 1 request); `SDK-423` `batch` chunking (2,600 events split ≤250/≤400,000 B, indexes re-based, oversized single item fails client-side); `SDK-424` idempotent retry (accept-then-502 fault → same `messageId` → exactly 1 stored event — scenario twin of SDK-022 for the async client); `SDK-425` consent sequential POSTs + stop-on-first-error + partial-application reporting; `SDK-426` clock-skew typed `invalid_timestamp`, no retry; `SDK-427` concurrent calls on one cloned `Client` (race-free, results independent); `SDK-428` `flush()`/`reset()` documented no-op contract (zero result, no network).

**Proposed SDK-430… (web additions + cross-SDK):**
`SDK-430` cross-SDK golden-fixture parity (identical scenario through all four SDKs validates against `01 §4` schemas; 10,000-call `messageId` uniqueness extension); `SDK-431` web `screen`/`group`/`alias` envelope + queue parity (currently uncovered by SDK-001…015); `SDK-432` web SSR inert-client behaviour (no storage/network/timers); `SDK-433` web corrupt/evicted localStorage recovery (init survives, valid state rebuilt, one error); `SDK-434` web unload (`pagehide`/hidden persists queue, **no beacon request attempted**, reload redelivers once).

**Proposed UI-401… (dashboard; Reviewer 5 to register + assign CI stage/tooling `[UNVERIFIED]`):**
`UI-401` read-only IA enforcement (no authoring controls anywhere; browser-session calls outside §1.2 enumerated mutations are refused server-side); `UI-402` permission-denied rendering (hidden actions, `403 insufficient_scope` detail with scope name, non-owner purge-execute hidden/disabled-with-reason); `UI-403` destructive confirms (exact-match gating erasure/purge, replay summary, Cancel-default focus, Esc-cancels, focus return); `UI-404` dry-run diff correctness (fixture import: dry-run would-counts vs run actuals per `03 §9.4` counter names, `dry_run_passed:false` blocking banner); `UI-405` DLQ inspect/export (redacted `raw_row` only, truncated badge, csv/jsonl headers + truncation banner); `UI-406` segment preview estimate flag (estimate badge → exact flip announcement); `UI-407` cursor pagination + URL-state deep links (load-more, invalid-cursor reset+notice, filter restore on back/forward); `UI-408` auth states (logged-out redirect with safe `next`, 12 h expiry mid-session, role-change banner + action hiding); `UI-409` a11y smoke (keyboard-only Overview→Profile→Segment-preview journey, focus order/visibility, labels, reduced-motion, contrast measurement); `UI-410` partial failure + `429` banner/countdown (sibling panels render, last-good data labelled stale); `UI-411` PII masking default + unmask gate (owner/admin only, audit banner, cleared on navigation, nothing unmasked in web storage); `UI-412` profile timeline filters + `410` erased state; `UI-413` journey run viewer (`waiting_on`/`goal_name`/context rendering, linked sends); `UI-414` send-log filters + row expansion (`status_reason` verbatim); `UI-415` import progression (`percent_complete`, `import_report_not_ready` state, parity status) .

## 7. Cross-file conflicts & proposals

### 7.1 Exact fixes for other reviewers (not edited here)

> **Status (2026-12-28 reconciliation):** items below were applied by the Revision 3 orchestrator sweep and the follow-up reconciliation; see `docs/specs/06-reconciliation-log.md`. Any "still carries" wording refers to an earlier draft snapshot.

- **`01-api-contracts.md` (Reviewer 2):** §5.1 — add `screen`/`group`/`alias` to the
  web function surface and widen the envelope `type` row (currently
  `identify|track|page`) to the six `01 §4` item types; record the §2.7 `ConsentInput`
  grant shape (`channel`/`purpose`/`status` per §6.10) and the four SDK
  `library.name` strings (§2.9); §5.2 already generic — keep. Note: at the final re-read
  `01` was already single-tenant with the 5-scope table (§1.3); no tenant-field fixes
  remain outstanding in `01`.
- **`00-SPEC-INDEX.md` (orchestrator):** §1 "Other SDKs" row still names a Go server SDK
  and a banned-SDK placeholder (delete both → `sdks/server-rust` + `sdks/android`/`sdks/ios`
  per §1.4 here, with mobile as v0.1 specs); §1 JS-SDK row lacks `screen`/`group`/`alias`/
  `consent`; §2.8/§3/§4/§5/§6 still carry multi-tenant text, 27 scopes, and the
  tenant field (replace with `01 §1.3/1.4` current text); §8 doc map must add this file
  (`05-ui-ux-and-sdks.md` — the index currently points `05` at the test strategy, which
  lives in `06`) and `07-runtime-and-workspace.md` (per `07 §7`).
- **`04-security-and-reliability.md` (Reviewer 3):** §2.2 "read-only mirrors" must be
  amended to the §1.2 enumerated-mutations list (preview, purge, replay, erasure-create
  via console session + CSRF); pin the `GET /console/session` principal shape (§4.2
  proposal); remaining tenant-isolation text (§3 L1–L4 etc., 121 hits at read time) →
  single-org model per `07 §7`.
- **`06-test-strategy.md` (Reviewer 5):** retarget §7.2/`SDK-020…023` and all
  server-Go rows (§0 table, §1.3 coverage, §2.1/2.4, §2.6 layout, §3.6 fixture D,
  CI/coverage/card tables) to `sdks/server-rust` (cargo test harness `[UNVERIFIED]`
  tooling); delete `SDK-030` + the banned-SDK placeholder rows (§0, §2.1, §2.4, §7.3);
  register §6 proposals (SDK-401…434, UI-401…415) with CI stages — Android/iOS runners
  availability `[UNVERIFIED]`; amend `SEC-014` expectation to §1.2. (`06`'s single
  remaining tenant-field hit and cross-tenant suites → single-org scope/role suites.)
- **`07-runtime-and-workspace.md` (orchestrator):** §7 instructs tagging Android/iOS
  `OUT_OF_SCOPE_V1`/v0.2 and cards limited to web-js/server-rust — superseded by the
  ground truth in §1.4 here (v0.1 specs, implementation sequenced in cards); also add
  `sdks/android`, `sdks/ios` to its card-target-packages list. Its §1.1 embedded-assets
  and §7 single-tenant/5-scope direction otherwise agree with this file.
- **Cards (when created):** mobile cards must exist as spec/contract cards now
  (fixtures + queue/retry behaviour) even if app-build work is sequenced later;
  dashboard card targets embedded assets served by `apps/api` (no `apps/dashboard`
  service), per §1.3.

### 7.2 Decisions taken here that other files must not contradict

Read-only boundary = §1.2 table (originating tension: `04 §2.2`/`06 SEC-014` say
console writes are refused wholesale — this file narrows the refusal to
*non-enumerated* writes so erasure/purge/replay/preview can work from the console at
all; if the orchestrator instead rules the console strictly GET-only, §4.5/§4.6
purge-execute, erasure-create, and replay degrade to "API-only with explanatory empty
states" and `UI-401/403` shrink accordingly — one-line ruling needed).

### 7.3 05-defined values (not in `01`; change here first, then mirror)

Mobile flush interval 30 s (§2.2); queue TTL 30 d for never-attempted rows (§2.5);
ambiguous-outcome safety margin 5 min against the default 24 h dedupe window (§2.5,
`01 §1.6`); oversized-event client guard
(§2.5); consent gate extension to screen/group + `ConsentInput` shape (§2.7);
server-rust `max_retries` 3 + no-queue `flush`/`reset` (§2.6/§3.4); mobile persistence
mechanisms (§3.2/3.3); session principal shape (§4.2); library names (§2.9).
All other numbers above are copied from `01`/`03` and cited inline.
